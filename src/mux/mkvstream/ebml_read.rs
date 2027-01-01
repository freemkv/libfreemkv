//! Bounded EBML readers, the size caps on untrusted input, and read-error classing.

use crate::mux::ebml;
use std::io::{self, Read};

// A reader that counts the bytes it has passed.
pub(super) struct Counted<R> {
    pub(super) inner: R,
    pub(super) pos: u64,
    /// A read found the end of the input.
    pub(super) ended: bool,
}

impl<R: Read> Read for Counted<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.pos = self.pos.saturating_add(n as u64);
        self.ended |= n == 0 && !buf.is_empty();
        Ok(n)
    }
}

// Visit each child of a master body, rejecting a body or a child of unknown size and a child
// that overruns the body.
pub(super) fn for_each_child<R: Read>(
    r: &mut R,
    size: u64,
    mut f: impl FnMut(&mut R, u32, u64) -> io::Result<()>,
) -> io::Result<()> {
    if size == u64::MAX {
        return Err(crate::error::Error::MkvSourceInvalid.into());
    }
    let mut remaining = size;
    while remaining > 0 {
        let (cid, cs, hlen) = ebml::read_element_header(r)?;
        let consumed = (hlen as u64).saturating_add(cs);
        if cs == u64::MAX || consumed > remaining {
            return Err(crate::error::Error::MkvSourceInvalid.into());
        }
        remaining -= consumed;
        f(r, cid, cs)?;
    }
    Ok(())
}

// A file that ends inside an element: a fault of the file, not of the storage.
pub(super) fn cut_short(e: io::Error) -> io::Error {
    match e.kind() {
        io::ErrorKind::UnexpectedEof => crate::error::Error::MkvSourceInvalid.into(),
        _ => e,
    }
}

// Reads on to the Segment header and returns its size. Void elements may come before it.
pub(super) fn segment_size(r: &mut impl Read) -> io::Result<u64> {
    loop {
        match ebml::read_element_header(r)? {
            (ebml::SEGMENT, size, _) => return Ok(size),
            (ebml::VOID, size, _) if size != u64::MAX => skip_bytes(r, size)?,
            _ => return Err(crate::error::Error::MkvSourceInvalid.into()),
        }
    }
}

// Skip `n` bytes on a forward-only reader (no Seek required). A short skip is a TRUNCATED
// element, reported as `MkvSourceInvalid` (not a silent `Ok`).
pub(super) fn skip_bytes(r: &mut impl Read, n: u64) -> io::Result<()> {
    let skipped = io::copy(&mut r.take(n), &mut io::sink())?;
    if skipped != n {
        return Err(crate::error::Error::MkvSourceInvalid.into());
    }
    Ok(())
}

// ── Sanity caps for untrusted EBML element sizes: cast to `usize` for alloc/read, so every
// size is checked against a cap first (OOM/panic guard).

pub(super) const MAX_BLOCK_SIZE: u64 = 64 * 1024 * 1024; // largest accepted SIMPLE_BLOCK payload
// Bytes one file may inflate and then throw away, output no block bytes paid for included.
pub(super) const MAX_REFUSED_INFLATE: usize = if cfg!(test) { 128 << 20 } else { 1 << 30 };
// The most zlib can expand its input (zlib technical notes: 1032:1).
pub(super) const MAX_DEFLATE_RATIO: usize = 1032;
/// Largest accepted CODEC_PRIVATE payload. hvcC/avcC/setup blobs are a
/// few KB in practice; 16 MiB is far above any legitimate value.
pub(super) const MAX_CODEC_PRIVATE: u64 = 16 * 1024 * 1024;
/// Largest total of decoded CODEC_PRIVATE retained across all TrackEntries.
pub(super) const MAX_CODEC_PRIVATE_TOTAL: usize = 2 * MAX_CODEC_PRIVATE as usize;
/// Largest accepted string element (TITLE/CODEC_ID/LANGUAGE/TRACK_NAME).
pub(super) const MAX_STRING_LEN: u64 = 64 * 1024;
/// EBML unsigned-int elements are at most 8 bytes wide.
pub(super) const MAX_UINT_LEN: u64 = 8;
/// EBML float elements are 4 or 8 bytes wide.
const MAX_FLOAT_LEN: u64 = 8;

/// Reject an untrusted element size that exceeds `cap` before it is used
/// to allocate or read. Returns the size as `usize` when within bounds.
pub(super) fn checked_size(size: u64, cap: u64) -> io::Result<usize> {
    if size > cap {
        return Err(crate::error::Error::MkvSourceInvalid.into());
    }
    Ok(size as usize)
}

/// Read a bounded unsigned int. Guards against `size > 8` (which would
/// otherwise index out of the fixed 8-byte buffer in `read_uint_val`)
/// before delegating.
pub(super) fn read_uint_bounded(r: &mut impl Read, size: u64) -> io::Result<u64> {
    ebml::read_uint_val(r, checked_size(size, MAX_UINT_LEN)?)
}

// As `read_uint_bounded`; an empty element takes its declared default (RFC 8794 6.1).
pub(super) fn read_uint_or(r: &mut impl Read, size: u64, default: u64) -> io::Result<u64> {
    if size == 0 {
        Ok(default)
    } else {
        read_uint_bounded(r, size)
    }
}

/// Read a bounded UTF-8 string element.
pub(super) fn read_string_bounded(r: &mut impl Read, size: u64) -> io::Result<String> {
    ebml::read_string_val(r, checked_size(size, MAX_STRING_LEN)?)
}

// Text for people: control characters are escaped, and text that is not UTF-8 is `None`. Only a
// size over the cap or a cut file is an error.
pub(super) fn read_text(r: &mut impl Read, size: u64) -> io::Result<Option<String>> {
    let buf = ebml::read_binary_val(r, checked_size(size, MAX_STRING_LEN)?)?;
    // The value ends at the first NUL (RFC 8794 13).
    let text = buf.split(|&b| b == 0).next().unwrap_or_default();
    let text = std::str::from_utf8(text).ok();
    Ok(text.map(|s| super::super::demux_sink::escape_controls(s, &[])))
}

// `read_text` for a header element; text left out is logged.
pub(super) fn read_header_text(r: &mut impl Read, size: u64) -> io::Result<Option<String>> {
    let text = read_text(r, size)?;
    if text.is_none() {
        tracing::warn!(
            target: "mux",
            code = crate::error::E_MKV_SOURCE_INVALID,
            "an MKV header text is not UTF-8; left out"
        );
    }
    Ok(text)
}

/// Read a bounded EBML float element (4- or 8-byte), reusing the same
/// `checked_size` cap as the uint/string readers instead of a raw `as usize`
/// truncation of an untrusted element size.
pub(super) fn read_float_bounded(r: &mut impl Read, size: u64) -> io::Result<f64> {
    ebml::read_float_val(r, checked_size(size, MAX_FLOAT_LEN)?)
}

// A short read / bad element: the data is truncated or malformed, not an I/O failure.
pub(super) fn is_truncation(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData
    )
}

// The file's own fault: this reader's verdict, or a value cut off by its parent's end. An
// error of the storage carries another code.
pub(super) fn is_bad_data(e: &io::Error) -> bool {
    match crate::error::error_code(e) {
        Some(code) => code == crate::error::E_MKV_SOURCE_INVALID,
        None => e.kind() == io::ErrorKind::UnexpectedEof,
    }
}

// A lace whose sizes do not fit its block: the block is lost, the file goes on.
pub(super) fn is_bad_lace(e: &io::Error) -> bool {
    crate::error::error_code(e) == Some(crate::error::E_MKV_LACING_INVALID)
}
