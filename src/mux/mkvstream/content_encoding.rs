//! ContentEncodings: header stripping and zlib, undone on read.

use super::ebml_read::{
    MAX_STRING_LEN, checked_size, for_each_child, read_uint_bounded, read_uint_or, skip_bytes,
};
use crate::mux::ebml;
use std::io::{self, Read};

// Matroska ContentEncodings (RFC 9559 5.1.4.1.31).
pub(super) const CONTENT_ENCODINGS: u32 = 0x6D80;
pub(super) const CONTENT_ENCODING: u32 = 0x6240;
pub(super) const CONTENT_ENCODING_ORDER: u32 = 0x5031;
pub(super) const CONTENT_ENCODING_SCOPE: u32 = 0x5032;
pub(super) const CONTENT_ENCODING_TYPE: u32 = 0x5033;
pub(super) const CONTENT_COMPRESSION: u32 = 0x5034;
pub(super) const CONTENT_COMP_ALGO: u32 = 0x4254;
pub(super) const CONTENT_COMP_SETTINGS: u32 = 0x4255;
pub(super) const CONTENT_ENCRYPTION: u32 = 0x5035;
// Most ContentEncoding entries accepted on one track.
pub(super) const MAX_CONTENT_ENCODINGS: usize = 8;

// One reversible content encoding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Decode {
    // ContentCompAlgo 3 (header stripping): the bytes to put back in front.
    Prefix(Vec<u8>),
    // ContentCompAlgo 0.
    Zlib,
}

// A track's ContentEncodings, each list in decode order (highest ContentEncodingOrder first).
#[derive(Default)]
pub(super) struct Encodings {
    pub(super) frames: Vec<Decode>,
    pub(super) private: Vec<Decode>,
    // Encrypted, or compressed with an algorithm this reader lacks (bzlib, lzo).
    pub(super) undecodable: bool,
}

pub(super) fn parse_content_encodings(r: &mut impl Read, size: u64) -> io::Result<Encodings> {
    // (order, scope, step); `None` = undecodable.
    let mut list: Vec<(u64, u64, Option<Decode>)> = Vec::new();
    for_each_child(r, size, |r, id, cs| {
        if id != CONTENT_ENCODING {
            return skip_bytes(r, cs);
        }
        if list.len() >= MAX_CONTENT_ENCODINGS {
            return Err(crate::error::Error::MkvSourceInvalid.into());
        }
        // RFC defaults: order 0, scope 1 (frames), type 0 (compression), algo 0 (zlib).
        let (mut order, mut scope, mut etype, mut algo) = (0, 1, 0, 0);
        let (mut settings, mut encrypted) = (Vec::new(), false);
        for_each_child(r, cs, |r, cid, ccs| {
            match cid {
                CONTENT_ENCODING_ORDER => order = read_uint_bounded(r, ccs)?,
                CONTENT_ENCODING_SCOPE => scope = read_uint_or(r, ccs, 1)?,
                CONTENT_ENCODING_TYPE => etype = read_uint_bounded(r, ccs)?,
                CONTENT_COMPRESSION => for_each_child(r, ccs, |r, k, ks| {
                    match k {
                        CONTENT_COMP_ALGO => algo = read_uint_bounded(r, ks)?,
                        CONTENT_COMP_SETTINGS => {
                            settings = ebml::read_binary_val(r, checked_size(ks, MAX_STRING_LEN)?)?
                        }
                        _ => skip_bytes(r, ks)?,
                    }
                    Ok(())
                })?,
                CONTENT_ENCRYPTION => {
                    encrypted = true;
                    skip_bytes(r, ccs)?
                }
                _ => skip_bytes(r, ccs)?,
            }
            Ok(())
        })?;
        let step = match (etype, algo) {
            (0, 0) if !encrypted => Some(Decode::Zlib),
            (0, 3) if !encrypted => Some(Decode::Prefix(std::mem::take(&mut settings))),
            _ => None,
        };
        list.push((order, scope, step));
        Ok(())
    })?;
    list.sort_by_key(|a| std::cmp::Reverse(a.0));
    let mut enc = Encodings::default();
    for (_, scope, step) in list {
        let Some(step) = step else {
            enc.undecodable = true;
            continue;
        };
        if scope & 2 != 0 {
            enc.private.push(step.clone());
        }
        if scope & 1 != 0 {
            enc.frames.push(step);
        }
    }
    Ok(enc)
}

// Undo `steps` on one payload; no step's result may exceed `cap` bytes (zlib bomb guard).
// Either outcome carries the bytes inflated on the way: the work it cost.
pub(super) fn decode_content(
    steps: &[Decode],
    mut data: Vec<u8>,
    cap: usize,
) -> Result<(Vec<u8>, usize), usize> {
    let mut work = 0usize;
    for step in steps {
        data = match step {
            Decode::Prefix(p) => {
                if p.len().saturating_add(data.len()) > cap {
                    return Err(work);
                }
                [p.as_slice(), &data].concat()
            }
            Decode::Zlib => match inflate_capped(&data, cap) {
                Ok(d) => {
                    work = work.saturating_add(d.len());
                    d
                }
                Err(n) => return Err(work.saturating_add(n)),
            },
        };
    }
    Ok((data, work))
}

#[cfg(test)]
thread_local! {
    pub(super) static INFLATED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// Inflate a zlib stream, refusing (not truncating) output past `cap` bytes. `Err` is the
// number of bytes inflated before it was refused or found corrupt.
pub(super) fn inflate_capped(data: &[u8], cap: usize) -> Result<Vec<u8>, usize> {
    let mut out = Vec::new();
    let limit = u64::try_from(cap).unwrap_or(u64::MAX).saturating_add(1);
    let read = flate2::read::ZlibDecoder::new(data)
        .take(limit)
        .read_to_end(&mut out);
    #[cfg(test)]
    INFLATED_BYTES.with(|c| c.set(c.get() + out.len()));
    match read {
        Ok(_) if out.len() <= cap => Ok(out),
        _ => Err(out.len()),
    }
}
