//! The tracks of a DVD: the PIDs that stand for its stream ids, and the subtitle palette.
//!
//! A DVD names a stream by its PES stream id or, in `private_stream_1`, by a sub-stream id. The
//! PIDs made of them never overlap: `0xBD00 | sub-stream id` for audio in `private_stream_1`, and
//! the id itself for MPEG audio, subtitles (`0x20..`) and video (`0xE0`).

use crate::Codec;

/// The PID of an audio sub-stream in `private_stream_1`: AC-3 and DTS `0x80..=0x8F`, LPCM
/// `0xA0..=0xA7`, and the E-AC-3 of an HD DVD `0xC0..=0xCF`. `None` for another id.
pub fn dvd_audio_pid(sub_stream_id: u8) -> Option<u16> {
    matches!(sub_stream_id, 0x80..=0x8F | 0xA0..=0xA7 | 0xC0..=0xCF)
        .then_some(0xBD00 | u16::from(sub_stream_id))
}

/// The PID of an MPEG audio stream, by its PES stream id: a DVD has eight, `0xC0..=0xC7`.
pub fn dvd_mpeg_audio_pid(stream_id: u8) -> Option<u16> {
    matches!(stream_id, 0xC0..=0xC7).then_some(stream_id.into())
}

/// The PID of an MPEG-2 audio extension bit stream, by its PES stream id `0xD0 | n`. It extends the
/// base stream `0xC0 | n`, which is inferred: US5987417 gives MPEG audio both forms of the id
/// and does not say which has the extension.
pub fn dvd_mpeg_audio_extension_pid(stream_id: u8) -> Option<u16> {
    matches!(stream_id, 0xD0..=0xD7).then_some(stream_id.into())
}

/// The PID of a VobSub subtitle stream, by its sub-stream id `0x20..=0x3F`.
pub fn dvd_subtitle_pid(sub_stream_id: u8) -> Option<u16> {
    matches!(sub_stream_id, 0x20..=0x3F).then_some(sub_stream_id.into())
}

/// The PID of a disc's audio stream `n` (0..=7); `None` for a codec that a DVD does not have.
pub(crate) fn audio_pid(codec: Codec, n: u8) -> Option<u16> {
    match codec {
        Codec::Ac3 => dvd_audio_pid(0x80 | n),
        Codec::Dts => dvd_audio_pid(0x88 | n),
        Codec::Lpcm => dvd_audio_pid(0xA0 | n),
        Codec::Mp2 => dvd_mpeg_audio_pid(0xC0 | n),
        _ => None,
    }
}

// The full-range RGB, which a VobSub palette has, of a studio-range BT.601 colour (Y 16..=235,
// chroma 16..=240). The IFO stores `[padding, Y, Cr, Cb]`: Cr before Cb.
fn ycbcr_to_rgb(&[_, y, cr, cb]: &[u8; 4]) -> [u8; 3] {
    let y = 1.164 * (f64::from(y) - 16.0);
    let cr = f64::from(cr) - 128.0;
    let cb = f64::from(cb) - 128.0;
    // The cast clamps to 0..=255.
    [y + 1.596 * cr, y - 0.392 * cb - 0.813 * cr, y + 2.017 * cb].map(|v| v.round() as u8)
}

/// Formats a palette of `[padding, Y, Cr, Cb]` colours as the two lines of a VobSub `.idx` header
/// that make the CodecPrivate of an S_VOBSUB track:
///
/// ```text
/// size: <width>x<height>
/// palette: rrggbb, rrggbb, ...
/// ```
///
/// The size is the video frame that the subtitles are placed in: without it a player may assume
/// another and misplace them. The line is left out when `width` or `height` is 0, unknown.
pub fn format_palette(palette: &[[u8; 4]], width: u32, height: u32) -> Vec<u8> {
    let size = match width > 0 && height > 0 {
        true => format!("size: {width}x{height}\n"),
        false => String::new(),
    };
    let hex = |color| {
        let [r, g, b] = ycbcr_to_rgb(color);
        format!("{r:02x}{g:02x}{b:02x}")
    };
    let colors: Vec<String> = palette.iter().map(hex).collect();
    format!("{size}palette: {}\n", colors.join(", ")).into_bytes()
}

#[cfg(test)]
#[path = "dvd_streams_tests.rs"]
mod tests;
