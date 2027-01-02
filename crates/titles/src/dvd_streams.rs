//! The tracks of a DVD: the PIDs that stand for its stream ids, and the subtitle palette.

/// Canonical PID for a `private_stream_1` audio stream identified by its
/// on-wire sub-stream id. Returns `None` for sub-ids outside the AC-3 /
/// DTS / LPCM / HD-DVD E-AC-3 ranges.
///
/// The PID is `0xBD00 | sub_stream_id`, unique per sub-stream id (AC-3 / DTS `0x80..=0x8F`,
/// LPCM `0xA0..=0xA7`, E-AC-3 `0xC0..=0xCF` (G17)).
pub fn dvd_audio_pid(sub_stream_id: u8) -> Option<u16> {
    match sub_stream_id {
        0x80..=0x8F | 0xA0..=0xA7 | 0xC0..=0xCF => Some(0xBD00 | sub_stream_id as u16),
        _ => None,
    }
}

/// Canonical PID for a DVD MPEG-audio stream, keyed by its PES `stream_id` (`0xC0|n`, DVD's
/// eight audio streams): the stream id itself, disjoint from `0xBD00..` (which already holds
/// HD-DVD E-AC-3 sub-ids `0xC0..`), VobSub `0x20..` and video `0xE0`.
pub fn dvd_mpeg_audio_pid(stream_id: u8) -> Option<u16> {
    match stream_id {
        0xC0..=0xC7 => Some(stream_id as u16),
        _ => None,
    }
}

/// Canonical PID for a DVD MPEG-2 audio extension bit stream (PES `0xD0|n`): the stream id,
/// paired with its base `0xC0|n` (the same `n`). Inference, not spec: US5987417 gives MPEG audio
/// packets "stream id ... 1100 0***b or 1101 0***b"; which one carries the extension is ours.
pub fn dvd_mpeg_audio_extension_pid(stream_id: u8) -> Option<u16> {
    match stream_id {
        0xD0..=0xD7 => Some(stream_id as u16),
        _ => None,
    }
}

/// Canonical PID for a VobSub subtitle stream identified by its on-wire
/// sub-stream id (`0x20..=0x3F`). The PID is the sub-id itself (identity),
/// which never overlaps the `0xBD..` audio PID space.
pub fn dvd_subtitle_pid(sub_stream_id: u8) -> Option<u16> {
    match sub_stream_id {
        0x20..=0x3F => Some(sub_stream_id as u16),
        _ => None,
    }
}

// ── YCbCr → RGB conversion and palette formatting ─────────────────────────

/// Converts a YCbCr color to `[R, G, B]`, clamping to [0, 255].
///
/// Input: `[padding, Y, Cr, Cb]`, as a DVD's IFO stores it: **Cr before Cb**.
///
/// The DVD CLUT is studio-range (Y 16..=235, chroma 16..=240), so this applies
/// the limited-range BT.601 expansion: Y=16 maps to black, Y=235 to white. The
/// result is the full-range RGB a VobSub `.idx` palette carries.
pub fn ycbcr_to_rgb(color: &[u8; 4]) -> [u8; 3] {
    let y = 1.164 * (color[1] as f64 - 16.0);
    let cr = color[2] as f64 - 128.0;
    let cb = color[3] as f64 - 128.0;

    let r = y + 1.596 * cr;
    let g = y - 0.392 * cb - 0.813 * cr;
    let b = y + 2.017 * cb;

    [clamp_u8(r), clamp_u8(g), clamp_u8(b)]
}

fn clamp_u8(v: f64) -> u8 {
    if v < 0.0 {
        0
    } else if v > 255.0 {
        255
    } else {
        v.round() as u8
    }
}

// The `size:` line is the frame the subpicture coords were authored against;
// without it some renderers assume a default frame and mis-place subtitles.
/// Formats a 16-color YCbCr palette (`[padding, Y, Cr, Cb]` each) as the two VobSub `.idx`
/// header lines mkvmerge and libvobsub expect, for the CodecPrivate of S_VOBSUB:
///
/// ```text
/// size: <width>x<height>
/// palette: rrggbb, rrggbb, ...
/// ```
///
/// `width`/`height` are the title's coded video dimensions; when either is 0
/// (unknown) the `size:` line is omitted rather than emitting a `0x0` frame.
pub fn format_palette(palette: &[[u8; 4]], width: u32, height: u32) -> Vec<u8> {
    let mut parts: Vec<String> = Vec::with_capacity(palette.len());
    for color in palette {
        let [r, g, b] = ycbcr_to_rgb(color);
        parts.push(format!("{r:02x}{g:02x}{b:02x}"));
    }
    let mut out = String::new();
    if width > 0 && height > 0 {
        out.push_str(&format!("size: {width}x{height}\n"));
    }
    out.push_str(&format!("palette: {}\n", parts.join(", ")));
    out.into_bytes()
}

#[cfg(test)]
#[path = "dvd_streams_tests.rs"]
mod tests;
