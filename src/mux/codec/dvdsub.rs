//! DVD bitmap subtitle (VobSub) parser.
//!
//! DVD subtitles are carried in PS private stream 1 with sub-stream IDs 0x20-0x3F.
//! A single subpicture unit (SPU — one displayed bitmap) may span multiple PES
//! packets: only the first PES carries a PTS; continuation packets have none.
//! The SPU begins with a 2-byte big-endian `SPU_size` giving the unit's total byte length
//! (HD DVD: zero, then a 4-byte size). We reassemble across PES boundaries into one Frame so
//! large subtitles aren't split/garbled, inheriting the head PES's PTS.
//!
//! For MKV: codec ID "S_VOBSUB". All frames are keyframes.

use super::{CodecParser, Frame, PesPacket};

/// The largest DVD unit (its SPU_size is 16 bits), and the least any unit may buffer. An
/// HD DVD unit may be larger, up to `MAX_HD_SPU_BYTES` (see `cap`).
const MAX_SPU_BYTES: usize = 0xFFFF;

/// Upper bound on an HD DVD unit, whose size field is 32 bits: above an uncompressed 8-bit
/// 1920x1080 bitmap.
const MAX_HD_SPU_BYTES: usize = 4 * 1024 * 1024;

/// What a unit's first bytes say of its total size: 16 bits, or for HD DVD zero and then 32.
enum Declared {
    Size(usize),
    /// The size field is not all here yet.
    Partial,
    Malformed,
}

fn declared_size(d: &[u8]) -> Declared {
    match *d {
        [0, 0, a, b, c, e, ..] => match u32::from_be_bytes([a, b, c, e]) as usize {
            n @ 6..=MAX_HD_SPU_BYTES => Declared::Size(n),
            _ => Declared::Malformed,
        },
        [] | [_] | [0, 0, ..] => Declared::Partial,
        [0, 1, ..] => Declared::Malformed,
        [a, b, ..] => Declared::Size(usize::from(u16::from_be_bytes([a, b]))),
    }
}

// Whether the unit ends before the control sequence its header points at: nothing in it can
// be shown, and FFmpeg's decoder would join the next unit to it.
fn lacks_control(d: &[u8]) -> bool {
    let (at, head) = match d {
        [0, 0, ..] => (d.get(6..10), 6),
        _ => (d.get(2..4), 4),
    };
    at.is_none_or(|b| {
        let at = b.iter().fold(0usize, |n, &x| n << 8 | usize::from(x));
        at.saturating_add(head) > d.len()
    })
}

// What a unit of this declared size may buffer.
fn cap(declared: usize) -> usize {
    declared.max(MAX_SPU_BYTES)
}

pub struct DvdSubParser {
    /// Pre-formatted VobSub .idx palette header for codec_private.
    codec_data: Option<Vec<u8>>,
    /// In-progress SPU reassembly: (facts of the PES that STARTED it, declared SPU_size once its
    /// field is in, bytes).
    /// An SPU spans PES packets, so its timestamp and source offset are the opening packet's.
    pending: Option<(super::pesbuf::PesFacts, Option<usize>, Vec<u8>)>,
    /// Units whose length was not the one they declare.
    mismatched: u64,
    /// Units damaged or short because of lost data.
    lost: u64,
    /// The unit just closed was left out as cut short.
    cut: bool,
    /// A malformed unit size has been reported.
    malformed_warned: bool,
}

impl DvdSubParser {
    pub fn new(codec_data: Option<Vec<u8>>) -> Self {
        Self {
            codec_data,
            pending: None,
            mismatched: 0,
            lost: 0,
            cut: false,
            malformed_warned: false,
        }
    }

    /// Emit `pending` as a Frame if it is complete, or `force` (no more of it is coming).
    /// Clears the buffer. Returns None if there is nothing to write: a unit cut short of
    /// its control sequence sets `cut` instead.
    fn take_if_complete(&mut self, force: bool) -> Option<Frame> {
        let complete = self
            .pending
            .as_ref()
            .is_some_and(|(_, size, buf)| force || size.is_some_and(|n| buf.len() >= n));
        if !complete {
            return None;
        }
        let (facts, size, data) = self.pending.take()?;
        // One pad byte is allowed. A longer unit has a damaged size or another one's bytes.
        let short = size.is_none_or(|n| data.len() < n);
        let long = size.is_some_and(|n| data.len() > n + 1);
        if short || long {
            let have = data.len();
            let declared = size.unwrap_or(0);
            if self.mismatched == 0 {
                tracing::warn!(target: "mux", have, declared, "dvdsub: a subpicture unit does not have its declared size; it is left out if it ends before its control sequence");
            } else {
                tracing::debug!(target: "mux", have, declared, "dvdsub: a subpicture unit does not have its declared size; it is left out if it ends before its control sequence");
            }
            self.mismatched += 1;
        }
        if (short || long) && lacks_control(&data) {
            // A short one may be cut by a join: the next packet tells. A long one is damaged.
            if short {
                self.cut = true;
            } else {
                self.lost += 1;
            }
            return None;
        }
        // Guaranteed Some: `pending` is only ever created from a PES with
        // `pts.is_some()` (L054 dropped the no-PTS orphan path), so this
        // never takes the fallback; kept as unwrap_or, never a prod unwrap.
        let pts_ns = facts.presentation_ns().unwrap_or(0);
        Some(Frame {
            discontinuity: false,
            coding: None,
            source: facts.source,
            pts_ns,
            keyframe: true,
            data,
            duration_ns: None,
        })
    }

    // A malformed size is damage: the unit is left out and counted.
    fn note_malformed(&mut self) {
        self.lost += 1;
        if !std::mem::replace(&mut self.malformed_warned, true) {
            tracing::warn!(target: "mux", "dvdsub: a subpicture unit with a malformed size is left out");
        }
    }
}

impl CodecParser for DvdSubParser {
    fn parse(&mut self, pes: &PesPacket) -> Vec<Frame> {
        super::parse_cloned(self, pes)
    }

    // The SPU's first PES is moved into the open unit.
    fn parse_into(&mut self, pes: PesPacket, out: &mut Vec<Frame>) {
        if pes.data.is_empty() {
            // A join on an empty packet still ends the open unit; cut there, it is no loss.
            if pes.discontinuity {
                out.extend(self.take_if_complete(true));
                self.cut = false;
            }
            return;
        }

        // PTS present == start of a new SPU (continuations carry none); a PTS
        // while `pending` is still open (lost continuation/corrupt SPU_size)
        // closes it rather than swallowing all later SPUs.
        match pes.pts {
            None => {
                // A gap truncated the open SPU; its continuation cannot be spliced.
                if pes.discontinuity && self.pending.take().is_some() {
                    tracing::debug!(target: "mux", "dvdsub: a subpicture unit cut by a gap or join is left out");
                }
                if self.pending.is_some() {
                    // Continuation: append, bounded by the unit's cap.
                    if let Some((_, size, buf)) = self.pending.as_mut() {
                        let room = size.map_or(MAX_HD_SPU_BYTES, cap).saturating_sub(buf.len());
                        let take = room.min(pes.data.len());
                        buf.extend_from_slice(&pes.data[..take]);
                        if size.is_none() {
                            match declared_size(buf) {
                                Declared::Size(n) => {
                                    buf.truncate(cap(n));
                                    *size = Some(n);
                                }
                                Declared::Partial => {}
                                Declared::Malformed => {
                                    self.pending = None;
                                    self.note_malformed();
                                    return;
                                }
                            }
                        }
                    }
                    if let Some(frame) = self.take_if_complete(false) {
                        out.push(frame);
                    }
                    return;
                }
                // Orphan continuation (no pending, no PTS): a fresh SPU at
                // pts 0 would put a garbage bitmap at 00:00:00. PGS drops
                // the same case, so drop here too (L054).
                return;
            }
            Some(_) => {
                if let Some(frame) = self.take_if_complete(true) {
                    // New SPU starting while a previous one is still open →
                    // flush stale.
                    out.push(frame);
                }
                // Cut by a join, it is no loss.
                if std::mem::take(&mut self.cut) {
                    self.lost += u64::from(!pes.discontinuity);
                }
            }
        }

        // A new SPU opens with its total size, which may itself be split across packets.
        let declared = match declared_size(&pes.data) {
            Declared::Size(n) => Some(n),
            Declared::Partial => None,
            Declared::Malformed => {
                self.note_malformed();
                return;
            }
        };
        let facts = super::pesbuf::PesFacts::of(&pes);
        let mut buf = pes.data;
        buf.truncate(declared.map_or(MAX_HD_SPU_BYTES, cap));
        self.pending = Some((facts, declared, buf));
        if let Some(frame) = self.take_if_complete(false) {
            out.push(frame);
        }
    }

    fn flush(&mut self) -> Vec<Frame> {
        // A unit short of its declared size is written if its control sequence is there. One cut
        // by the end of the title is left out and is no loss.
        let last = self.take_if_complete(true);
        if self.mismatched > 1 {
            tracing::warn!(target: "mux", units = self.mismatched, "dvdsub: subpicture units did not have their declared size");
        }
        last.into_iter().collect()
    }

    fn lost_units(&self) -> u64 {
        self.lost
    }

    fn codec_private(&self) -> Option<Vec<u8>> {
        self.codec_data.clone()
    }
}

// ── YCbCr → RGB conversion and palette formatting ─────────────────────────

/// Convert a single YCbCr color to RGB, clamping to [0, 255].
///
/// Input: `[padding, Y, Cr, Cb]` (as stored in DVD IFO PGC data). Note the
/// chroma order: the on-disc PGC CLUT is **Cr before Cb** — byte 2 is Cr and
/// byte 3 is Cb. The order is fixed by the DVD-Video PGC format, not by us.
///
/// Returns `[R, G, B]`.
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
/// Format a 16-color YCbCr palette as a VobSub `.idx` header for S_VOBSUB
/// CodecPrivate.
///
/// Each entry is `[padding, Y, Cr, Cb]`. Output is a UTF-8 text block carrying
/// the two `.idx` header lines mkvmerge / libvobsub expect:
///
/// ```text
/// size: <width>x<height>
/// palette: rrggbb, rrggbb, ...
/// ```
///
/// `width`/`height` are the title's coded video dimensions; when either is 0
/// (unknown) the `size:` line is omitted rather than emitting a `0x0` frame.
///
/// Returns the formatted bytes suitable for MKV codec_private.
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
#[path = "dvdsub_tests.rs"]
mod tests;
