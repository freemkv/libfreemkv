//! DVD bitmap subtitle (VobSub) parser.
//!
//! DVD subtitles are carried in PS private stream 1 with sub-stream IDs 0x20-0x3F.
//! A single subpicture unit (SPU — one displayed bitmap) may span multiple PES
//! packets: only the first PES carries a PTS; continuation packets have none.
//! The SPU begins with a 2-byte big-endian `SPU_size` giving the unit's total byte length
//! (HD DVD: zero, then a 4-byte size). We reassemble across PES boundaries into one access unit so
//! large subtitles aren't split/garbled, inheriting the head PES's PTS.
//!
//! For MKV: codec ID "S_VOBSUB". All frames are keyframes.

use super::{AccessUnit, CodecParser, Packet};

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

    /// Emit `pending` as an access unit if it is complete, or `force` (no more of it is coming).
    /// Clears the buffer. Returns None if there is nothing to write: a unit cut short of
    /// its control sequence sets `cut` instead.
    fn take_if_complete(&mut self, force: bool) -> Option<AccessUnit> {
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
                tracing::warn!(target: "packetizer", have, declared, "dvdsub: a subpicture unit does not have its declared size; it is left out if it ends before its control sequence");
            } else {
                tracing::debug!(target: "packetizer", have, declared, "dvdsub: a subpicture unit does not have its declared size; it is left out if it ends before its control sequence");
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
        Some(AccessUnit {
            source: facts.source,
            pts_ns,
            keyframe: true,
            data,
            ..AccessUnit::default()
        })
    }

    // A malformed size is damage: the unit is left out and counted.
    fn note_malformed(&mut self) {
        self.lost += 1;
        if !std::mem::replace(&mut self.malformed_warned, true) {
            tracing::warn!(target: "packetizer", "dvdsub: a subpicture unit with a malformed size is left out");
        }
    }
}

impl CodecParser for DvdSubParser {
    fn parse(&mut self, pes: &Packet) -> Vec<AccessUnit> {
        super::parse_cloned(self, pes)
    }

    // The SPU's first PES is moved into the open unit.
    fn parse_into(&mut self, pes: Packet, out: &mut Vec<AccessUnit>) {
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
                    tracing::debug!(target: "packetizer", "dvdsub: a subpicture unit cut by a gap or join is left out");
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

    fn flush(&mut self) -> Vec<AccessUnit> {
        // A unit short of its declared size is written if its control sequence is there. One cut
        // by the end of the title is left out and is no loss.
        let last = self.take_if_complete(true);
        if self.mismatched > 1 {
            tracing::warn!(target: "packetizer", units = self.mismatched, "dvdsub: subpicture units did not have their declared size");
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

#[cfg(test)]
#[path = "dvdsub_tests.rs"]
mod tests;
