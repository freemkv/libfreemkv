//! VC-1 (SMPTE 421M) elementary stream parser.
//!
//! VC-1 uses start codes similar to MPEG-2.
//! Sequence header (0x0F) contains codec initialization data.
//! Frame start = Frame header start code (0x0D).
//! A keyframe is a picture that opens an entry point: an entry-point header (0x0E), with or
//! without a sequence header (0x0F) in front, came in its own PES or in an earlier PES of
//! headers only (see `parse_into`).

use super::coding::{CodingType, PictureInfo};
use super::decodable::{Need, PictureOut};
use super::startcode::{BitReader, RbspBytes, find_code, find_start_code};
use super::{CodecParser, Frame, ParamSet, PesPacket, ReassertCredit, pts_to_ns};

const SC_SEQUENCE_HEADER: u8 = 0x0F;
const SC_ENTRY_POINT: u8 = 0x0E;
const SC_FRAME: u8 = 0x0D;

// Read the advanced-profile sequence header's `INTERLACE` flag (SMPTE 421M §6.1.1), bit 41
// after the start code. `None` for simple/main profile.
fn parse_vc1_interlace(sh: &[u8]) -> Option<bool> {
    // 48 bits; INTERLACE is bit index 41 from the MSB, so 6 from the LSB.
    Some((vc1_adv_seq_bits(sh, 6)? >> 6) & 1 == 1)
}

// First `n` (<= 8) de-escaped bytes after the start code of an advanced-profile (PROFILE == 3)
// sequence header, packed big-endian. VC-1 Annex-B may carry emulation-prevention bytes.
fn vc1_adv_seq_bits(sh: &[u8], n: usize) -> Option<u64> {
    if sh.len() <= 4 || (sh[4] >> 6) & 0x03 != 3 {
        return None;
    }
    let mut rbsp = RbspBytes::new(&sh[4..]);
    (0..n).try_fold(0u64, |bits, _| Some((bits << 8) | u64::from(rbsp.next()?)))
}

/// What an advanced-profile picture predicts from, for decodability: the PTYPE VLC, or for an
/// interlaced sequence FCM then PTYPE or a field pair's FPTYPE (SMPTE 421M §7.1.1.4; FCM and
/// FPTYPE as ffmpeg `vc1.c` reads them).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Vc1Pic {
    /// I, or an I/I or I/P field pair.
    Intra,
    /// P, skipped, or a P/I or P/P field pair.
    Predicted,
    /// B, or a field pair holding a B field.
    Bi,
    /// BI (intra, never a reference), or a BI/BI field pair.
    IntraB,
}

impl Vc1Pic {
    // The type that orders the picture for display: a BI is shown where it is decoded, like a B.
    fn coding_type(self) -> CodingType {
        match self {
            Vc1Pic::Intra => CodingType::I,
            Vc1Pic::Predicted => CodingType::P,
            Vc1Pic::Bi | Vc1Pic::IntraB => CodingType::B,
        }
    }
}

fn vc1_picture(frame_rbsp: &[u8], seq_header: Option<&[u8]>) -> Option<Vc1Pic> {
    let interlace = parse_vc1_interlace(seq_header?)?;
    let mut br = BitReader::new(frame_rbsp);
    // FCM: 0 progressive, 10 frame-interlace, 11 field-interlace.
    if interlace && br.read_bit()? == 1 && br.read_bit()? == 1 {
        // FPTYPE: bit 2 = B/BI pair, bit 1 = first field P (or BI), bit 0 = second field.
        return Some(match br.read_bits(3)? {
            0 | 1 => Vc1Pic::Intra,
            2 | 3 => Vc1Pic::Predicted,
            7 => Vc1Pic::IntraB,
            _ => Vc1Pic::Bi,
        });
    }
    // PTYPE: 0 P, 10 B, 110 I, 1110 BI, 1111 skipped (P).
    let mut ones = 0;
    while ones < 4 && br.read_bit()? == 1 {
        ones += 1;
    }
    Some(match ones {
        1 => Vc1Pic::Bi,
        2 => Vc1Pic::Intra,
        3 => Vc1Pic::IntraB,
        _ => Vc1Pic::Predicted,
    })
}

/// The first sequence header BDU (`00 00 01 0F` up to the next start code) in `es`: a
/// codec private's BITMAPINFOHEADER extra data, or an access unit.
pub(crate) fn seq_header_in(es: &[u8]) -> Option<&[u8]> {
    let pos = find_code(es, 0, SC_SEQUENCE_HEADER)?;
    Some(header_unit(es, pos))
}

// The header unit that starts at `pos`, up to the next start code.
fn header_unit(es: &[u8], pos: usize) -> &[u8] {
    &es[pos..find_start_code(es, pos + 4).unwrap_or(es.len())]
}

/// Whether access unit `au` codes a reference picture: `Some(true)` for I, P, skipped,
/// and a field pair without a B field; `Some(false)` for B and BI, which nothing
/// references (SMPTE 421M §7.1.1.4). A sequence header inside `au` replaces
/// `seq_header` first. `None` without a picture or an advanced-profile sequence header.
pub(crate) fn au_is_reference(au: &[u8], seq_header: &mut Option<Vec<u8>>) -> Option<bool> {
    let is_reference = |payload: &[u8], seq_header: Option<&[u8]>| {
        vc1_picture(payload, seq_header).map(|pic| matches!(pic, Vc1Pic::Intra | Vc1Pic::Predicted))
    };
    // Whether `au` can be a bare frame payload: it neither opens with a start code nor
    // holds a header.
    let mut bare = find_start_code(au, 0).is_none_or(|p| au[..p].iter().any(|&b| b != 0));
    let mut i = 0;
    while let Some(pos) = find_start_code(au, i) {
        match au.get(pos + 3) {
            Some(&SC_SEQUENCE_HEADER) => {
                *seq_header = Some(header_unit(au, pos).to_vec());
                bare = false;
            }
            Some(&SC_ENTRY_POINT) => bare = false,
            Some(&SC_FRAME) => return is_reference(au.get(pos + 4..)?, seq_header.as_deref()),
            _ => {}
        }
        i = pos + 4;
    }
    // WVC1 in ASF and VfW may leave the frame start code out: the picture header is then
    // the first byte, and only a field or slice start code follows it.
    if bare {
        is_reference(au, seq_header.as_deref())
    } else {
        None
    }
}

pub struct Vc1Parser {
    // A redefined header must be emitted IN-BAND at each occurrence, and at every keyframe
    // when it differs from codecPrivate (SMPTE 421M requirement).
    seq: ParamSet,
    entry: ParamSet,
    /// PTS reordering, and which pictures decode from the pictures this output holds.
    pictures: PictureOut,
    /// A gap was seen and no frame has carried its flag yet.
    gap: bool,
    /// Headers that came in a PES of their own, held for the picture they open.
    held_headers: Option<HeldHeaders>,
    reassert: ReassertCredit,
    /// Whether an anchor followed the last entry-point picture: a B before one is leading.
    anchor_since_entry: bool,
    /// An oversized parameter set was reported.
    oversized_warned: bool,
}

impl Default for Vc1Parser {
    fn default() -> Self {
        Self::new()
    }
}

impl Vc1Parser {
    pub fn new() -> Self {
        Self {
            seq: ParamSet::default(),
            entry: ParamSet::default(),
            pictures: PictureOut::new(true),
            gap: false,
            held_headers: None,
            reassert: ReassertCredit::new(),
            anchor_since_entry: false,
            oversized_warned: false,
        }
    }

    /// Enable display-order PTS reconstruction for a program-stream source.
    /// No-op (leaves timestamps as parsed) for a transport-stream source.
    pub(crate) fn with_ps_reorder(mut self, enabled: bool) -> Self {
        if enabled {
            self.pictures = PictureOut::reordering();
        }
        self
    }
}

// What a PES of headers only leaves for the next picture.
#[derive(Default)]
struct HeldHeaders {
    /// Redefined bodies to emit in-band.
    seq: Option<Vec<u8>>,
    ep: Option<Vec<u8>>,
    /// BROKEN_LINK and CLOSED_ENTRY.
    entry_flags: Option<(bool, bool)>,
    pts: Option<i64>,
    dts: Option<i64>,
}

/// Most bytes of a header kept for CodecPrivate; a real one is well under 100.
const MAX_PRIVATE_HEADER: usize = 0xFFFF;

// The part of a header unit CodecPrivate carries.
fn private_part(unit: &[u8]) -> &[u8] {
    &unit[..unit.len().min(MAX_PRIVATE_HEADER)]
}

// A first sequence header without a resolution gives way to the first that has one.
fn has_resolution(sh: &[u8]) -> bool {
    parse_vc1_resolution(sh).is_some()
}

impl CodecParser for Vc1Parser {
    fn parse(&mut self, pes: &PesPacket) -> Vec<Frame> {
        super::parse_cloned(self, pes)
    }

    // A frame with no header prefix keeps the PES payload rather than copying it.
    fn parse_into(&mut self, mut pes: PesPacket, out: &mut Vec<Frame>) {
        self.gap |= pes.discontinuity;
        if pes.data.is_empty() {
            return;
        }
        self.reassert.refill(pes.data.len());

        // A frame carries its PRESENTATION timestamp whatever the output: a muxer that writes
        // decode timestamps (MKV's V_MS/VFW/FOURCC, M2TS, mpg) derives them from it.
        // Fall back to DTS only if PTS is absent.
        let mut explicit_pts = pes.pts.or(pes.dts).map(pts_to_ns);
        let mut dts = pes.pts.and(pes.dts).map(pts_to_ns);
        // Whether a sequence or entry-point header is here.
        let mut opens = false;
        // BROKEN_LINK and CLOSED_ENTRY: the entry-point header's first two bits (§6.2.1).
        let mut entry_flags: Option<(bool, bool)> = None;
        let mut frame_start: Option<usize> = None;
        // Track whether this AU carried a redefined (in-band) copy of each
        // header type, in separate temporaries so the keyframe prefix can be
        // assembled in canonical SMPTE 421M order regardless of scan order.
        let mut redefined_seq: Option<Vec<u8>> = None;
        let mut redefined_ep: Option<Vec<u8>> = None;

        // Scan for start codes (00 00 01 XX), reusing the shared SIMD-backed
        // scanner rather than a hand-rolled byte-by-byte loop.
        let data = &pes.data;
        let mut i = 0;
        while let Some(pos) = find_start_code(data, i) {
            if pos + 3 >= data.len() {
                break; // start code with no following type byte — nothing to read
            }
            let sc_type = data[pos + 3];
            match sc_type {
                SC_SEQUENCE_HEADER => {
                    let sh = header_unit(data, pos);
                    if (self.seq).handle("vc1", sh, has_resolution, &mut self.oversized_warned) {
                        redefined_seq = Some(sh.to_vec());
                    }
                    opens = true;
                }
                SC_ENTRY_POINT => {
                    let b = data.get(pos + 4).copied().unwrap_or(0);
                    entry_flags = Some((b & 0x80 != 0, b & 0x40 != 0));
                    let ep = header_unit(data, pos);
                    if (self.entry).handle("vc1", ep, |_| true, &mut self.oversized_warned) {
                        redefined_ep = Some(ep.to_vec());
                    }
                    opens = true;
                }
                SC_FRAME
                    // Frame data starts at this start code
                    if frame_start.is_none() => {
                        frame_start = Some(pos);
                    }
                _ => {}
            }
            i = pos + 4;
        }

        if frame_start.is_none() && opens {
            // Headers alone are no frame: they belong to the next picture.
            let h = self.held_headers.get_or_insert_default();
            h.seq = redefined_seq.or(h.seq.take());
            h.ep = redefined_ep.or(h.ep.take());
            h.entry_flags = entry_flags.or(h.entry_flags);
            if explicit_pts.is_some() {
                (h.pts, h.dts) = (explicit_pts, dts);
            }
            return;
        }
        if frame_start.is_some()
            && let Some(h) = self.held_headers.take()
        {
            redefined_seq = redefined_seq.or(h.seq);
            redefined_ep = redefined_ep.or(h.ep);
            // After lost data this may not be the picture the headers open.
            if !pes.discontinuity {
                opens = true;
                entry_flags = entry_flags.or(h.entry_flags);
                if explicit_pts.is_none() {
                    (explicit_pts, dts) = (h.pts, h.dts);
                }
            }
        }

        // Keyframe = a random-access point: an entry-point header opens one (SMPTE 421M §6.2), and a
        // sequence header is always followed by one. The prefix below repeats the active headers there
        // as far as the credit covers them.
        let keyframe = opens;

        // The in-band prefix in canonical SMPTE 421M order, seq_header (0x0F) then entry_point (0x0E):
        // each header's redefined body if changed, else at a keyframe the active one.
        let [seq, ep] = self.reassert.take_all([
            (self.seq.cur.as_deref()).filter(|_| keyframe && redefined_seq.is_none()),
            (self.entry.cur.as_deref()).filter(|_| keyframe && redefined_ep.is_none()),
        ]);
        let mut prefix: Vec<u8> = [
            redefined_seq.as_deref().or(seq),
            redefined_ep.as_deref().or(ep),
        ]
        .map(Option::unwrap_or_default)
        .concat();

        // An entry-point picture opens a segment; a B before the segment's next anchor is
        // leading (with CLOSED_ENTRY 0 it may predict from the anchor before the entry point).
        let picture =
            frame_start.and_then(|fs| vc1_picture(data.get(fs + 4..)?, self.seq.cur.as_deref()));
        let need = match picture {
            None => Need::Nothing,
            Some(_) if keyframe => {
                self.anchor_since_entry = false;
                let (broken, closed) = entry_flags.unwrap_or((false, false));
                Need::Rap { closed, broken }
            }
            Some(Vc1Pic::Intra) => {
                self.anchor_since_entry = true;
                Need::Intra
            }
            Some(Vc1Pic::Predicted) => {
                self.anchor_since_entry = true;
                Need::Anchor
            }
            Some(Vc1Pic::Bi) if self.anchor_since_entry => Need::Trailing,
            Some(Vc1Pic::Bi) => Need::Leading,
            Some(Vc1Pic::IntraB) => Need::Nothing,
        };

        // Assemble frame data: any in-band header changes + picture data from
        // the first SC_FRAME onwards.
        let frame_data = match frame_start {
            Some(start) if prefix.is_empty() => {
                let mut d = std::mem::take(&mut pes.data);
                d.drain(..start);
                d
            }
            Some(start) => {
                prefix.extend_from_slice(&pes.data[start..]);
                prefix
            }
            // A picture payload with no leading 0x0D passes through.
            None => std::mem::take(&mut pes.data),
        };

        let ts_ns = self.pictures.frame_pts(explicit_pts);
        let closed = matches!(need, Need::Rap { closed: true, .. });
        let frame = Frame {
            // Coding type only: VC-1 field order is not decoded, so field_order() stays None.
            coding: picture
                .map(|p| PictureInfo::coding_type_only(p.coding_type()).with_closed_gop(closed)),
            source: pes.source,
            pts_ns: ts_ns,
            keyframe,
            // This PES's gap flag, or that of an earlier one that gave no frame.
            discontinuity: std::mem::take(&mut self.gap),
            data: frame_data,
            duration_ns: None,
        };
        out.extend(self.pictures.finish(explicit_pts, dts, None, frame, need));
    }

    fn flush(&mut self) -> Vec<Frame> {
        self.pictures.flush("vc1")
    }

    fn codec_private(&self) -> Option<Vec<u8>> {
        // MKV V_MS/VFW/FOURCC requires BITMAPINFOHEADER (40 bytes) + extra codec data.
        // The sequence header + entry point go as extra data after the header.
        let sh = private_part(self.seq.first.as_ref()?);
        let ep = private_part(self.entry.first.as_ref()?);
        let (width, height) = parse_vc1_resolution(sh).unwrap_or((1920, 1080));

        let extra_len = sh.len() + ep.len();
        let header_size: u32 = 40 + extra_len as u32;

        let mut cp = Vec::with_capacity(header_size as usize);

        // BITMAPINFOHEADER (40 bytes, little-endian)
        cp.extend_from_slice(&header_size.to_le_bytes()); // biSize
        cp.extend_from_slice(&width.to_le_bytes()); // biWidth
        cp.extend_from_slice(&height.to_le_bytes()); // biHeight
        cp.extend_from_slice(&1u16.to_le_bytes()); // biPlanes
        cp.extend_from_slice(&24u16.to_le_bytes()); // biBitCount
        cp.extend_from_slice(b"WVC1"); // biCompression = "WVC1" FOURCC
        // biSizeImage, biXPelsPerMeter, biYPelsPerMeter, biClrUsed, biClrImportant
        cp.extend_from_slice(&[0; 20]);

        // Extra codec data: sequence header + entry point (Annex B)
        cp.extend_from_slice(sh);
        cp.extend_from_slice(ep);

        Some(cp)
    }

    fn lost_units(&self) -> u64 {
        self.pictures.lost()
    }
}

// Parse width and height from a VC-1 advanced profile sequence header (00 00 01 0F...). Coded
// dimensions are 12-bit fields.
pub(crate) fn parse_vc1_resolution(sh: &[u8]) -> Option<(u32, u32)> {
    // Advanced profile layout (SMPTE 421M, from sh[4]): 16 bits of PROFILE..POSTPROCFLAG, then
    // MAX_CODED_WIDTH(12)+HEIGHT(12) = 40 bits = 5 bytes. Simple/Main carry no resolution.
    let bits = vc1_adv_seq_bits(sh, 5)?;
    // bits holds 40 significant bits: [16 leading][WIDTH:12][HEIGHT:12], so
    // WIDTH starts 12 bits from the LSB end and HEIGHT occupies the low 12 (shift 0).
    const WIDTH_SHIFT: u64 = 12; // 40 - 16 - 12
    let coded_width = ((bits >> WIDTH_SHIFT) & 0xFFF) as u32 + 1;
    let coded_height = (bits & 0xFFF) as u32 + 1;
    // coded_width/height are `(bits & 0xFFF) + 1`, so always >= 1; after the
    // ×2 both are always >= 2. Only the upper bound can fail.
    let w = coded_width * 2;
    let h = coded_height * 2;
    if w <= 8192 && h <= 8192 {
        Some((w, h))
    } else {
        None
    }
}

#[cfg(test)]
#[path = "vc1_tests.rs"]
mod tests;
