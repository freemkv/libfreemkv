//! VC-1 (SMPTE 421M) elementary stream parser.
//!
//! VC-1 uses start codes similar to MPEG-2.
//! Sequence header (0x0F) contains codec initialization data.
//! Frame start = Frame header start code (0x0D).
//! A keyframe is a picture that opens an entry point: an entry-point header (0x0E), with or
//! without a sequence header (0x0F) in front, came in its own PES or in an earlier PES of
//! headers only (see `parse_into`).

use super::coding::{CodingType, PictureInfo};
use super::decodable::{Decodable, Need};
use super::startcode::{BitReader, find_start_code};
use super::{
    CodecParser, Frame, MAX_REASSERT_BYTES, PesPacket, ReassertCredit, kept_set, pts_or_last,
    pts_to_ns, warn_oversized_param_set,
};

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
    let mut bits: u64 = 0;
    let mut got = 0;
    let mut zeros = 0u8;
    for &b in &sh[4..] {
        if zeros >= 2 && b == 0x03 {
            zeros = 0; // drop the emulation-prevention byte
            continue;
        }
        bits = (bits << 8) | b as u64;
        got += 1;
        if got == n {
            return Some(bits);
        }
        zeros = if b == 0x00 { zeros + 1 } else { 0 };
    }
    None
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
    let mut i = 0;
    while let Some(pos) = find_start_code(es, i) {
        if es.get(pos + 3) == Some(&SC_SEQUENCE_HEADER) {
            let end = find_start_code(es, pos + 4).unwrap_or(es.len());
            return Some(&es[pos..end]);
        }
        i = pos + 4;
    }
    None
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
                let end = find_start_code(au, pos + 4).unwrap_or(au.len());
                *seq_header = Some(au[pos..end].to_vec());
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
    // First-seen seq_header + entry_point seed MKV codecPrivate. A redefined
    // body must be emitted IN-BAND at each occurrence, and at every keyframe
    // when it differs from codecPrivate (SMPTE 421M requirement).
    seq_header: Option<Vec<u8>>,
    entry_point: Option<Vec<u8>>,
    // Currently-ACTIVE body of each type, distinct from the fixed codecPrivate
    // copies above. Strip/emit is decided against `cur_*`, not the first-seen
    // copy: switching BACK to the first-seen body is still a change to signal.
    cur_seq_header: Option<Vec<u8>>,
    cur_entry_point: Option<Vec<u8>>,
    width: u32,
    height: u32,
    /// Display-order PTS reconstruction, enabled only on the program-stream
    /// (HD-DVD EVO) path where the source stamps a PTS once per GOP. `None` on
    /// the BD/UHD transport path, which carries a per-frame PTS.
    reorder: Option<super::reorder::SparsePtsReorder>,
    /// Which pictures decode from the pictures this output holds.
    decodable: Decodable,
    /// What each frame held by `reorder` needs, in decode order.
    needs: std::collections::VecDeque<Need>,
    /// A gap was seen and no frame has carried its flag yet.
    gap: bool,
    /// Headers that came in a PES of their own, held for the picture they open.
    held_headers: Option<HeldHeaders>,
    /// PTS (ns) of the last frame: a PES without a timestamp repeats it.
    last_pts_ns: Option<i64>,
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
            seq_header: None,
            entry_point: None,
            cur_seq_header: None,
            cur_entry_point: None,
            width: 1920,
            height: 1080,
            reorder: None,
            decodable: Decodable::new(true),
            needs: std::collections::VecDeque::new(),
            gap: false,
            held_headers: None,
            last_pts_ns: None,
            reassert: ReassertCredit::new(),
            anchor_since_entry: false,
            oversized_warned: false,
        }
    }

    /// Enable display-order PTS reconstruction for a program-stream source.
    /// No-op (leaves timestamps as parsed) for a transport-stream source.
    pub(crate) fn with_ps_reorder(mut self, enabled: bool) -> Self {
        if enabled {
            self.reorder = Some(super::reorder::SparsePtsReorder::new());
            // Reconstructed PTS are approximate: only a step past the leading window is a join.
            self.decodable = Decodable::new(false);
        }
        self
    }

    /// Route a finished frame through the PTS reorderer when enabled, then keep it
    /// only if it decodes from what this output holds.
    fn finish(
        &mut self,
        explicit: Option<i64>,
        dts: Option<i64>,
        frame: Frame,
        need: Need,
    ) -> Vec<Frame> {
        match self.reorder.as_mut() {
            Some(r) => {
                self.needs.push_back(need);
                let out = r.push(explicit, frame);
                self.decide(out)
            }
            None => self
                .decodable
                .admit(frame, need, explicit, dts)
                .into_iter()
                .collect(),
        }
    }

    // Decide frames the reorderer released (decode order, display PTS assigned).
    fn decide(&mut self, frames: Vec<Frame>) -> Vec<Frame> {
        frames
            .into_iter()
            .filter_map(|f| {
                let need = self.needs.pop_front().unwrap_or(Need::Nothing);
                let pts = Some(f.pts_ns);
                self.decodable.admit(f, need, pts, None)
            })
            .collect()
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
fn private_part(unit: &[u8]) -> Vec<u8> {
    unit[..unit.len().min(MAX_PRIVATE_HEADER)].to_vec()
}

// Handle a seq_header or entry_point start-code unit (Annex B raw bytes). Strips the first-seen
// (codecPrivate-seeding) and redundant copies; emits only a genuine change vs the active body.
fn handle_header(
    first: &mut Option<Vec<u8>>,
    cur: &mut Option<Vec<u8>>,
    unit: &[u8],
    warned: &mut bool,
) -> Option<Vec<u8>> {
    let is_first = first.is_none();
    if is_first {
        first.replace(private_part(unit)); // seeds codecPrivate; stripped here
    }
    let changed = cur.as_deref() != Some(unit);
    if changed {
        *cur = Some(kept_set(unit));
    }
    let oversized = unit.len() > MAX_REASSERT_BYTES;
    if changed && oversized {
        warn_oversized_param_set("vc1", unit.len(), warned);
    }
    // Strip the seeding occurrence and any unit that doesn't change the active header. An
    // oversized first unit is not re-asserted later, so it goes out once here.
    if !changed || (is_first && !oversized) {
        return None;
    }
    Some(unit.to_vec())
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
        let mut has_seq_header = false;
        let mut has_entry_point = false;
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
                    let end = find_start_code(data, pos + 4).unwrap_or(data.len());
                    let sh = &data[pos..end];
                    // Try to parse resolution from advanced profile sequence header. A first
                    // header without one gives way to the first that has it.
                    let res = parse_vc1_resolution(sh);
                    let first_bad = self
                        .seq_header
                        .as_deref()
                        .is_some_and(|f| parse_vc1_resolution(f).is_none());
                    if (self.seq_header.is_none() || first_bad)
                        && let Some((w, h)) = res
                    {
                        self.width = w;
                        self.height = h;
                    }
                    if let Some(v) = handle_header(
                        &mut self.seq_header,
                        &mut self.cur_seq_header,
                        sh,
                        &mut self.oversized_warned,
                    ) {
                        redefined_seq = Some(v);
                    }
                    if first_bad && res.is_some() {
                        self.seq_header = Some(private_part(sh));
                    }
                    has_seq_header = true;
                }
                SC_ENTRY_POINT => {
                    let end = find_start_code(data, pos + 4).unwrap_or(data.len());
                    let b = data.get(pos + 4).copied().unwrap_or(0);
                    entry_flags = Some((b & 0x80 != 0, b & 0x40 != 0));
                    if let Some(v) = handle_header(
                        &mut self.entry_point,
                        &mut self.cur_entry_point,
                        &data[pos..end],
                        &mut self.oversized_warned,
                    ) {
                        redefined_ep = Some(v);
                    }
                    has_entry_point = true;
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

        let mut opens = has_seq_header || has_entry_point;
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

        // Keyframe = a random-access point: an entry-point header opens one (SMPTE 421M
        // §6.2), and a sequence header is always followed by one. The prefix below makes
        // the keyframe self-contained (active sequence header, then entry point).
        let keyframe = opens;

        // Build the in-band prefix in canonical SMPTE 421M order — seq_header
        // (0x0F) then entry_point (0x0E) — using each header's redefined body if
        // changed else the active one, to avoid the scan-order-dependent [ep, seq] hazard.
        let mut prefix: Vec<u8> = Vec::new();
        if keyframe {
            // seq_header slot: prefer the in-band-redefined body, else active.
            match redefined_seq {
                Some(body) => prefix.extend_from_slice(&body),
                None => {
                    let active = self.cur_seq_header.as_deref();
                    if let Some(active) = active
                        .filter(|s| s.len() <= MAX_REASSERT_BYTES && self.reassert.take(s.len()))
                    {
                        prefix.extend_from_slice(active);
                    }
                }
            }
            // entry_point slot: prefer the in-band-redefined body, else active.
            match redefined_ep {
                Some(body) => prefix.extend_from_slice(&body),
                None => {
                    let active = self.cur_entry_point.as_deref();
                    if let Some(active) = active
                        .filter(|s| s.len() <= MAX_REASSERT_BYTES && self.reassert.take(s.len()))
                    {
                        prefix.extend_from_slice(active);
                    }
                }
            }
        } else {
            // Non-keyframe: only genuine redefinitions go into the prefix.
            if let Some(body) = redefined_seq {
                prefix.extend_from_slice(&body);
            }
            if let Some(body) = redefined_ep {
                prefix.extend_from_slice(&body);
            }
        }

        // An entry-point picture opens a segment; a B before the segment's next anchor is
        // leading (with CLOSED_ENTRY 0 it may predict from the anchor before the entry point).
        let picture = frame_start
            .and_then(|fs| vc1_picture(data.get(fs + 4..)?, self.cur_seq_header.as_deref()));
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

        // Reordering assigns its own times; without it a missing one must not read as 0.
        let ts_ns = if self.reorder.is_some() {
            explicit_pts.unwrap_or(0)
        } else {
            pts_or_last(explicit_pts, &mut self.last_pts_ns)
        };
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
        out.extend(self.finish(explicit_pts, dts, frame, need));
    }

    fn flush(&mut self) -> Vec<Frame> {
        let out = match self.reorder.as_mut() {
            Some(r) => {
                let out = r.flush();
                self.decide(out)
            }
            None => Vec::new(),
        };
        self.decodable.drops.report("vc1");
        out
    }

    fn codec_private(&self) -> Option<Vec<u8>> {
        // MKV V_MS/VFW/FOURCC requires BITMAPINFOHEADER (40 bytes) + extra codec data.
        // The sequence header + entry point go as extra data after the header.
        let sh = self.seq_header.as_ref()?;
        let ep = self.entry_point.as_ref()?;

        let extra_len = sh.len() + ep.len();
        let header_size: u32 = 40 + extra_len as u32;

        let mut cp = Vec::with_capacity(header_size as usize);

        // BITMAPINFOHEADER (40 bytes, little-endian)
        cp.extend_from_slice(&header_size.to_le_bytes()); // biSize
        cp.extend_from_slice(&self.width.to_le_bytes()); // biWidth
        cp.extend_from_slice(&self.height.to_le_bytes()); // biHeight
        cp.extend_from_slice(&1u16.to_le_bytes()); // biPlanes
        cp.extend_from_slice(&24u16.to_le_bytes()); // biBitCount
        cp.extend_from_slice(b"WVC1"); // biCompression = "WVC1" FOURCC
        cp.extend_from_slice(&0u32.to_le_bytes()); // biSizeImage
        cp.extend_from_slice(&0u32.to_le_bytes()); // biXPelsPerMeter
        cp.extend_from_slice(&0u32.to_le_bytes()); // biYPelsPerMeter
        cp.extend_from_slice(&0u32.to_le_bytes()); // biClrUsed
        cp.extend_from_slice(&0u32.to_le_bytes()); // biClrImportant

        // Extra codec data: sequence header + entry point (Annex B)
        cp.extend_from_slice(sh);
        cp.extend_from_slice(ep);

        Some(cp)
    }

    fn lost_units(&self) -> u64 {
        self.decodable.drops.lost()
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
