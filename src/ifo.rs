//! IFO parser — DVD title structure.
//!
//! DVD discs use IFO files to describe the title structure:
//!   - `VIDEO_TS/VIDEO_TS.IFO` — top-level VMG with title search pointer table
//!   - `VIDEO_TS/VTS_XX_0.IFO` — per-title-set with PGC chains, cell addresses, streams
//!
//! The parser reads IFO files via UDF and extracts enough information
//! to build DiscTitle structs (parallel to MPLS for Blu-ray).

use crate::disc::{Codec, Resolution};
use crate::dvdnav::vmcmd as vm;
use crate::error::{Error, Result};
use crate::keys::evidence::fatal_read_of;
use crate::sector::SectorSource;
use crate::udf::UdfFs;

// ── Public types ────────────────────────────────────────────────────────────

/// Top-level DVD info parsed from VIDEO_TS.IFO + all VTS IFO files.
#[derive(Debug)]
pub struct DvdInfo {
    pub title_sets: Vec<DvdTitleSet>,
    /// Chapter names from the VMG text data, keyed by (vts_number, vts_title_num) and
    /// indexed by 0-based chapter; `None` where the disc names no chapter.
    pub chapter_names: std::collections::BTreeMap<(u8, u8), Vec<Option<String>>>,
    /// VMGI_MAT byte 0x23, the second byte of VMG_CATEGORY (0x22): bit n set means the disc
    /// does NOT play in region n+1 (libdvdread ifo_print.c; mpucoder "byte1=prohibited region
    /// mask"). 0x00 is region-free.
    pub region_mask: u8,
    /// Each TT_SRPT title's playback type byte, keyed (vts_number, vts_title_num).
    pub title_playback: std::collections::BTreeMap<(u8, u8), u8>,
    /// Every title TT_SRPT declares was read: none lost to a cut table, an unusable
    /// title set or an unparseable PGC.
    pub complete: bool,
    /// VIDEO_TS.BUP's bytes when its title table replaced the IFO's.
    pub(crate) bup_vmg: Option<Vec<u8>>,
}

/// TT_SRPT title playback type bit 6, libdvdread ifo_types.h `playback_type_t`
/// `multi_or_random_pgc_title` ("0: one sequential pgc title"), read MSB first.
pub(crate) const TT_MULTI_OR_RANDOM_PGC: u8 = 0x40;
/// Bit 3, `jlc_exists_in_button_cmd`: the title's highlight buttons jump, link or call.
pub(crate) const TT_BUTTON_JUMPS: u8 = 0x08;

/// One title set (VTS_XX_0.IFO).
#[derive(Debug)]
pub struct DvdTitleSet {
    /// 1-based title set number (XX in VTS_XX_0.IFO)
    pub vts_number: u8,
    /// First VOB sector in UDF
    pub vob_start_sector: u32,
    /// Video stream attributes
    pub video: DvdVideoAttr,
    /// Audio stream attributes (up to 8)
    pub audio_streams: Vec<DvdAudioAttr>,
    /// Subtitle stream attributes (up to 32)
    pub subtitle_streams: Vec<DvdSubtitleAttr>,
    /// Titles within this set
    pub titles: Vec<DvdTitle>,
}

/// A single title (from PGC + TT_SRPT chapter count).
#[derive(Debug)]
pub struct DvdTitle {
    /// Number of chapters (PTTs)
    pub chapters: u16,
    /// Total playback duration in seconds
    pub duration_secs: f64,
    /// Cell sector ranges
    pub cells: Vec<DvdCell>,
    /// Chapter start times in seconds (derived from program map + cell times)
    pub chapter_times: Vec<f64>,
    /// Subtitle palette from PGC: 16 entries of [padding, Y, Cr, Cb].
    pub palette: Option<Vec<[u8; 4]>>,
    /// PGC_AST_CTL (PGC+0x0C): per logical audio stream, its presence bit (15) and
    /// physical stream number (bits 10-8).
    pub ast_ctl: [u16; 8],
    /// PGC_SPST_CTL (PGC+0x1C): per logical subpicture stream, its presence bit
    /// and physical sub-stream ids for 4:3 / wide / letterbox / pan-scan.
    pub spst_ctl: [u32; 32],
    /// This title's 1-based `vts_title_num` (TTN within its VTS). Carried so nav
    /// resolution joins on the REAL title number rather than the position in the
    /// titles vec, which desyncs when a sibling PGC is dropped as unparseable.
    pub vts_title_num: u8,
    /// Distinct PGCs this title's part-of-title entries point at; 0 when its part list
    /// cannot be read. Only the first is read, so a title with more is missing the rest.
    pub pgcs: usize,
    /// The program each chapter starts at, one per entry of `chapter_times`. `None` without a part
    /// table; empty when a chapter lies in another PGC, the parts name no programs in order,
    /// their count differs from the title's chapter count, or the PGC is only a guess.
    pub ptt_programs: Option<Vec<u16>>,
    /// The PGC plays its cells in order and stops: sequential playback mode (PGC+0xA2),
    /// no next-PGC chain (PGC+0x9C), and commands that only pick its entry point or end
    /// the title. Random, shuffle, chained and branching PGCs do not.
    pub sequential: bool,
    /// The cell table runs past the IFO: `cells` holds only the leading cells.
    pub truncated: bool,
    /// The title's PGC is the one VTS_PTT_SRPT names, not a 1:1 guess.
    pub mapped: bool,
    /// The most the title can play: every PGC its parts name and their next-PGC chains,
    /// once each. `None` when that bounds nothing (loops, branches, random play, a cut table,
    /// a guessed PGC, an unreadable part list, over 1024 cells outside its own PGC).
    pub reach: Option<DvdReach>,
}

/// Everything a title can play, as [`DvdTitle::reach`] bounds it.
#[derive(Debug, Clone, PartialEq)]
pub struct DvdReach {
    /// Playback time in seconds.
    pub secs: f64,
    /// Sectors read, an angle block counted once.
    pub sectors: u64,
    /// VOB-relative `(first, last)` sectors of every cell in a PGC other than the title's
    /// own, whose cells alone `cells` holds, and of its own cells before the title's start:
    /// sorted, each range once.
    pub beyond: Vec<(u32, u32)>,
}

/// A cell — contiguous sector range within a VOB.
#[derive(Debug, Clone)]
pub struct DvdCell {
    pub first_sector: u32,
    pub last_sector: u32,
    /// Raw cell-category byte at `cell_playback + 0` (DVD-Video IFO layout).
    /// Packs block_mode (bits 7-6), block_type (bits 5-4), seamless_play
    /// (bit 3), interleaved (bit 2), stc_discontinuity (bit 1),
    /// seamless_angle (bit 0). Carried so the extent builder can recognise
    /// non-feature leading cells (interleaved angle sub-blocks) and the
    /// diagnostic dump can show why a cell was kept or dropped.
    pub category: u8,
    /// Per-cell playback duration in seconds (BCD time at `cell_playback + 4`). It gives the
    /// title's time where its PGC gives none, and is logged for dropped leading cells and in the
    /// diagnostic dump. The leading-cell filter reads only `category`.
    pub duration_secs: f64,
}

/// Decoded view of a cell-category byte (`cell_playback + 0`), per the
/// DVD-Video IFO cell-playback layout. Byte-0 bitfields,
/// MSB-first: `block_mode`(7-6), `block_type`(5-4), `seamless_play`(3),
/// `interleaved`(2), `stc_discontinuity`(1), `seamless_angle`(0). (The real
/// `cell_type` is a karaoke-only field in byte 1, not used here.)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CellCategory {
    /// bits 7-6: 0=not in block, 1=first cell of block, 2=in block, 3=last cell.
    pub block_mode: u8,
    /// bits 5-4: 0=not part of a block, 1=angle block.
    pub block_type: u8,
    /// bit 3: seamless playback linked in PCI (not a statement that the STC continues).
    pub seamless_play: bool,
    /// bit 2: interleaved (multi-angle / seamless-branch interleave).
    pub interleaved: bool,
    /// bit 1: STC discontinuity at the start of this cell.
    pub stc_discontinuity: bool,
    /// bit 0: seamless angle change.
    pub seamless_angle: bool,
}

impl CellCategory {
    /// Decode the raw `cell_playback + 0` byte (DVD-Video IFO cell playback).
    pub fn decode(raw: u8) -> Self {
        CellCategory {
            block_mode: (raw >> 6) & 0x03,
            block_type: (raw >> 4) & 0x03,
            seamless_play: (raw & 0x08) != 0,
            interleaved: (raw & 0x04) != 0,
            stc_discontinuity: (raw & 0x02) != 0,
            seamless_angle: (raw & 0x01) != 0,
        }
    }

    /// A plain feature cell: not part of any angle/interleave block. Every cell
    /// of a normal single-angle feature decodes to this (`block_mode` and
    /// `block_type` both 0, only the seamless/interleaved flags possibly set).
    /// Such a cell is NEVER dropped by the leading-cell filter.
    pub fn is_plain_feature(&self) -> bool {
        self.block_mode == 0 && self.block_type == 0
    }

    /// Marks a non-first piece of an angle block: an "in-block" or "last of
    /// block" cell (`block_mode ∈ {2,3}`) of an angle block (`block_type==1`).
    /// Concatenating these back-to-back with the first angle duplicates content
    /// at the head of the feature. Conservative: the FIRST cell of a block
    /// (`block_mode==1`) is NOT flagged — it is the angle we keep.
    pub fn is_secondary_block_piece(&self) -> bool {
        self.block_type == 1 && matches!(self.block_mode, 2 | 3)
    }
}

// Count of leading secondary angle-block cells (see `DvdTitle::feature_start_cell`).
fn leading_secondary_cells(cells: &[DvdCell]) -> usize {
    let n = cells.len();
    let mut idx = 0;
    while idx < n {
        // Stop at the first cell that is genuine feature content.
        if !CellCategory::decode(cells[idx].category).is_secondary_block_piece() {
            break;
        }
        idx += 1;
    }
    // Never drop everything: if every leading cell looked like a secondary
    // block piece (pathological/corrupt category bytes), keep all cells.
    if idx >= n { 0 } else { idx }
}

impl DvdTitle {
    /// Index of the first cell to include in the muxed feature.
    ///
    /// Some PGCs open with leading cells that are not part of the movie, identified by a
    /// cell-category flagged as a *secondary* piece of an angle/interleave block
    /// ([`CellCategory::is_secondary_block_piece`]). Returns the index of the first
    /// other cell: a plain one, or the first cell of an angle block. Conservative: only ever skips
    /// a prefix, never past the last cell or to zero cells.
    pub fn feature_start_cell(&self) -> usize {
        leading_secondary_cells(&self.cells)
    }

    // Every cell is there, and none ends before it starts: such an entry is damaged.
    fn whole(&self) -> bool {
        !self.truncated && !self.cells.is_empty() && !self.has_inverted_cell()
    }

    pub(crate) fn has_inverted_cell(&self) -> bool {
        self.cells.iter().any(|c| c.last_sector < c.first_sector)
    }
}

/// DVD TV system, from VTS_V_ATR `video_format` (byte 0 bits 5-4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TvSystem {
    Ntsc,
    Pal,
}

/// DVD display aspect ratio, from VTS_V_ATR `display_aspect_ratio`
/// (byte 0 bits 3-2). The pixels are anamorphic 720x480/576 either way;
/// this is the intended *display* shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DvdAspect {
    R4x3,
    R16x9,
}

/// DVD video stream attributes.
#[derive(Debug, Clone)]
pub struct DvdVideoAttr {
    pub codec: Codec,
    pub resolution: Resolution,
    pub aspect: DvdAspect,
    pub standard: TvSystem,
}

/// DVD audio stream attributes.
#[derive(Debug, Clone)]
pub struct DvdAudioAttr {
    pub codec: Codec,
    pub channels: u8,
    pub sample_rate: u32,
    pub language: String,
    /// Coding mode 3: mpucoder IFO "3 Mpeg-2ext"; EP0867877A2 "011b MPEG-2 with extension
    /// bitstream" (mode 2 is "MPEG-1 or MPEG-2 without extension bit stream").
    pub mpeg_ext: bool,
    /// Code extension, byte 5 (libdvdread `audio_attr_t.code_extension`; mpucoder "5 code
    /// extension", SPRM 17): 0 unspecified, 1 normal, 2 visually impaired, 3/4 director's
    /// comments.
    pub code_extension: u8,
}

/// The on-wire VobSub sub-stream id (0x20..=0x3F) of one PGC_SPST_CTL entry, or `None` when
/// the stream is absent from the PGC. 16:9 takes the wide id (the rip keeps the anamorphic
/// frame); 4:3 takes the 4:3 id. Letterbox/pan-scan variants are display-side downscales.
pub(crate) fn subpicture_stream_id(ctl: u32, aspect: DvdAspect) -> Option<u8> {
    // libdvdnav vm_get_subp_stream: "if((vm->state).pgc->subp_control[subpN] & (1u<<31))";
    // mpucoder PGC_SPST_CTL byte 0: "1 = stream available".
    if ctl & 0x8000_0000 == 0 {
        return None;
    }
    let shift = match aspect {
        DvdAspect::R4x3 => 24, // vm_get_subp_stream "/* 4:3 */": "subp_control[subpN] >> 24"
        DvdAspect::R16x9 => 16, // "mode == 0 - widescreen": "subp_control[subpN] >> 16"
    };
    // VLC ps.h: "( i_id&0xe0 ) == 0x20 ) /* 0x20 -> 0x3f */" is the subpicture sub-stream.
    Some(0x20 | ((ctl >> shift) & 0x1F) as u8)
}

/// Resolve on-wire VobSub sub-stream ids (`0x20..=0x3F`) for all logical subtitle entries
/// of one PGC. 4:3 uses the 4:3 field; 16:9 uses the `wide` field (0 is a valid id), falling
/// back to letterbox/pan-scan/4:3 only for distinct entries that collide on wide 0, without
/// breaking duplicate-`ctl` dedup or stealing a later stream's declared `wide` id.
pub(crate) fn resolve_subpicture_ids(ctls: &[u32], aspect: DvdAspect) -> Vec<Option<u8>> {
    if aspect == DvdAspect::R4x3 {
        return ctls
            .iter()
            .map(|&ctl| subpicture_stream_id(ctl, aspect))
            .collect();
    }

    let field = |ctl: u32, shift: u32| ((ctl >> shift) & 0x1F) as u8;
    let present = |ctl: u32| ctl & 0x8000_0000 != 0;

    // Case 1: every present entry says wide 0. Entries collide there only if they are distinct
    // streams: apply the alternate field (`letterbox`, `pan_scan`, `4:3`; first on a tie) that
    // gives the most different ids. With none to tell them apart, wide 0 stands.
    let any_nonzero_wide = ctls.iter().any(|&ctl| present(ctl) && field(ctl, 16) != 0);
    if !any_nonzero_wide {
        let distinct = |shift: u32| {
            let ids = ctls.iter().filter(|&&ctl| present(ctl));
            ids.fold(0u32, |seen, &ctl| seen | (1 << field(ctl, shift)))
                .count_ones()
        };
        let mut shift = 16;
        for alt in [8u32, 0, 24] {
            if distinct(alt) > distinct(shift) {
                shift = alt;
            }
        }
        return ctls
            .iter()
            .map(|&ctl| present(ctl).then(|| 0x20 | field(ctl, shift)))
            .collect();
    }

    // Case 2: normal 16:9 PGC with declared `wide` ids. Reserve all declared `wide` bits
    // so no fallback can steal a later stream's real `wide` id, and keep duplicate `ctl`s
    // identical so `dvd.rs` still deduplicates them.
    let mut reserved_wide: u32 = 0;
    for &ctl in ctls {
        if present(ctl) {
            reserved_wide |= 1u32 << field(ctl, 16);
        }
    }
    let mut claimed: u32 = 0;
    let mut seen: Vec<(u32, u8)> = Vec::new();
    let mut out = Vec::with_capacity(ctls.len());
    for &ctl in ctls {
        if !present(ctl) {
            out.push(None);
            continue;
        }
        let wide = field(ctl, 16);
        let repeated = seen.iter().find(|s| s.0 == ctl).map(|s| s.1);
        let chosen = match repeated {
            Some(id) => id,
            None if wide == 0 && (claimed & 1) != 0 => [8u32, 0, 24]
                .into_iter()
                .map(|sh| field(ctl, sh))
                .find(|&n| n != 0 && ((reserved_wide | claimed) & (1u32 << n)) == 0)
                .unwrap_or(0),
            None => wide,
        };
        if repeated.is_none() {
            seen.push((ctl, chosen));
        }
        claimed |= 1u32 << chosen;
        out.push(Some(0x20 | chosen));
    }
    out
}

/// DVD subtitle stream attributes.
#[derive(Debug, Clone)]
pub struct DvdSubtitleAttr {
    pub language: String,
    /// Code extension, byte 5 (libdvdread `subp_attr_t.code_extension`; mpucoder "5 code
    /// extension", SPRM 19): 1 normal, 2 large, 3 children, 5-7 captions, 9 forced, 13-15
    /// director's comments.
    pub code_extension: u8,
}

// ── Constants ───────────────────────────────────────────────────────────────

pub(crate) const VMG_MAGIC: &[u8; 12] = b"DVDVIDEO-VMG";
// TT_SRPT's sector, relative to VIDEO_TS.IFO (u32, VMGI_MAT).
pub(crate) const VMG_TT_SRPT_PTR: usize = 0xC4;
// The shortest VMGI the parsers read: to the end of the TT_SRPT pointer.
pub(crate) const VMG_MIN_LEN: usize = VMG_TT_SRPT_PTR + 4;
// VMG_CATEGORY is the u32 at 0x22 (libdvdread vmgi_mat_t); its second byte is the region mask.
const VMG_REGION_MASK_OFFSET: usize = 0x23;
pub(crate) const VTS_MAGIC: &[u8; 12] = b"DVDVIDEO-VTS";
use crate::consts::SECTOR_BYTES;

// ── Helper: safe binary reads ───────────────────────────────────────────────

/// Read a big-endian u16 from `data` at `offset`, with bounds check.
fn be_u16(data: &[u8], offset: usize) -> Result<u16> {
    let b = offset
        .checked_add(2)
        .and_then(|end| data.get(offset..end))
        .ok_or(Error::IfoParse)?;
    Ok(u16::from_be_bytes([b[0], b[1]]))
}

/// Read a big-endian u32 from `data` at `offset`, with bounds check.
fn be_u32(data: &[u8], offset: usize) -> Result<u32> {
    let b = offset
        .checked_add(4)
        .and_then(|end| data.get(offset..end))
        .ok_or(Error::IfoParse)?;
    Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
}

/// Read a single byte with bounds check.
fn byte_at(data: &[u8], offset: usize) -> Result<u8> {
    data.get(offset).copied().ok_or(Error::IfoParse)
}

// An attribute block's code-extension byte (offset 5 in both the 8-byte audio and 6-byte
// subpicture blocks); 0 "unspecified" when a short test buffer stops before it.
fn code_extension_at(data: &[u8], offset: usize) -> u8 {
    offset
        .checked_add(5)
        .and_then(|o| data.get(o))
        .copied()
        .unwrap_or(0)
}

/// Get a sub-slice with bounds check.
fn sub_slice(data: &[u8], offset: usize, len: usize) -> Result<&[u8]> {
    offset
        .checked_add(len)
        .and_then(|end| data.get(offset..end))
        .ok_or(Error::IfoParse)
}

// ── BCD time parsing ────────────────────────────────────────────────────────

/// The nominal (timecode) frame rate and the exact real-time frame duration
/// implied by a DVD `dvd_time_t` rate flag.
///
/// This distinction is the whole point of the type: `nominal_fps` is the rate
/// at which the BCD *seconds* field advances, while `frame_num / frame_den` is
/// how long a frame actually lasts. For PAL the two agree (25 frames = 1.000 s).
/// For NTSC they do not: the seconds field advances every 30 frames, but the
/// video runs at 30000/1001 fps, so 30 frames occupy 1001/1000 real seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DvdRate {
    /// Frames per timecode second: 25 (PAL) or 30 (NTSC — *not* 29.97).
    pub nominal_fps: u32,
    /// Real seconds per frame as an exact rational, `frame_num / frame_den`.
    pub frame_num: u32,
    /// Denominator of the exact frame duration.
    pub frame_den: u32,
}

impl DvdRate {
    /// Decode bits 7-6 of `dvd_time_t.frame_u`.
    ///
    /// `0b01` = 25 fps (PAL), `0b11` = 30000/1001 fps (NTSC).
    /// `0b00` and `0b10` are unspecified/reserved and yield `None`.
    pub fn from_flag(flag: u8) -> Option<DvdRate> {
        match flag {
            0x01 => Some(DvdRate {
                nominal_fps: 25,
                frame_num: 1,
                frame_den: 25,
            }),
            0x03 => Some(DvdRate {
                nominal_fps: 30,
                frame_num: 1001,
                frame_den: 30000,
            }),
            _ => None,
        }
    }

    /// Exact real-time seconds for a count of timecode frames.
    pub fn frames_to_secs(&self, frames: u64) -> f64 {
        (frames as f64) * (self.frame_num as f64) / (self.frame_den as f64)
    }
}

/// Total non-drop-frame timecode frames in a 4-byte DVD BCD time
/// (`[hours_bcd, minutes_bcd, seconds_bcd, rate_and_frames]`; byte 3 packs
/// the frame-rate flag in bits 7-6 and the frame count in bits 5-0).
///
/// `dvd_time_t` is a timecode, not elapsed wall-clock time.
pub fn bcd_to_frames(bcd: &[u8]) -> Option<(u64, DvdRate)> {
    if bcd.len() < 4 {
        return None;
    }
    let rate = DvdRate::from_flag((bcd[3] >> 6) & 0x03)?;
    let hours = bcd_byte(bcd[0]) as u64;
    let minutes = bcd_byte(bcd[1]) as u64;
    let seconds = bcd_byte(bcd[2]) as u64;
    let frames = bcd_byte(bcd[3] & 0x3F) as u64;
    let tc_secs = hours * 3600 + minutes * 60 + seconds;
    Some((tc_secs * rate.nominal_fps as u64 + frames, rate))
}

/// Convert DVD BCD playback time (4 bytes) to real elapsed seconds.
///
/// See [`bcd_to_frames`] for the layout and for why the timecode must be
/// converted through a frame count rather than read as literal seconds.
///
/// A byte with an invalid BCD digit counts as 0 and the other fields still count, since some
/// authoring tools write malformed times; only an input under 4 bytes is 0.0 as a whole. Without
/// a valid rate flag H:M:S is read as literal seconds and the frame field is ignored.
pub fn bcd_to_secs(bcd: &[u8]) -> f64 {
    match bcd_to_frames(bcd) {
        Some((frames, rate)) => rate.frames_to_secs(frames),
        None => {
            if bcd.len() < 4 {
                return 0.0;
            }
            (bcd_byte(bcd[0]) as f64) * 3600.0
                + (bcd_byte(bcd[1]) as f64) * 60.0
                + (bcd_byte(bcd[2]) as f64)
        }
    }
}

// Whether hours, minutes and seconds of a playback time are BCD. The frame byte is left out: it
// is worth less than a second.
fn bcd_time_valid(t: &[u8]) -> bool {
    t.iter().take(3).all(|b| b >> 4 <= 9 && b & 0x0F <= 9)
}

/// Decode one BCD byte to its decimal value.
/// Returns 0 for invalid BCD (digit > 9).
fn bcd_byte(b: u8) -> u32 {
    let hi = (b >> 4) as u32;
    let lo = (b & 0x0F) as u32;
    if hi > 9 || lo > 9 {
        return 0;
    }
    hi * 10 + lo
}

// ── Top-level entry point ───────────────────────────────────────────────────

/// Read-and-parse convenience over [`parse_vmg_with`] (reads VIDEO_TS.IFO
/// itself). Retained for the diagnostic image tests; production callers reuse
/// already-read bytes via `parse_vmg_with`.
#[cfg(test)]
pub fn parse_vmg(reader: &mut dyn SectorSource, udf: &UdfFs) -> Result<DvdInfo> {
    parse_vmg_with(reader, udf, None)
}

// Parses VIDEO_TS.IFO + all VTS_XX_0.IFO into a DvdInfo. `vmg_bytes`, if
// `Some`, reuses already-read VIDEO_TS.IFO bytes instead of re-reading the
// file; the parse is byte-for-byte identical either way.
pub(crate) fn parse_vmg_with(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    vmg_bytes: Option<&[u8]>,
) -> Result<DvdInfo> {
    let read;
    let vmg_data: &[u8] = match vmg_bytes {
        Some(bytes) => bytes,
        None => {
            read = udf.read_file(reader, "/VIDEO_TS/VIDEO_TS.IFO")?;
            &read
        }
    };

    // Validate VMG magic
    if vmg_data.len() < 12 || &vmg_data[0..12] != VMG_MAGIC {
        return Err(Error::IfoParse);
    }

    // Minimum size: need at least through the TT_SRPT pointer at offset 0xC4
    if vmg_data.len() < VMG_MIN_LEN {
        return Err(Error::IfoParse);
    }

    // The TT_SRPT pointer is at 0xC4 per the DVD-Video VMGI spec.
    // (An informal '62-65' / 0x3E note seen elsewhere is wrong — do not use it.)
    let tt_srpt_sector = be_u32(vmg_data, VMG_TT_SRPT_PTR)?;

    // Read TT_SRPT — it's at the given sector offset relative to the start of VIDEO_TS.IFO.
    // In the IFO file data we already have, sector offsets are relative to the IFO start.
    let tt_srpt_offset = (tt_srpt_sector as usize)
        .checked_mul(SECTOR_BYTES)
        .ok_or(Error::IfoParse)?;

    // The whole file was read, so a TT_SRPT past its end does not exist.
    if tt_srpt_offset + TT_SRPT_HEADER_LEN > vmg_data.len() {
        return Err(Error::IfoParse);
    }

    let mut table = parse_tt_srpt(vmg_data, tt_srpt_offset)?;
    // A table with no title left is the caller's: it takes the whole BUP, navigation too.
    let mut bup = None;
    if !table.complete && !table.playback.is_empty() {
        match fuller_bup_table(reader, udf, &table)? {
            Some((whole, data, at)) => {
                tracing::warn!(target: "freemkv::scan", "VIDEO_TS.IFO's title table is damaged; using its BUP's");
                table = whole;
                bup = Some((data, at));
            }
            None => {
                tracing::warn!(target: "freemkv::scan", "the title table in use is damaged and VIDEO_TS.BUP gives no better one")
            }
        }
    }
    let TtSrpt {
        titles: title_set_map,
        playback: title_playback,
        mut complete,
    } = table;

    // Parse each VTS IFO
    let mut title_sets = Vec::new();
    let mut skipped = 0usize;
    for (&vts_number, titles_info) in &title_set_map {
        match parse_vts(reader, udf, vts_number, titles_info) {
            Ok(ts) => {
                if ts.titles.iter().any(DvdTitle::has_inverted_cell) {
                    tracing::warn!(target: "freemkv::scan", vts = vts_number, "a cell ends before it starts in the copy of the title set in use; its content is missing from the title");
                }
                complete &= ts.titles.len() >= titles_info.len();
                title_sets.push(ts)
            }
            // A Stop or a dead bus is no placeholder title set: omitting it here would
            // silently truncate the scan.
            Err(e) if fatal_read_of(reader, &e) => return Err(e),
            Err(e) => {
                // Some discs carry placeholder TT_SRPT entries for title sets that
                // aren't really there, so one failure isn't fatal — but it must not
                // be silent, since swallowing it can hide many dropped titles.
                skipped += 1;
                complete = false;
                tracing::warn!(
                    target: "freemkv::scan",
                    vts = vts_number,
                    titles = titles_info.len(),
                    error = %e,
                    "title set could not be parsed; its titles are omitted"
                );
                continue;
            }
        }
    }

    if skipped > 0 {
        tracing::warn!(
            target: "freemkv::scan",
            skipped,
            kept = title_sets.len(),
            declared = title_set_map.len(),
            "some title sets were omitted from the scan"
        );
    }
    // Names are mapped through the title table in use; the IFO's text data is the second choice.
    let mut chapter_names = bup
        .as_ref()
        .map(|(data, at)| parse_txtdt_chapter_names(data, *at))
        .unwrap_or_default();
    if chapter_names.is_empty() {
        chapter_names = parse_txtdt_chapter_names(vmg_data, tt_srpt_offset);
    }
    Ok(DvdInfo {
        title_sets,
        chapter_names,
        region_mask: vmg_data[VMG_REGION_MASK_OFFSET],
        title_playback,
        complete,
        bup_vmg: bup.map(|(data, _)| data),
    })
}

// Maximum TT_SRPT entries honoured (DVD-Video's own 99-title cap). The on-disc count is an
// untrusted u16; without this, a crafted IFO could declare 65535 entries and blow up memory
// re-parsing PGCs.
pub(crate) const MAX_TT_SRPT_TITLES: usize = 99;

// TT_SRPT: an 8-byte header, then 12-byte entries with the VTS number and the title's number in it.
pub(crate) const TT_SRPT_HEADER_LEN: usize = 8;
pub(crate) const TT_SRPT_ENTRY_LEN: usize = 12;
pub(crate) const TT_SRPT_VTSN: usize = 6;
pub(crate) const TT_SRPT_VTS_TTN: usize = 7;

/// The VMG title table, in one walk.
pub(crate) struct TtSrpt {
    /// Per title set, each title's (chapter_count, vts_title_number).
    pub titles: std::collections::BTreeMap<u8, Vec<(u16, u8)>>,
    /// Each title's playback type byte, keyed (vts_number, vts_title_num); duplicate
    /// entries' bytes are OR-ed, so no entry's warning flag is lost.
    pub playback: std::collections::BTreeMap<(u8, u8), u8>,
    /// Every declared entry was read and kept: none past the cap or the table, none
    /// naming title set or title 0. A duplicate entry loses nothing.
    pub complete: bool,
}

// The titles of `table` whose title set has an IFO or a BUP on the disc.
fn present_titles(udf: &UdfFs, table: &TtSrpt) -> usize {
    let files = crate::udf::FileIndex::of(udf.find_dir("/VIDEO_TS"));
    let present = |vts: u8| {
        ["IFO", "BUP"]
            .iter()
            .any(|ext| files.get(&format!("VTS_{vts:02}_0.{ext}")).is_some())
    };
    (table.titles.iter())
        .filter(|(vts, _)| present(**vts))
        .map(|(_, titles)| titles.len())
        .sum()
}

// The title table of VIDEO_TS.BUP, with the file and the table's place in it, when it lists more
// titles the disc has than `ifo`, or as many and is whole. `Err` for a Stop or a dead bus: what
// the copy holds is then unknown.
fn fuller_bup_table(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    ifo: &TtSrpt,
) -> Result<Option<(TtSrpt, Vec<u8>, usize)>> {
    let data = match udf.read_file(reader, "/VIDEO_TS/VIDEO_TS.BUP") {
        Ok(data) => data,
        Err(e) if fatal_read_of(reader, &e) => return Err(e),
        Err(e) => {
            tracing::warn!(target: "freemkv::scan", code = e.code(), "VIDEO_TS.BUP cannot be read");
            return Ok(None);
        }
    };
    if data.get(..12) != Some(&VMG_MAGIC[..]) {
        return Ok(None);
    }
    let Some(at) = be_u32(&data, VMG_TT_SRPT_PTR)
        .ok()
        .and_then(|sector| (sector as usize).checked_mul(SECTOR_BYTES))
    else {
        return Ok(None);
    };
    Ok(parse_tt_srpt(&data, at)
        .ok()
        .filter(|t| {
            let (ours, theirs) = (present_titles(udf, ifo), present_titles(udf, t));
            theirs > ours || (theirs == ours && t.complete && !t.playback.is_empty())
        })
        .map(|t| (t, data, at)))
}

// Parses the VMG TT_SRPT. Clamps the declared entry count to MAX_TT_SRPT_TITLES and drops
// duplicate (vts_number, vts_title_num) pairs, OR-ing their playback type flags.
pub(crate) fn parse_tt_srpt(vmg_data: &[u8], tt_srpt_offset: usize) -> Result<TtSrpt> {
    let num_titles = be_u16(vmg_data, tt_srpt_offset)? as usize;
    let mut complete = num_titles <= MAX_TT_SRPT_TITLES;
    if num_titles > MAX_TT_SRPT_TITLES {
        tracing::warn!(
            target: "freemkv::scan",
            declared = num_titles,
            cap = MAX_TT_SRPT_TITLES,
            "TT_SRPT title count exceeds the DVD-Video maximum, clamping"
        );
    }
    let num_titles = num_titles.min(MAX_TT_SRPT_TITLES);

    let entries_start = tt_srpt_offset + TT_SRPT_HEADER_LEN;
    let mut title_set_map: std::collections::BTreeMap<u8, Vec<(u16, u8)>> =
        std::collections::BTreeMap::new();
    let mut playback = std::collections::BTreeMap::new();
    let mut dropped = 0usize;

    for i in 0..num_titles {
        let base = entries_start + i * TT_SRPT_ENTRY_LEN;
        if base + TT_SRPT_ENTRY_LEN > vmg_data.len() {
            complete = false;
            dropped += num_titles - i;
            break; // truncated — parse what we can
        }

        let num_chapters = be_u16(vmg_data, base + 2)?;
        let vts_number = byte_at(vmg_data, base + TT_SRPT_VTSN)?;
        let vts_title_num = byte_at(vmg_data, base + TT_SRPT_VTS_TTN)?;

        // Both numbers are 1-based; a 0 title number would alias title 1's PGC.
        if vts_number == 0 || vts_title_num == 0 {
            complete = false;
            dropped += 1;
            continue; // invalid
        }
        // A duplicate entry for the same VTS title adds only its warning flags.
        let duplicate = playback.contains_key(&(vts_number, vts_title_num));
        *playback.entry((vts_number, vts_title_num)).or_insert(0) |= vmg_data[base];
        if duplicate {
            continue;
        }

        title_set_map
            .entry(vts_number)
            .or_default()
            .push((num_chapters, vts_title_num));
    }
    if dropped > 0 {
        tracing::warn!(
            target: "freemkv::scan",
            dropped,
            declared = num_titles,
            "TT_SRPT entries that name no title, or lie past the IFO, are dropped"
        );
    }

    Ok(TtSrpt {
        titles: title_set_map,
        playback,
        complete,
    })
}

// ── Text data (chapter names) ───────────────────────────────────────────────

// The text data manager (TXTDT_MG) has no public spec; this layout matches libdvdread's
// partial structs and a disc dump. VMGI 0xD4 is its sector, relative to VIDEO_TS.IFO.
const TXTDT_MG_PTR: usize = 0xD4;
// 12-byte id, u16 reserved, u16 unit count, u32 last byte; then 8-byte unit pointers
// (u16 language, u8 reserved, u8 charset, u32 start byte from the TXTDT_MG).
const TXTDT_MG_HDR: usize = 0x14;
// A unit opens with 204 bytes, then u16 count (two per item), u16 reserved, 8-byte items
// (u8 kind, 5 bytes, u16 offset from the count) and tab-separated strings.
const TXTDT_LU_ITEMS: usize = 204;
const TXTDT_ITEM_TITLE: u8 = 0x02;
const TXTDT_ITEM_CHAPTER: u8 = 0x04;
const TXTDT_CHARSET_ISO646: u8 = 0x01;
const TXTDT_CHARSET_ISO8859_1: u8 = 0x11;
// Longest name accepted; a missing terminator would otherwise swallow the table.
const TXTDT_MAX_NAME: usize = 255;

// Chapter names per TT_SRPT title, mapped to (vts_number, vts_title_num). A title
// whose name count differs from its TT_SRPT chapter count is dropped rather than
// risk naming the wrong chapters. Never fails: absent or bad text data is no names.
fn parse_txtdt_chapter_names(
    vmg: &[u8],
    tt_srpt_offset: usize,
) -> std::collections::BTreeMap<(u8, u8), Vec<Option<String>>> {
    let mut out = std::collections::BTreeMap::new();
    let Some(text_titles) = txtdt_titles(vmg) else {
        return out;
    };
    let declared = be_u16(vmg, tt_srpt_offset).map_or(0, usize::from);
    for (i, names) in text_titles
        .into_iter()
        .enumerate()
        .take(declared.min(MAX_TT_SRPT_TITLES))
    {
        let e = tt_srpt_offset + TT_SRPT_HEADER_LEN + i * TT_SRPT_ENTRY_LEN;
        let (Ok(chapters), Ok(vts), Ok(ttn)) = (
            be_u16(vmg, e + 2),
            byte_at(vmg, e + TT_SRPT_VTSN),
            byte_at(vmg, e + TT_SRPT_VTS_TTN),
        ) else {
            break;
        };
        if names.len() != usize::from(chapters) {
            tracing::debug!(
                target: "freemkv::scan",
                title = i + 1,
                chapters,
                names = names.len(),
                "dvd text data chapter names do not match the title; ignored"
            );
            continue;
        }
        if names.iter().any(Option::is_some) {
            out.entry((vts, ttn)).or_insert(names);
        }
    }
    out
}

// The first language unit's chapter names, grouped by title in text-data order. Every
// read is bounded by the TXTDT_MG's own last byte and the IFO length.
fn txtdt_titles(vmg: &[u8]) -> Option<Vec<Vec<Option<String>>>> {
    let sector = be_u32(vmg, TXTDT_MG_PTR).ok()?;
    if sector == 0 {
        return None;
    }
    let mg = (sector as usize).checked_mul(SECTOR_BYTES)?;
    let last = be_u32(vmg, mg.checked_add(0x10)?).ok()? as usize;
    let end = mg.checked_add(last)?.saturating_add(1).min(vmg.len());
    let data = vmg.get(mg..end)?;
    if be_u16(data, 0x0E).ok()? == 0 {
        return None;
    }
    let charset = byte_at(data, TXTDT_MG_HDR + 3).ok()?;
    let lu = be_u32(data, TXTDT_MG_HDR + 4).ok()? as usize;
    let base = lu.checked_add(TXTDT_LU_ITEMS)?;
    let items = usize::from(be_u16(data, base).ok()?) / 2;

    let mut titles: Vec<Vec<Option<String>>> = Vec::new();
    for i in 0..items {
        let item = base + 4 + i * 8;
        let (Ok(kind), Ok(off)) = (byte_at(data, item), be_u16(data, item + 6)) else {
            break;
        };
        match kind {
            TXTDT_ITEM_TITLE => titles.push(Vec::new()),
            TXTDT_ITEM_CHAPTER => {
                if let Some(t) = titles.last_mut() {
                    t.push(txtdt_name(data, base + usize::from(off), charset));
                }
            }
            _ => {}
        }
    }
    Some(titles)
}

// One tab- or NUL-terminated name. Unknown charsets pass only plain ASCII; empty,
// overlong or control-bearing names are `None` so the caller keeps its fallback.
fn txtdt_name(data: &[u8], at: usize, charset: u8) -> Option<String> {
    // Never look past the longest name: thousands of items can share one unterminated run.
    let raw = data.get(at..)?;
    let raw = &raw[..raw.len().min(TXTDT_MAX_NAME + 1)];
    let raw = &raw[..raw
        .iter()
        .position(|&b| b == b'\t' || b == 0)
        .unwrap_or(raw.len())];
    if raw.len() > TXTDT_MAX_NAME {
        return None;
    }
    let latin1 = matches!(charset, TXTDT_CHARSET_ISO646 | TXTDT_CHARSET_ISO8859_1);
    if !latin1 && !raw.is_ascii() {
        return None;
    }
    let name: String = raw.iter().map(|&b| char::from(b)).collect();
    if name.chars().any(char::is_control) {
        return None;
    }
    let name = name.trim();
    (!name.is_empty()).then(|| name.to_string())
}

// Builds a one-language TXTDT_MG of `(kind, text)` items in the layout parsed above.
#[cfg(test)]
pub(crate) fn build_txtdt_mg(charset: u8, items: &[(u8, &[u8])]) -> Vec<u8> {
    let lu = TXTDT_MG_HDR + 8;
    let base = lu + TXTDT_LU_ITEMS;
    let mut d = vec![0u8; base + 4 + items.len() * 8];
    d[0x0E..0x10].copy_from_slice(&1u16.to_be_bytes());
    d[TXTDT_MG_HDR + 3] = charset;
    d[TXTDT_MG_HDR + 4..TXTDT_MG_HDR + 8].copy_from_slice(&(lu as u32).to_be_bytes());
    d[base..base + 2].copy_from_slice(&(items.len() as u16 * 2).to_be_bytes());
    for (i, (kind, text)) in items.iter().enumerate() {
        let item = base + 4 + i * 8;
        let off = (d.len() - base) as u16;
        d[item] = *kind;
        d[item + 4] = 0x30;
        d[item + 6..item + 8].copy_from_slice(&off.to_be_bytes());
        d.extend_from_slice(text);
        d.push(b'\t');
    }
    let last = (d.len() - 1) as u32;
    d[0x10..0x14].copy_from_slice(&last.to_be_bytes());
    d
}

// Appends `txtdt` to a VMG at the next sector boundary and points 0xD4 at it.
#[cfg(test)]
pub(crate) fn with_txtdt(mut vmg: Vec<u8>, txtdt: &[u8]) -> Vec<u8> {
    let sector = vmg.len().div_ceil(SECTOR_BYTES);
    vmg.resize(sector * SECTOR_BYTES, 0);
    vmg[TXTDT_MG_PTR..TXTDT_MG_PTR + 4].copy_from_slice(&(sector as u32).to_be_bytes());
    vmg.extend_from_slice(txtdt);
    vmg
}

// ── VTS parser ──────────────────────────────────────────────────────────────

/// Parse VTS_XX_0.IFO for one title set, falling back to its VTS_XX_0.BUP copy when the IFO
/// fails, keeps fewer titles than `titles_info` declares, has a title with no cells or with cut or
/// damaged ones, or has titles its part table does not place or whose part list does not read.
/// `Err` for a Stop or a dead bus under either: what the copy holds is then unknown.
///
/// `titles_info` is a list of (chapter_count, vts_title_number) from TT_SRPT.
fn parse_vts(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    vts_number: u8,
    titles_info: &[(u16, u8)],
) -> Result<DvdTitleSet> {
    let path = format!("/VIDEO_TS/VTS_{vts_number:02}_0.IFO");
    let mut partial = None;
    let mut err = None;
    // Titles kept, then those whose PGC the part table proved, then those with all their cells (a
    // title without any may have a damaged PGC), then those whose part list reads.
    let rank = |ts: &DvdTitleSet| {
        (
            ts.titles.len(),
            ts.titles.iter().filter(|t| t.mapped).count(),
            ts.titles.iter().filter(|t| t.whole()).count(),
            ts.titles.iter().filter(|t| t.pgcs > 0).count(),
        )
    };
    let all = titles_info.len();
    let want = (all, all, all, all);
    match parse_vts_file(reader, udf, &path, &path, vts_number, titles_info) {
        Ok(ts) if rank(&ts) >= want => return Ok(ts),
        Ok(ts) => partial = Some(ts),
        Err(e) if fatal_read_of(reader, &e) => return Err(e),
        Err(e) => err = Some(e),
    }
    let bup = format!("/VIDEO_TS/VTS_{vts_number:02}_0.BUP");
    let used = match parse_vts_file(reader, udf, &bup, &path, vts_number, titles_info) {
        Ok(ts) if partial.as_ref().is_none_or(|p| rank(&ts) > rank(p)) => {
            tracing::warn!(
                target: "freemkv::scan",
                vts = vts_number,
                code = err.as_ref().map(|e: &Error| e.code()),
                "VTS IFO bad; using BUP"
            );
            ts
        }
        Err(e) if fatal_read_of(reader, &e) => return Err(e),
        other => {
            // The same fault in both is said once, by the caller.
            if let Err(e) = &other
                && err.as_ref().is_none_or(|i| i.code() != e.code())
            {
                tracing::warn!(
                    target: "freemkv::scan",
                    vts = vts_number,
                    code = e.code(),
                    "VTS IFO incomplete or damaged, and its BUP cannot be used"
                );
            }
            match (partial, err) {
                (Some(ts), _) => ts,
                (None, Some(e)) => return Err(e),
                (None, None) => return Err(Error::IfoParse),
            }
        }
    };
    if rank(&used).1 < used.titles.len() {
        tracing::warn!(target: "freemkv::scan", vts = vts_number, "the part table in use does not place every title; the rest are matched to PGCs by position");
    } else if used.titles.iter().any(|t| t.pgcs == 0) {
        tracing::warn!(target: "freemkv::scan", vts = vts_number, "a title's part list in use is unreadable; it may start early or miss later parts");
    }
    if used.titles.iter().any(|t| t.cells.is_empty()) {
        tracing::debug!(target: "freemkv::scan", vts = vts_number, "a title has no cells in the copy of the VTS IFO in use");
    }
    Ok(used)
}

// Parses the IFO bytes at `src` (IFO or BUP). Cell sectors are relative to the IFO's LBA, so
// `ifo_path` anchors the title VOBS even when the bytes come from the BUP.
fn parse_vts_file(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    src: &str,
    ifo_path: &str,
    vts_number: u8,
    titles_info: &[(u16, u8)],
) -> Result<DvdTitleSet> {
    let path = ifo_path;
    let vts_data = udf.read_file(reader, src)?;

    // Validate VTS magic
    if vts_data.len() < 12 || &vts_data[0..12] != VTS_MAGIC {
        return Err(Error::IfoParse);
    }

    // Need at least 0x204 bytes for header fields
    if vts_data.len() < 0x204 {
        return Err(Error::IfoParse);
    }

    // VTSI_MAT (VTS_xx_0.IFO header) field offsets — fixed by the DVD-Video
    // spec (the VTSI management table). The offsets are constant; the sector
    // values they point to are per-disc.
    const VTSTT_VOBS_OFFSET: usize = 0xC4; // VTS title VOBS start sector (feature)
    const VTS_PTT_SRPT_OFFSET: usize = 0xC8; // VTS_PTT_SRPT sector pointer
    const VTS_PGCIT_OFFSET: usize = 0xCC; // VTS_PGCIT sector pointer

    // VTS_PGCIT sector pointer
    let pgcit_sector = be_u32(&vts_data, VTS_PGCIT_OFFSET)?;

    // First sector of the VTS **Title** VOBS (`vtstt_vobs`), which PGC cell extents
    // are relative to (offset 0xC0/`vtsm_vobs` is the *menu* VOBS, not the movie).
    // It's relative to this IFO file, so rebase by the IFO's on-disc LBA (UDF FS).
    let vtstt_vobs = be_u32(&vts_data, VTSTT_VOBS_OFFSET)?;
    let vob_start_sector = match udf.file_start_lba(reader, path) {
        Ok(ifo_lba) => ifo_lba.saturating_add(vtstt_vobs),
        Err(e) if src == ifo_path || fatal_read_of(reader, &e) => return Err(e),
        // The IFO's place on the disc is lost with it: the title VOBS starts at its first VOB.
        Err(e) => {
            tracing::warn!(target: "freemkv::scan", vts = vts_number, code = e.code(), "VTS IFO not located; using its first VOB's place");
            udf.file_start_lba(reader, &format!("/VIDEO_TS/VTS_{vts_number:02}_1.VOB"))?
        }
    };

    // Video attributes at offset 0x200 (2 bytes)
    let video = parse_video_attr(&vts_data)?;

    // Audio streams: count at 0x202 (u16 BE), then 8 bytes each starting at 0x204
    let num_audio = be_u16(&vts_data, 0x200 + 2)?;
    let num_audio = std::cmp::min(num_audio, 8) as usize; // cap at 8
    let mut audio_streams = Vec::with_capacity(num_audio);
    for i in 0..num_audio {
        let aoff = 0x204 + i * 8;
        if aoff + 8 > vts_data.len() {
            break;
        }
        audio_streams.push(parse_audio_attr(&vts_data, aoff)?);
    }

    // Subtitle streams: count at 0x254 (u16 BE), then 6 bytes each starting at 0x256
    let num_subs = if vts_data.len() >= 0x256 {
        be_u16(&vts_data, 0x254).unwrap_or(0)
    } else {
        0
    };
    let num_subs = std::cmp::min(num_subs, 32) as usize; // cap at 32
    let mut subtitle_streams = Vec::with_capacity(num_subs);
    for i in 0..num_subs {
        let soff = 0x256 + i * 6;
        if soff + 6 > vts_data.len() {
            break;
        }
        subtitle_streams.push(parse_subtitle_attr(&vts_data, soff)?);
    }

    // Parse PGC information table
    let pgcit_offset = (pgcit_sector as usize)
        .checked_mul(SECTOR_BYTES)
        .ok_or(Error::IfoParse)?;
    // PTT_SRPT maps each title number to its PGC; sector 0 means absent.
    let ptt_offset = (be_u32(&vts_data, VTS_PTT_SRPT_OFFSET)? as usize)
        .checked_mul(SECTOR_BYTES)
        .ok_or(Error::IfoParse)?;
    let titles = parse_pgcit(&vts_data, pgcit_offset, ptt_offset, titles_info)?;

    Ok(DvdTitleSet {
        vts_number,
        vob_start_sector,
        video,
        audio_streams,
        subtitle_streams,
        titles,
    })
}

// ── Attribute parsers ───────────────────────────────────────────────────────

// VTS_V_ATR byte 0: bits 7-6 mpeg_version | 5-4 video_format | 3-2
// display_aspect | 1-0 permitted_df (the earlier bug misread bits 1-0).
const V_ATR_VIDEO_FORMAT_SHIFT: u8 = 4;
const V_ATR_ASPECT_SHIFT: u8 = 2;
const V_ATR_FIELD_MASK: u8 = 0x03;
// video_format field values (2/3 are reserved → parsed as NTSC).
pub(crate) const VIDEO_FORMAT_NTSC: u8 = 0;
pub(crate) const VIDEO_FORMAT_PAL: u8 = 1;
// display_aspect_ratio field values (1/2 are reserved → parsed as 4:3).
pub(crate) const ASPECT_4X3: u8 = 0;
pub(crate) const ASPECT_16X9: u8 = 3;

// Composes a VTS_V_ATR byte 0 from its video_format/display_aspect fields,
// mirroring parse_video_attr's layout. Test-only, for self-documenting fixtures.
#[cfg(test)]
pub(crate) fn v_atr_byte(video_format: u8, display_aspect: u8) -> u8 {
    // mpeg_version = 1: an MPEG-2 stream's.
    0x40 | (video_format << V_ATR_VIDEO_FORMAT_SHIFT) | (display_aspect << V_ATR_ASPECT_SHIFT)
}

/// Parse video attributes from VTS header offset 0x200.
fn parse_video_attr(data: &[u8]) -> Result<DvdVideoAttr> {
    let b0 = byte_at(data, 0x200)?;

    // video_format (bits 5-4): NTSC / PAL; reserved values (2/3) → NTSC.
    let standard = match (b0 >> V_ATR_VIDEO_FORMAT_SHIFT) & V_ATR_FIELD_MASK {
        VIDEO_FORMAT_PAL => TvSystem::Pal,
        VIDEO_FORMAT_NTSC => TvSystem::Ntsc,
        _ => TvSystem::Ntsc,
    };

    // display_aspect_ratio (bits 3-2): 4:3 / 16:9; reserved values (1/2) → 4:3.
    let aspect = match (b0 >> V_ATR_ASPECT_SHIFT) & V_ATR_FIELD_MASK {
        ASPECT_16X9 => DvdAspect::R16x9,
        ASPECT_4X3 => DvdAspect::R4x3,
        _ => DvdAspect::R4x3,
    };

    let resolution = match standard {
        TvSystem::Pal => Resolution::R576i,
        TvSystem::Ntsc => Resolution::R480i,
    };

    // Bits 7-6: mpeg_version, 0 = MPEG-1. Two zero bytes are "unspecified" (libdvdread), and
    // DVD video is then taken as MPEG-2.
    let b1 = data.get(0x201).copied().unwrap_or(0);
    let codec = match b0 >> 6 == 0 && (b0, b1) != (0, 0) {
        true => Codec::Mpeg1,
        false => Codec::Mpeg2,
    };
    // Sizes 1-3 are narrower or half height, and `Resolution` has no name for them.
    let picture_size = (b1 >> 2) & V_ATR_FIELD_MASK;
    if picture_size != 0 {
        tracing::warn!(target: "freemkv::scan", picture_size, "DVD video is not full size; it is listed as full size");
    }

    Ok(DvdVideoAttr {
        codec,
        resolution,
        aspect,
        standard,
    })
}

// Parses one audio stream attribute block (8 bytes at `offset`). pub(crate) so src/mux/mkv.rs's
// cross-module tests can call the real parser directly.
pub(crate) fn parse_audio_attr(data: &[u8], offset: usize) -> Result<DvdAudioAttr> {
    let b0 = byte_at(data, offset)?;
    let b1 = byte_at(data, offset + 1)?;

    let coding_mode = (b0 >> 5) & 0x07;
    // Modes 2 and 3 are both MPEG audio Layer II (3 adds the multichannel
    // extension), so both map to Codec::Mp2. Mode 2 previously mapped to the
    // video codec Codec::Mpeg1, so the audio stream was classified as video.
    let codec = match coding_mode {
        0 => Codec::Ac3,
        2 | 3 => Codec::Mp2,
        4 => Codec::Lpcm,
        6 => Codec::Dts,
        _ => Codec::Unknown(coding_mode),
    };

    let sample_rate_flag = (b1 >> 4) & 0x03; // sample_frequency: byte 1 bits 5-4 (DVD-Video audio attributes)
    let sample_rate = match sample_rate_flag {
        0 => 48000,
        1 => 96000,
        _ => 48000,
    };

    let channels = (b1 & 0x07) + 1; // (channels - 1) in low 3 bits of byte 1

    // Language code: bytes 2-3 as ISO 639-1 (the DVD-Video spec's form).
    let lang_bytes = sub_slice(data, offset + 2, 2)?;
    let language = dvd_lang_to_iso639_2(&parse_raw_dvd_lang_bytes(lang_bytes));

    Ok(DvdAudioAttr {
        codec,
        channels,
        sample_rate,
        language,
        mpeg_ext: coding_mode == 3,
        code_extension: code_extension_at(data, offset),
    })
}

/// The on-wire `private_stream_1` sub-stream id of physical audio stream `n` (0..=7):
/// AC-3 `0x80|n`, DTS `0x88|n`, LPCM `0xA0|n`; `None` for MPEG audio (its own PES id).
pub(crate) fn audio_sub_stream_id(codec: Codec, n: u8) -> Option<u8> {
    match codec {
        Codec::Ac3 => Some(0x80 | n), // VLC ps.h: "( i_id&0xf8 ) == 0x80 || /* 0x80 -> 0x87 */"
        Codec::Dts => Some(0x88 | n), // VLC ps.h: "( i_id&0xf8 ) == 0x88 || /* 0x88 -> 0x8f"
        Codec::Lpcm => Some(0xA0 | n), // mpucoder LPCM: "1010 0***b *** = Audio stream number"
        _ => None,
    }
}

/// The routing PID of physical audio stream `n` (0..=7), shared with the demuxer's
/// `dvd_pid()`: `0xBD00 | sub-id` on `private_stream_1`, or MPEG audio's own PES id `0xC0|n`.
pub(crate) fn audio_pid(codec: Codec, n: u8) -> Option<u16> {
    match codec {
        // mpucoder PES: "0xC0 - 0xDF MPEG-1 or MPEG-2 audio stream number x xxxx".
        Codec::Mp2 => crate::mux::ps::dvd_mpeg_audio_pid(0xC0 | n),
        _ => audio_sub_stream_id(codec, n).and_then(crate::mux::ps::dvd_audio_pid),
    }
}

/// The physical stream number (0..=7) of one PGC_AST_CTL entry, or `None` when the
/// stream is absent from the PGC. Bits 14-11 are reserved (libdvdnav masks `& 0x07`).
pub(crate) fn audio_stream_number(ctl: u16) -> Option<u8> {
    // libdvdnav vm_get_audio_stream: "if((vm->state).pgc->audio_control[audioN] & (1<<15))"
    // then "streamN = ((vm->state).pgc->audio_control[audioN] >> 8) & 0x07;".
    (ctl & 0x8000 != 0).then_some(((ctl >> 8) & 0x07) as u8)
}

/// Parse one subtitle stream attribute block (6 bytes at `offset`).
fn parse_subtitle_attr(data: &[u8], offset: usize) -> Result<DvdSubtitleAttr> {
    // Language code: bytes 2-3 as ISO 639-1 (the DVD-Video spec's form).
    let lang_bytes = sub_slice(data, offset + 2, 2)?;
    let language = dvd_lang_to_iso639_2(&parse_raw_dvd_lang_bytes(lang_bytes));

    Ok(DvdSubtitleAttr {
        language,
        code_extension: code_extension_at(data, offset),
    })
}

// Decodes the raw 2-byte on-disc language code: lowercase a-z taken verbatim, all-zero means
// unspecified (empty), else an ASCII-alphanumeric salvage.
fn parse_raw_dvd_lang_bytes(lang_bytes: &[u8]) -> String {
    if lang_bytes[0] >= b'a'
        && lang_bytes[0] <= b'z'
        && lang_bytes[1] >= b'a'
        && lang_bytes[1] <= b'z'
    {
        String::from_utf8_lossy(lang_bytes).to_string()
    } else if lang_bytes[0] == 0 && lang_bytes[1] == 0 {
        String::new()
    } else {
        lang_bytes
            .iter()
            .filter(|&&b| b.is_ascii_alphanumeric())
            .map(|&b| b as char)
            .collect()
    }
}

// Converts a DVD IFO audio/subtitle language code (ISO 639-1, or empty) to ISO 639-2 for
// Matroska/MP4 language fields; unrecognized/empty -> "und".
fn dvd_lang_to_iso639_2(raw: &str) -> String {
    crate::labels::vocab::iso639_1_to_iso639_2(raw)
        .unwrap_or("und")
        .to_string()
}

// ── PGC parser ──────────────────────────────────────────────────────────────

// PGC fields (libdvdread pgc_t): the next PGC's number, and the playback mode (0 = in order).
const PGC_NEXT_PGCN: usize = 0x9C;
const PGC_PG_PLAYBACK_MODE: usize = 0xA2;
// Its u16 table offsets, from the PGC's start: commands, program map, cell playback.
pub(crate) const PGC_CMD_TBL_PTR: usize = 0xE4;
const PGC_PGM_MAP_PTR: usize = 0xE6;
const PGC_CELL_PLAYBACK_PTR: usize = 0xE8;

// One entry of the cell playback table.
const CELL_PLAYBACK_LEN: usize = 24;

// Whether the PGC plays its programs in order and links to no next PGC.
fn unchained_in_order(data: &[u8], pgc_offset: usize) -> Result<bool> {
    Ok(byte_at(data, pgc_offset + PGC_PG_PLAYBACK_MODE)? == 0
        && be_u16(data, pgc_offset + PGC_NEXT_PGCN)? == 0)
}

// PTTN is a 10-bit number in every command that takes one.
const MAX_PTTS: usize = 1023;

// The byte range, relative to `ptt_offset`, of title `ttn`'s part entries: from its offset to
// the next higher offset of any title (a later title at the same one leaves it none), else to
// the table's last byte. `None` when it holds none.
fn ptt_srpt_span(data: &[u8], ptt_offset: usize, ttn: u8) -> Option<(usize, usize)> {
    if ptt_offset == 0 || ttn == 0 {
        return None;
    }
    let count = usize::from(be_u16(data, ptt_offset).ok()?);
    let table_end = (be_u32(data, ptt_offset.checked_add(4)?).ok()? as usize).checked_add(1)?;
    if usize::from(ttn) > count {
        return None;
    }
    let at = |t: usize| {
        let entry = ptt_offset.checked_add(8 + (t - 1) * 4)?;
        be_u32(data, entry).ok().map(|r| r as usize)
    };
    let start = at(usize::from(ttn))?;
    let end = (1..=count)
        .map_while(|t| at(t).map(|o| (t, o)))
        .filter(|&(t, o)| o > start || (o == start && t > usize::from(ttn)))
        .fold(table_end, |end, (_, o)| end.min(o));
    (start.checked_add(4)? <= end).then_some((start, end))
}

// 0-based PGC index of title `ttn`'s first part-of-title, from VTS_PTT_SRPT at `ptt_offset`
// (count, reserved, last byte, u32 offsets to (pgcn, pgn) entries); None if absent/unusable.
fn ptt_srpt_pgc_index(data: &[u8], ptt_offset: usize, ttn: u8) -> Option<usize> {
    let (start, _) = ptt_srpt_span(data, ptt_offset, ttn)?;
    let pgcn = be_u16(data, ptt_offset.checked_add(start)?).ok()?;
    usize::from(pgcn).checked_sub(1)
}

// Title `ttn`'s part-of-title entries, (PGCN, PGN) each, in chapter order; `None` when the
// table is absent or does not hold the title.
fn ptt_srpt_parts(data: &[u8], ptt_offset: usize, ttn: u8) -> Option<Vec<(u16, u16)>> {
    let (start, end) = ptt_srpt_span(data, ptt_offset, ttn)?;
    if (end - start) / 4 > MAX_PTTS {
        return None;
    }
    let mut parts = Vec::new();
    let mut rel = start;
    while rel.checked_add(4)? <= end {
        let entry = ptt_offset.checked_add(rel)?;
        parts.push((be_u16(data, entry).ok()?, be_u16(data, entry + 2).ok()?));
        rel += 4;
    }
    Some(parts)
}

// Distinct PGCs title `ttn`'s part-of-title entries point at, 0 when unreadable. A title
// split across PGCs is read from its first PGC only; the caller warns on > 1.
fn ptt_srpt_pgc_count(data: &[u8], ptt_offset: usize, ttn: u8) -> usize {
    let mut pgcns: Vec<u16> = ptt_srpt_parts(data, ptt_offset, ttn)
        .unwrap_or_default()
        .into_iter()
        .map(|(pgcn, _)| pgcn)
        .collect();
    pgcns.sort_unstable();
    pgcns.dedup();
    pgcns.len()
}

// PGCs a title's reach may span; past this it is unknown (bounds hostile chains).
const MAX_REACH_PGCS: usize = 256;
// Distinct `beyond` ranges a title's reach may hold; past this it is unknown.
const MAX_REACH_CELLS: usize = 4 * MAX_REACH_PGCS;

// A cell's sector count, `first..=last` saturating: the one rule for extents and reach.
pub(crate) fn cell_sectors(first: u32, last: u32) -> u32 {
    last.saturating_sub(first).saturating_add(1)
}

// `DvdTitle::reach`: the PGCs the parts name (none read: unknown) and their NextPGCN
// chains, each in cell order (PGC mode 0), uncut, no cell inverted, commands never leaving it,
// acyclic, and no part links between PGCs. `own` is the title's PGC (0-based).
fn title_reach(
    data: &[u8],
    pgcit_offset: usize,
    num_pgcs: usize,
    own: usize,
    parts: Option<&[(u16, u16)]>,
) -> Option<DvdReach> {
    let mut pgcs: Vec<usize> = (parts.filter(|parts| !parts.is_empty())?.iter())
        .map(|&(pgcn, _)| usize::from(pgcn).checked_sub(1))
        .collect::<Option<_>>()?;
    pgcs.sort_unstable();
    pgcs.dedup();
    let mut next = std::collections::HashMap::new();
    let (mut secs, mut sectors, mut by_part) = (0.0, 0u64, false);
    let mut beyond = Vec::new();
    let mut i = 0;
    while let Some(&pgc) = pgcs.get(i) {
        i += 1;
        if pgc >= num_pgcs || pgcs.len() > MAX_REACH_PGCS {
            return None;
        }
        let entry = pgcit_offset.checked_add(8 + pgc * 8)?;
        let offset = pgcit_offset.checked_add(be_u32(data, entry + 4).ok()? as usize)?;
        let title = parse_pgc(data, offset, 0).ok()?;
        by_part |= command_flow_in_order(data, offset)?;
        if title.truncated
            || title.has_inverted_cell()
            || byte_at(data, offset + PGC_PG_PLAYBACK_MODE).ok()? != 0
        {
            return None;
        }
        let to = usize::from(be_u16(data, offset + PGC_NEXT_PGCN).ok()?).checked_sub(1);
        if let Some(to) = to
            && !pgcs.contains(&to)
        {
            pgcs.push(to);
        }
        next.insert(pgc, to);
        secs += title.duration_secs;
        if pgc != own {
            beyond.extend(title.cells.iter().map(|c| (c.first_sector, c.last_sector)));
            beyond.sort_unstable();
            beyond.dedup();
            if beyond.len() > MAX_REACH_CELLS {
                return None;
            }
        }
        for cell in &title.cells {
            if !CellCategory::decode(cell.category).is_secondary_block_piece() {
                let n = cell_sectors(cell.first_sector, cell.last_sector);
                sectors = sectors.saturating_add(u64::from(n));
            }
        }
    }
    // A chain that loops plays without end.
    let mut done = std::collections::HashSet::new();
    for &start in &pgcs {
        let mut path = std::collections::HashSet::new();
        let mut at = Some(start);
        while let Some(pgc) = at.filter(|p| !done.contains(p)) {
            if !path.insert(pgc) {
                return None;
            }
            at = next.get(&pgc).copied().flatten();
        }
        done.extend(path);
    }
    (pgcs.len() == 1 || !by_part).then_some(DvdReach {
        secs,
        sectors,
        beyond,
    })
}

/// Parse VTS_PGCIT (Program Chain Information Table) to extract titles.
/// `ptt_offset` is the VTS_PTT_SRPT byte offset (0 = absent).
pub(crate) fn parse_pgcit(
    data: &[u8],
    pgcit_offset: usize,
    ptt_offset: usize,
    titles_info: &[(u16, u8)],
) -> Result<Vec<DvdTitle>> {
    if pgcit_offset
        .checked_add(8)
        .is_none_or(|end| end > data.len())
    {
        return Err(Error::IfoParse);
    }

    let num_pgcs = be_u16(data, pgcit_offset)?;

    // PGC info entries start at pgcit_offset + 8, each 8 bytes
    let entries_start = pgcit_offset + 8;

    let mut titles = Vec::new();
    // Every `continue` below drops a title the user will never see and must not
    // be silent: `parse_vmg_with` warns per skipped title SET, but this was the
    // remaining place a disc could quietly report fewer titles than it has.
    let mut skipped = 0usize;

    for &(chapter_count, vts_title_num) in titles_info {
        // TTN -> PGC goes through PTT_SRPT (mandatory in VTSI). When it does not name a PGC
        // in the table, the title is still listed 1:1 (TTN is 1-based), but unproven.
        let mapped =
            ptt_srpt_pgc_index(data, ptt_offset, vts_title_num).filter(|&i| i < num_pgcs as usize);
        let pgc_index = mapped.unwrap_or(vts_title_num.saturating_sub(1) as usize);
        if pgc_index >= num_pgcs as usize {
            skipped += 1;
            tracing::warn!(
                target: "freemkv::scan",
                pgc_index,
                num_pgcs,
                "title points past the end of the PGC table; its title is omitted"
            );
            continue;
        }

        // Warned once per disc by the DVD scan, which sees every title set.
        let pgcs = ptt_srpt_pgc_count(data, ptt_offset, vts_title_num);
        let parts = ptt_srpt_parts(data, ptt_offset, vts_title_num);
        let reach = mapped.and_then(|own| {
            title_reach(data, pgcit_offset, num_pgcs.into(), own, parts.as_deref())
        });
        let entry_offset = entries_start + pgc_index * 8;
        if entry_offset + 8 > data.len() {
            skipped += 1;
            tracing::warn!(
                target: "freemkv::scan",
                pgc_index,
                entry_offset,
                len = data.len(),
                "PGC entry table is truncated; this title is omitted"
            );
            continue;
        }

        // PGC byte offset relative to VTS_PGCIT start
        let pgc_byte_offset = be_u32(data, entry_offset + 4)? as usize;
        let pgc_abs = pgcit_offset
            .checked_add(pgc_byte_offset)
            .ok_or(Error::IfoParse)?;

        match parse_title_pgc(data, pgc_abs, chapter_count, pgcs == 1) {
            Ok(mut title) => {
                // Stamp the REAL title number so downstream nav joins survive a
                // dropped sibling PGC (position in `titles` is not vts_title_num).
                title.vts_title_num = vts_title_num;
                title.pgcs = pgcs;
                title.mapped = mapped.is_some();
                title.reach = reach;
                match parts {
                    Some(parts) if mapped.is_some() => {
                        apply_parts(data, pgc_abs, &mut title, &parts, pgc_index + 1);
                    }
                    // The parts name no PGC of the table: this one is a guess, names would be too.
                    Some(_) => title.ptt_programs = Some(Vec::new()),
                    None => {}
                }
                titles.push(title);
            }
            Err(e) => {
                // A single unparseable PGC (truncated/corrupt entry, authoring quirk)
                // must not lose the whole title list, but must not be silent either:
                // a disc quietly reporting fewer titles than it has is what this warns.
                skipped += 1;
                tracing::warn!(
                    target: "freemkv::scan",
                    pgc = pgc_index + 1,
                    of = num_pgcs,
                    error = %e,
                    "PGC could not be parsed; its title is omitted"
                );
                continue;
            }
        }
    }

    if skipped > 0 {
        tracing::warn!(
            target: "freemkv::scan",
            skipped,
            kept = titles.len(),
            declared = titles_info.len(),
            "some titles were omitted from this title set"
        );
    }

    Ok(titles)
}

// Cuts `title` to where its first part starts and marks its chapters where its parts start.
// `own` is the PGCN of the PGC it was read from. What the tables cannot place stays whole.
fn apply_parts(data: &[u8], pgc: usize, title: &mut DvdTitle, parts: &[(u16, u16)], own: usize) {
    title.ptt_programs = Some(Vec::new());
    let here: Vec<usize> = parts
        .iter()
        .filter(|p| usize::from(p.0) == own)
        .map(|p| usize::from(p.1))
        .collect();
    // Program numbers that are 0, repeat or fall place nothing: the title stays whole.
    let Some(&start) = here.first().filter(|&&p| p > 0) else {
        return;
    };
    if !here.windows(2).all(|w| w[0] < w[1]) {
        return;
    }
    // The program `chapter_times[0]` stands for.
    let mut first = 1;
    if start > 1
        && parts.len() == usize::from(title.chapters)
        && let Some(cell) = program_first_cell(data, pgc, start)
        && (1..title.cells.len()).contains(&cell)
        && let Some(&skipped) = title.chapter_times.get(start - 1)
    {
        // `cells` no longer holds them, so the reach must.
        let cut: Vec<(u32, u32)> = title
            .cells
            .drain(..cell)
            .map(|c| (c.first_sector, c.last_sector))
            .collect();
        if let Some(reach) = title.reach.as_mut() {
            reach.beyond.extend(cut);
            reach.beyond.sort_unstable();
            reach.beyond.dedup();
        }
        // A PGC time no longer than the cut part is wrong: the kept cells give it then.
        title.duration_secs = match skipped < title.duration_secs {
            true => title.duration_secs - skipped,
            false => cells_secs(&title.cells),
        };
        title.chapter_times.drain(..start - 1);
        for t in &mut title.chapter_times {
            *t = (*t - skipped).max(0.0);
        }
        first = start;
        tracing::info!(
            target: "freemkv::scan",
            pgcn = own,
            program = start,
            cells = cell,
            seconds = skipped,
            "title starts inside its PGC; the part before it is left out"
        );
    }
    let marks: Option<Vec<f64>> = here
        .iter()
        .map(|p| title.chapter_times.get(p.checked_sub(first)?).copied())
        .collect();
    // A part list short of the chapter count is damaged: the program marks stay.
    if let Some(marks) = marks
        && parts.len() == usize::from(title.chapters)
    {
        title.chapter_times = marks;
        if here.len() == parts.len() {
            title.ptt_programs = Some(here.iter().map(|&p| p as u16).collect());
        }
    }
}

// The cells' own time, an angle block counted once: its other angles' cells add nothing
// (unless every cell is one, which `leading_secondary_cells` also keeps whole).
fn cells_secs(cells: &[DvdCell]) -> f64 {
    let primary = |c: &&DvdCell| !CellCategory::decode(c.category).is_secondary_block_piece();
    match cells.iter().any(|c| primary(&c)) {
        true => cells.iter().filter(primary).map(|c| c.duration_secs).sum(),
        false => cells.iter().map(|c| c.duration_secs).sum(),
    }
}

// The 0-based cell program `pgn` (1-based) starts at, from the PGC's program map.
fn program_first_cell(data: &[u8], pgc: usize, pgn: usize) -> Option<usize> {
    let map = usize::from(be_u16(data, pgc.checked_add(PGC_PGM_MAP_PTR)?).ok()?);
    let at = pgc.checked_add(map)?.checked_add(pgn.checked_sub(1)?)?;
    usize::from(byte_at(data, at).ok()?).checked_sub(1)
}

/// Parse a single PGC (Program Chain) to extract duration and cells.
pub(crate) fn parse_pgc(data: &[u8], pgc_offset: usize, chapters: u16) -> Result<DvdTitle> {
    // A PGC needs 0xEA bytes: its last fixed field is the u16 cell playback offset at 0xE8.
    if pgc_offset
        .checked_add(0xEA)
        .is_none_or(|end| end > data.len())
    {
        return Err(Error::IfoParse);
    }

    // PGC layout: 0x00-0x01 misc flags, 0x02 nr_of_programs,
    // 0x03 nr_of_cells, 0x04-0x07 playback_time (4 BCD bytes).
    let num_cells = byte_at(data, pgc_offset + 0x03)? as usize;
    let time_bytes = sub_slice(data, pgc_offset + 0x04, 4)?;
    let duration_secs = bcd_to_secs(time_bytes);

    // Cell playback info table offset (relative to PGC start)
    let cell_playback_offset = be_u16(data, pgc_offset + PGC_CELL_PLAYBACK_PTR)? as usize;

    // Parse cells
    let mut cells = Vec::with_capacity(num_cells);
    if cell_playback_offset > 0 && num_cells > 0 {
        let cell_base = pgc_offset
            .checked_add(cell_playback_offset)
            .ok_or(Error::IfoParse)?;
        for i in 0..num_cells {
            let co = cell_base + i * CELL_PLAYBACK_LEN;
            if co + CELL_PLAYBACK_LEN > data.len() {
                break;
            }
            let category = byte_at(data, co)?;
            let duration_secs = bcd_to_secs(&data[co + 4..co + 8]);
            let first_sector = be_u32(data, co + 8)?;
            let last_sector = be_u32(data, co + 20)?;
            cells.push(DvdCell {
                first_sector,
                last_sector,
                category,
                duration_secs,
            });
        }
    }

    let truncated = cells.len() < num_cells;
    if truncated {
        tracing::warn!(
            target: "freemkv::scan",
            declared = num_cells,
            kept = cells.len(),
            "PGC cell table runs past the IFO; its title keeps only the leading cells"
        );
    }

    // Recalculate duration from cell times if PGC-level time is zero or holds an invalid digit,
    // which reads short. Like the PGC time and the chapter marks, it counts an angle block once.
    let duration_secs = if cells.is_empty() {
        duration_secs
    } else if duration_secs == 0.0 {
        cells_secs(&cells)
    } else if !bcd_time_valid(time_bytes) {
        tracing::warn!(
            target: "freemkv::scan",
            "a PGC's playback time holds an invalid digit; its cells' own times are used"
        );
        cells_secs(&cells).max(duration_secs)
    } else {
        duration_secs
    };

    // Extract chapter times from program map + cell durations
    // PGC program map offset at 0xE6, maps program_number → first cell_number
    let chapter_times = {
        let pgm_map_offset = be_u16(data, pgc_offset + PGC_PGM_MAP_PTR).unwrap_or(0) as usize;
        let nr_of_programs = byte_at(data, pgc_offset + 0x02).unwrap_or(0) as usize;
        let mut times = Vec::new();
        if pgm_map_offset > 0 && nr_of_programs > 0 && cell_playback_offset > 0 {
            let pgm_base = pgc_offset + pgm_map_offset;
            // Collect durations as exact FRAME counts, converting once per chapter so
            // marks stay on frame boundaries (summing f64 seconds would drift). Cells
            // with no rate flag fall back to plain seconds, tracked separately.
            let mut cell_frames: Vec<(u64, f64)> = Vec::with_capacity(num_cells);
            let mut rate: Option<DvdRate> = None;
            let cell_base = pgc_offset + cell_playback_offset;
            for i in 0..num_cells {
                let co = cell_base + i * CELL_PLAYBACK_LEN;
                // Same bound as the cell loop above: a cell that is not kept adds nothing.
                if co + CELL_PLAYBACK_LEN > data.len() {
                    cell_frames.push((0, 0.0));
                    continue;
                }
                // An angle block plays one angle: its other angles' cells take no time.
                if CellCategory::decode(data[co]).is_secondary_block_piece() {
                    cell_frames.push((0, 0.0));
                    continue;
                }
                let t = &data[co + 4..co + 8];
                match bcd_to_frames(t) {
                    Some((f, r)) => {
                        // First rate wins; a mixed-rate PGC is malformed, and
                        // reinterpreting earlier cells would be worse than
                        // staying on the rate the title started in.
                        rate.get_or_insert(r);
                        cell_frames.push((f, 0.0));
                    }
                    None => cell_frames.push((0, bcd_to_secs(t))),
                }
            }
            // Frames and seconds before each cell, summed once for every program to share.
            let mut before = Vec::with_capacity(cell_frames.len() + 1);
            before.push((0u64, 0.0f64));
            for &(f, s) in &cell_frames {
                let (frames, extra) = before[before.len() - 1];
                before.push((frames + f, extra + s));
            }
            // Program map: each byte is the first cell number (1-based) for that program
            for p in 0..nr_of_programs {
                if pgm_base + p >= data.len() {
                    break;
                }
                let first_cell = data[pgm_base + p] as usize;
                // Chapter time = sum of cell durations before this program's first cell.
                // Clamp to cell_frames.len(): a crafted/corrupt IFO can set first_cell
                // beyond the actual cell count, which would panic the slice index.
                let end = first_cell.saturating_sub(1).min(cell_frames.len());
                let (frames, extra) = before[end];
                let time = rate.map_or(0.0, |r| r.frames_to_secs(frames)) + extra;
                times.push(time);
            }
        }
        times
    };

    // mpucoder PGC: "000C PGC_AST_CTL 8*2", "001C PGC_SPST_CTL 32*4" (libdvdread pgc_t:
    // "uint16_t audio_control[8];", "uint32_t subp_control[32];"); inside the 0xEA bound.
    let mut ast_ctl = [0u16; 8];
    for (i, c) in ast_ctl.iter_mut().enumerate() {
        *c = be_u16(data, pgc_offset + 0x0C + i * 2)?;
    }
    let mut spst_ctl = [0u32; 32];
    for (i, c) in spst_ctl.iter_mut().enumerate() {
        *c = be_u32(data, pgc_offset + 0x1C + i * 4)?;
    }

    // Subtitle palette at PGC offset 0xA4: 16 colors × 4 bytes [padding, Y, Cr, Cb].
    // Chroma order is Cr (byte 2) BEFORE Cb (byte 3) per the DVD-Video PGC CLUT format;
    // `mux::codec::dvdsub::ycbcr_to_rgb` must read it the same way.
    let palette = if pgc_offset + 0xA4 + 64 <= data.len() {
        let mut colors = Vec::with_capacity(16);
        for i in 0..16 {
            let co = pgc_offset + 0xA4 + i * 4;
            colors.push([data[co], data[co + 1], data[co + 2], data[co + 3]]);
        }
        // Only include palette if it's not all zeros (some DVDs have empty palettes)
        if colors.iter().any(|c| c[1] != 0 || c[2] != 0 || c[3] != 0) {
            Some(colors)
        } else {
            None
        }
    } else {
        None
    };

    Ok(DvdTitle {
        chapters,
        duration_secs,
        cells,
        chapter_times,
        palette,
        ast_ctl,
        spst_ctl,
        // Set by the caller (parse_pgcit) which knows the TT_SRPT title number.
        vts_title_num: 0,
        pgcs: 0,
        ptt_programs: None,
        mapped: false,
        reach: None,
        sequential: unchained_in_order(data, pgc_offset)?
            && command_flow_in_order(data, pgc_offset) == Some(false),
        truncated,
    })
}

// As `parse_pgc`, but a pre-command LinkPTTN keeps `sequential` when `one_pgc_title`.
fn parse_title_pgc(
    data: &[u8],
    pgc_offset: usize,
    chapters: u16,
    one_pgc_title: bool,
) -> Result<DvdTitle> {
    let mut title = parse_pgc(data, pgc_offset, chapters)?;
    if one_pgc_title && !title.sequential {
        title.sequential = unchained_in_order(data, pgc_offset)?
            && command_flow_in_order(data, pgc_offset).is_some();
    }
    Ok(title)
}

// Where a PGC command can send playback.
#[derive(Clone, Copy, PartialEq)]
enum Flow {
    /// Stays on the command list or the current cell.
    Stays,
    /// Picks the entry point within this PGC (LinkPGN, LinkCN, LinkTopC, LinkTopPG).
    EntersPgc,
    /// LinkPTTN: within this PGC only when the title is this one PGC.
    EntersPart,
    /// Ends the title: Exit, or a jump or call to a menu.
    EndsTitle,
    /// Anything else, including commands this decoder cannot classify.
    Leaves,
}

// libdvdnav link codes (byte1 low nibble; LinkSub's target in byte7 bits 4-0).
fn link_flow(code: u8, sub: u8) -> Flow {
    match (code, sub & 0x1F) {
        (0, _) | (vm::LK_SUB, 0) => Flow::Stays,
        (vm::LK_SUB, 1 | 5) | (vm::LK_PGN | vm::LK_CN, _) => Flow::EntersPgc,
        (vm::LK_PTTN, _) => Flow::EntersPart,
        _ => Flow::Leaves,
    }
}

fn command_flow(raw: &[u8; 8]) -> Flow {
    #[cfg(test)]
    tests::COMMAND_INSPECTIONS.with(|count| count.set(count.get() + 1));
    let code = raw[1] & 0x0F;
    match (raw[0] >> 5, raw[0] >> 4 & 1) {
        (vm::TYPE_SPECIAL, _) => Flow::Stays,
        (vm::TYPE_LINK_JUMP, 1) => match code {
            vm::JP_EXIT | vm::JP_JUMP_SS | vm::JP_CALL_SS => Flow::EndsTitle,
            _ => Flow::Leaves,
        },
        // SetNVTMR (set op 2): when the timer runs out, playback goes to another PGC.
        (vm::TYPE_SET_SYSTEM, _) if raw[0] & 0x0F == 2 => Flow::Leaves,
        (vm::TYPE_LINK_JUMP | vm::TYPE_SET_SYSTEM | vm::TYPE_SET_GPRM, _) => {
            link_flow(code, raw[7])
        }
        _ => Flow::Leaves,
    }
}

/// `Some(links_by_part)` when the PGC's commands (table at PGC+0xE4: pre, post, cell
/// counts, last byte, 8-byte commands) play its cells once, in order: pre commands may
/// only pick the entry point, with some path through them starting at the first cell,
/// post commands may only end the title, and the cell commands its cells run may not
/// move playback. `None` otherwise or when unreadable.
fn command_flow_in_order(data: &[u8], pgc_offset: usize) -> Option<bool> {
    let rel = usize::from(be_u16(data, pgc_offset + PGC_CMD_TBL_PTR).ok()?);
    if rel == 0 {
        return Some(false);
    }
    let table = pgc_offset + rel;
    let count = |at| be_u16(data, table + at).ok().map(usize::from);
    let (pre, post, cell) = (count(0)?, count(2)?, count(4)?);
    let total = pre + post + cell;
    if total > 255 {
        return None;
    }
    let cmds = data.get(table + 8..table + 8 + total * 8)?;
    let cmds = cmds.as_chunks::<8>().0;
    let mut by_part = false;
    for raw in &cmds[..pre] {
        match command_flow(raw) {
            Flow::Stays | Flow::EntersPgc => {}
            Flow::EntersPart => by_part = true,
            Flow::EndsTitle | Flow::Leaves => return None,
        }
    }
    if !may_start_at_first_cell(&cmds[..pre]) {
        return None;
    }
    let post_ok = |raw| matches!(command_flow(raw), Flow::Stays | Flow::EndsTitle);
    if !cmds[pre..pre + post].iter().all(post_ok) {
        return None;
    }
    // Each cell names its command by number (cell playback byte 3, 0 = none).
    let num_cells = usize::from(byte_at(data, pgc_offset + 0x03).ok()?);
    let cell_base =
        pgc_offset + usize::from(be_u16(data, pgc_offset + PGC_CELL_PLAYBACK_PTR).ok()?);
    for i in 0..num_cells {
        let Some(&n) = data.get(cell_base + i * CELL_PLAYBACK_LEN + 3) else {
            break;
        };
        if n != 0
            && cmds[pre + post..].get(usize::from(n) - 1).map(command_flow) != Some(Flow::Stays)
        {
            return None;
        }
    }
    Some(by_part)
}

// Whether some path through the pre commands ends them without an entry link, or links to
// program or cell 1. A conditional (compare op, byte1 bits 6-4) link may not be taken; an
// unconditional one is. Special commands: Goto line (byte 7; 0 continues), Break, SetTmpPML.
fn may_start_at_first_cell(pre: &[[u8; 8]]) -> bool {
    let mut seen = vec![false; pre.len()];
    let mut todo = vec![0usize];
    while let Some(i) = todo.pop() {
        let Some(raw) = pre.get(i) else {
            return true;
        };
        if std::mem::replace(&mut seen[i], true) {
            continue;
        }
        let conditional = raw[1] & 0x70 != 0;
        let line = usize::from(raw[7]);
        match (raw[0] >> 5, raw[1] & 0x0F) {
            (vm::TYPE_SPECIAL, vm::SP_BREAK) => return true,
            (vm::TYPE_SPECIAL, vm::SP_GOTO | vm::SP_SET_TMP_PML) => {
                todo.push(line.checked_sub(1).unwrap_or(i + 1));
                if conditional || raw[1] & 0x0F == vm::SP_SET_TMP_PML {
                    todo.push(i + 1);
                }
            }
            (_, link) => match command_flow(raw) {
                Flow::EntersPgc | Flow::EntersPart => {
                    if matches!((link, raw[7]), (vm::LK_PGN, 1 | 0x81) | (vm::LK_CN, 1)) {
                        return true;
                    }
                    if conditional {
                        todo.push(i + 1);
                    }
                }
                _ => todo.push(i + 1),
            },
        }
    }
    false
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "ifo_tests.rs"]
mod tests;
