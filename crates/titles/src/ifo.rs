//! The IFO files of a DVD. `VIDEO_TS.IFO` (the VMG) lists the titles; each `VTS_xx_0.IFO` has the
//! streams of one title set and its program chains (PGC), the lists of cells that a title plays.

use crate::bytes::{be16, be16_at, be32, be32_at};
use crate::error::{Error, Result};
use crate::{Codec, Resolution};
use menus::dvd::command as vm;
use menus::dvd::{
    MAX_TT_SRPT_TITLES, PGC_CMD_TBL_PTR, TT_SRPT_ENTRY_LEN, TT_SRPT_HEADER_LEN, TT_SRPT_VTS_TTN,
    TT_SRPT_VTSN, VMG_MAGIC, VMG_MIN_LEN, VMG_TT_SRPT_PTR,
};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, btree_map::Entry};
use udf::{SECTOR_BYTES, SectorRead, UdfFs};

/// What the IFO files of a DVD say. A title is keyed by the number of its title set and its own
/// number in that set (TTN), both from 1.
#[derive(Debug)]
pub struct DvdInfo {
    /// The title sets that could be read.
    pub title_sets: Vec<DvdTitleSet>,
    /// The names of a title's chapters, from the VMG text data; `None` for a chapter without one.
    pub(crate) chapter_names: BTreeMap<(u8, u8), Vec<Option<String>>>,
    /// Bit n set: the disc does not play in region n + 1. 0 is region-free.
    pub(crate) region_mask: u8,
    /// Each title's playback type: see [`TT_MULTI_OR_RANDOM_PGC`] and [`TT_BUTTON_JUMPS`].
    pub(crate) title_playback: BTreeMap<(u8, u8), u8>,
    /// Every title TT_SRPT declares was read: none lost to a cut table, an unusable
    /// title set or an unparseable PGC.
    pub(crate) complete: bool,
    /// VIDEO_TS.BUP's bytes when its title table replaced the IFO's.
    pub(crate) bup_vmg: Option<Vec<u8>>,
}

/// Playback type bit 6: the title is not one sequential PGC.
pub(crate) const TT_MULTI_OR_RANDOM_PGC: u8 = 0x40;
/// Playback type bit 3: the title's highlight buttons jump, link or call.
pub(crate) const TT_BUTTON_JUMPS: u8 = 0x08;

/// One title set.
#[derive(Debug)]
pub struct DvdTitleSet {
    /// From 1: the xx of `VTS_xx_0.IFO`.
    pub vts_number: u8,
    /// The disc sector that the cells' sectors count from.
    pub(crate) vob_start_sector: u32,
    pub(crate) video: DvdVideoAttr,
    /// At most 8.
    pub(crate) audio_streams: Vec<DvdAudioAttr>,
    /// At most 32.
    pub(crate) subtitle_streams: Vec<DvdSubtitleAttr>,
    /// The titles that could be read.
    pub titles: Vec<DvdTitle>,
}

/// One title, as its PGC plays it.
#[derive(Debug)]
pub struct DvdTitle {
    /// How many chapters (parts of title) TT_SRPT gives it.
    pub(crate) chapters: u16,
    pub(crate) duration_secs: f64,
    pub(crate) cells: Vec<DvdCell>,
    /// Where its chapters start, in seconds.
    pub(crate) chapter_times: Vec<f64>,
    /// The subtitle palette: 16 entries of `[padding, Y, Cr, Cb]`.
    pub(crate) palette: Option<Vec<[u8; 4]>>,
    /// PGC_AST_CTL, per logical audio stream: see [`audio_stream_number`].
    pub(crate) ast_ctl: [u16; 8],
    /// PGC_SPST_CTL, per logical subpicture stream: see [`resolve_subpicture_ids`].
    pub(crate) spst_ctl: [u32; 32],
    /// Its number in the title set. Its place in `titles` is no substitute: a title whose PGC
    /// does not parse is missing there.
    pub(crate) vts_title_num: u8,
    /// Distinct PGCs this title's part-of-title entries point at; 0 when its part list
    /// cannot be read. Only the first is read, so a title with more is missing the rest.
    pub(crate) pgcs: usize,
    /// How many parts `chapter_times` marks, one each. `None` without a part list; 0 when its parts
    /// are not the marks: one lies in another PGC, they name no programs in order, their count is
    /// not `chapters`, or the PGC is only a guess.
    pub(crate) ptt_programs: Option<usize>,
    /// The PGC plays its cells in order and stops: sequential playback mode, no next PGC, and
    /// commands that only pick its entry point or end the title.
    pub(crate) sequential: bool,
    /// The cell table runs past the IFO: `cells` holds only the leading cells.
    pub(crate) truncated: bool,
    /// The title's PGC is the one VTS_PTT_SRPT names, not a 1:1 guess.
    pub(crate) mapped: bool,
    /// The most the title can play: every PGC its parts name and their next-PGC chains,
    /// once each. `None` when that bounds nothing (loops, branches, random play, a cut table,
    /// a guessed PGC, an unreadable part list, over 1024 cells outside its own PGC).
    pub(crate) reach: Option<DvdReach>,
}

/// Everything a title can play, as [`DvdTitle::reach`] bounds it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DvdReach {
    pub secs: f64,
    /// Sectors read, an angle block counted once.
    pub sectors: u64,
    /// VOB-relative `(first, last)` sectors of every cell in a PGC other than the title's
    /// own, whose cells alone `cells` holds, and of its own cells before the title's start:
    /// sorted, each range once.
    pub beyond: Vec<(u32, u32)>,
}

/// A run of sectors, counted from the start of the title set's video.
#[derive(Debug, Clone)]
pub(crate) struct DvdCell {
    pub first_sector: u32,
    pub last_sector: u32,
    /// Where its last VOBU starts, as the IFO says.
    pub last_vobu: u32,
    /// See [`CellCategory`].
    pub category: u8,
    pub duration_secs: f64,
}

impl DvdCell {
    // A piece of an angle block that is not its first angle.
    pub(crate) fn other_angle(&self) -> bool {
        CellCategory::decode(self.category).is_secondary_block_piece()
    }
}

/// The first byte of a cell's entry, decoded.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CellCategory {
    /// Bits 7-6: 0 not in a block, 1 first cell of one, 2 in one, 3 its last cell.
    pub block_mode: u8,
    /// Bits 5-4: 1 is an angle block.
    pub block_type: u8,
    /// Bit 3: played seamlessly after the cell before (which does not say that the STC goes on).
    pub seamless_play: bool,
    /// Bit 2: its sectors are interleaved with another cell's.
    pub interleaved: bool,
    /// Bit 1: the STC starts anew at this cell.
    pub stc_discontinuity: bool,
    /// Bit 0: the angle can change seamlessly.
    pub seamless_angle: bool,
}

impl CellCategory {
    pub fn decode(raw: u8) -> Self {
        CellCategory {
            block_mode: raw >> 6,
            block_type: (raw >> 4) & 0x03,
            seamless_play: raw & 0x08 != 0,
            interleaved: raw & 0x04 != 0,
            stc_discontinuity: raw & 0x02 != 0,
            seamless_angle: raw & 0x01 != 0,
        }
    }

    /// In no block, like every cell of a title with one angle.
    pub fn is_plain_feature(&self) -> bool {
        self.block_mode == 0 && self.block_type == 0
    }

    /// A piece of an angle block after its first cell, which is the angle that is kept.
    pub fn is_secondary_block_piece(&self) -> bool {
        self.block_type == 1 && matches!(self.block_mode, 2 | 3)
    }
}

/// Whether the cells of other angles are left out. Not when every cell is marked as one, which is
/// damage.
pub(crate) fn skips_other_angles(cells: &[DvdCell]) -> bool {
    !cells.iter().all(DvdCell::other_angle)
}

/// The cells that are read: of an angle block only its first angle.
pub(crate) fn played_cells(cells: &[DvdCell]) -> impl Iterator<Item = &DvdCell> {
    let skip = skips_other_angles(cells);
    cells.iter().filter(move |c| !(skip && c.other_angle()))
}

/// How many sectors a cell from `first` to `last` has, saturating.
pub(crate) fn cell_sectors(first: u32, last: u32) -> u32 {
    last.saturating_sub(first).saturating_add(1)
}

impl DvdTitle {
    // Every cell is there, and none ends before it starts: such an entry is damaged.
    fn whole(&self) -> bool {
        !self.truncated && !self.cells.is_empty() && !self.has_inverted_cell()
    }

    pub(crate) fn has_inverted_cell(&self) -> bool {
        self.cells.iter().any(|c| c.last_sector < c.first_sector)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TvSystem {
    Ntsc,
    Pal,
}

/// The shape a picture is shown in. Its 720x480 or 720x576 pixels are the same for both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DvdAspect {
    R4x3,
    R16x9,
}

#[derive(Debug, Clone)]
pub(crate) struct DvdVideoAttr {
    pub codec: Codec,
    pub resolution: Resolution,
    pub aspect: DvdAspect,
    pub standard: TvSystem,
}

/// What a title set says of an audio stream.
#[derive(Debug, Clone)]
pub struct DvdAudioAttr {
    /// How it is coded.
    pub codec: Codec,
    /// How many channels.
    pub channels: u8,
    /// In hertz.
    pub sample_rate: u32,
    /// ISO 639-2, `und` when the disc gives none.
    pub language: String,
    /// MPEG-2 audio with an extension bit stream, a second stream of its own.
    pub mpeg_ext: bool,
    /// 0 unspecified, 1 normal, 2 for the visually impaired, 3 and 4 director's comments.
    pub code_extension: u8,
}

/// What a title set says of a subpicture stream.
#[derive(Debug, Clone)]
pub(crate) struct DvdSubtitleAttr {
    /// ISO 639-2, `und` when the disc gives none.
    pub language: String,
    /// 1 normal, 2 large, 3 children, 5-7 captions, 9 forced, 13-15 director's comments.
    pub code_extension: u8,
}

/// The physical stream number (0..=7) of one PGC_AST_CTL entry, or `None` when the title does
/// not play the stream.
pub(crate) fn audio_stream_number(ctl: u16) -> Option<u8> {
    (ctl & 0x8000 != 0).then_some((ctl >> 8) as u8 & 0x07)
}

/// Whether a PGC_SPST_CTL entry says that the title plays the stream.
pub(crate) fn subpicture_present(ctl: u32) -> bool {
    ctl & 0x8000_0000 != 0
}

/// The VobSub sub-stream ids (`0x20..=0x3F`) of a title's subpicture streams, from its
/// PGC_SPST_CTL entries; `None` for a stream it does not play. An entry has an id for 4:3, wide,
/// letterbox and pan-scan display each. A 16:9 title takes the wide one, as the other two are made
/// for a 4:3 screen, unless different entries all say wide 0: then another field tells them apart.
pub(crate) fn resolve_subpicture_ids(ctls: &[u32], aspect: DvdAspect) -> Vec<Option<u8>> {
    const R4X3: u32 = 24;
    const WIDE: u32 = 16;
    const LETTERBOX: u32 = 8;
    const PAN_SCAN: u32 = 0;
    let field = |ctl: u32, shift: u32| (ctl >> shift) as u8 & 0x1F;
    let all_from = |shift: u32| -> Vec<Option<u8>> {
        let id = |&ctl: &u32| subpicture_present(ctl).then(|| 0x20 | field(ctl, shift));
        ctls.iter().map(id).collect()
    };
    if aspect == DvdAspect::R4x3 {
        return all_from(R4X3);
    }

    // The set of numbers that the entries in use have in a field, as bits.
    let numbers = |shift: u32| {
        let used = ctls.iter().filter(|&&ctl| subpicture_present(ctl));
        used.fold(0u32, |seen, &ctl| seen | (1u32 << field(ctl, shift)))
    };
    let wide = numbers(WIDE);
    if wide & !1 == 0 {
        // The field with the most different ids; of equal ones the last here.
        let fields = [R4X3, PAN_SCAN, LETTERBOX, WIDE];
        let best = fields.into_iter().max_by_key(|&f| numbers(f).count_ones());
        return all_from(best.unwrap_or(WIDE));
    }

    // Some entry has a wide id of its own. A second, different entry at wide 0 takes the first
    // other id that no wide field names and no entry has; equal entries get one id.
    let mut taken = wide;
    let mut chosen: Vec<(u32, u8)> = Vec::new();
    let pick = |&ctl: &u32| {
        if !subpicture_present(ctl) {
            return None;
        }
        if let Some(&(_, n)) = chosen.iter().find(|c| c.0 == ctl) {
            return Some(0x20 | n);
        }
        let mut n = field(ctl, WIDE);
        if n == 0 && chosen.iter().any(|c| c.1 == 0) {
            let others = [LETTERBOX, PAN_SCAN, R4X3].map(|f| field(ctl, f));
            let free = others
                .into_iter()
                .find(|&o| o != 0 && taken & (1u32 << o) == 0);
            n = free.unwrap_or(0);
        }
        taken |= 1u32 << n;
        chosen.push((ctl, n));
        Some(0x20 | n)
    };
    ctls.iter().map(pick).collect()
}

// Where the table is that the u32 at `ptr` names by its sector, counted from the start of the IFO.
fn table_offset(ifo: &[u8], ptr: usize) -> Result<usize> {
    let sector = be32_at(ifo, ptr).ok_or(Error::Ifo)? as usize;
    sector.checked_mul(SECTOR_BYTES).ok_or(Error::Ifo)
}

// ── Playing times ───────────────────────────────────────────────────────────

// A playing time is BCD hours, minutes and seconds, then a byte with the frame rate (bits 7-6) and
// BCD frames. It is a timecode of 25 or 30 frames a second, and 30 NTSC frames last 1.001 seconds:
// read as plain seconds it would drift.

fn bcd(b: u8) -> Option<u64> {
    let (high, low) = (b >> 4, b & 0x0F);
    (high <= 9 && low <= 9).then_some(u64::from(high * 10 + low))
}

// A byte with an invalid digit counts as 0 and the others still count: some discs have such times.
fn timecode_secs(time: u32) -> u64 {
    let [h, m, s, _] = time.to_be_bytes().map(|b| bcd(b).unwrap_or(0));
    h * 3600 + m * 60 + s
}

// The frames of a playing time and their rate; `None` when it has no valid rate.
fn timecode_frames(time: u32) -> Option<(u64, TvSystem)> {
    let last = time as u8;
    let (per_sec, rate) = match last >> 6 {
        1 => (25, TvSystem::Pal),
        3 => (30, TvSystem::Ntsc),
        _ => return None,
    };
    let frames = bcd(last & 0x3F).unwrap_or(0);
    Some((timecode_secs(time) * per_sec + frames, rate))
}

fn frames_to_secs(frames: u64, rate: TvSystem) -> f64 {
    match rate {
        TvSystem::Pal => frames as f64 / 25.0,
        TvSystem::Ntsc => frames as f64 * 1001.0 / 30000.0,
    }
}

// Without a valid rate the hours, minutes and seconds are taken as they are.
fn playing_secs(time: u32) -> f64 {
    timecode_frames(time).map_or(timecode_secs(time) as f64, |(f, rate)| {
        frames_to_secs(f, rate)
    })
}

// ── VIDEO_TS.IFO ────────────────────────────────────────────────────────────

/// Reads and parses VIDEO_TS.IFO and the title sets it lists.
#[cfg(any(test, feature = "test-util"))]
pub fn parse_vmg(reader: &mut dyn SectorRead, udf: &UdfFs) -> Result<DvdInfo> {
    let vmg = udf.read_file(reader, "/VIDEO_TS/VIDEO_TS.IFO")?;
    parse_vmg_with(reader, udf, &vmg)
}

// Parses the VMG in `vmg` and reads the title sets it lists.
pub(crate) fn parse_vmg_with(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    vmg: &[u8],
) -> Result<DvdInfo> {
    if vmg.len() < VMG_MIN_LEN || !vmg.starts_with(VMG_MAGIC) {
        return Err(Error::Ifo);
    }
    let tt_srpt_offset = table_offset(vmg, VMG_TT_SRPT_PTR)?;
    let mut table = parse_tt_srpt(vmg, tt_srpt_offset)?;
    // A table with no title left is the caller's: it takes the whole BUP, navigation too.
    let mut bup = None;
    if !table.complete && !table.playback.is_empty() {
        match fuller_bup_table(reader, udf, &table)? {
            Some((whole, data, at)) => {
                tracing::warn!(target: "titles", "VIDEO_TS.IFO's title table is damaged; using its BUP's");
                table = whole;
                bup = Some((data, at));
            }
            None => {
                tracing::warn!(target: "titles", "the title table in use is damaged and VIDEO_TS.BUP gives no better one")
            }
        }
    }

    let mut complete = table.complete;
    let mut title_sets = Vec::new();
    for (&vts_number, titles_info) in &table.titles {
        match parse_vts(reader, udf, vts_number, titles_info) {
            Ok(ts) => {
                if ts.titles.iter().any(DvdTitle::has_inverted_cell) {
                    tracing::warn!(target: "titles", vts = vts_number, "a cell ends before it starts in the copy of the title set in use; its content is missing from the title");
                }
                complete &= ts.titles.len() >= titles_info.len();
                title_sets.push(ts)
            }
            // A Stop or a dead bus is no placeholder title set: omitting it here would
            // silently truncate the scan.
            Err(e) if e.ends(reader) => return Err(e),
            // Some discs list title sets that are not there.
            Err(e) => {
                complete = false;
                tracing::warn!(
                    target: "titles",
                    vts = vts_number,
                    titles = titles_info.len(),
                    error = %e,
                    "title set could not be parsed; its titles are omitted"
                );
            }
        }
    }

    let skipped = table.titles.len() - title_sets.len();
    if skipped > 0 {
        tracing::warn!(
            target: "titles",
            skipped,
            kept = title_sets.len(),
            declared = table.titles.len(),
            "some title sets were omitted from the scan"
        );
    }
    // Names are mapped through the title table in use; the IFO's text data is the second choice.
    let mut chapter_names = bup
        .as_ref()
        .map(|(data, at)| parse_txtdt_chapter_names(data, *at))
        .unwrap_or_default();
    if chapter_names.is_empty() {
        chapter_names = parse_txtdt_chapter_names(vmg, tt_srpt_offset);
    }
    Ok(DvdInfo {
        title_sets,
        chapter_names,
        // VMG_CATEGORY is the u32 at 0x22; its second byte is the mask.
        region_mask: vmg[0x23],
        title_playback: table.playback,
        complete,
        bup_vmg: bup.map(|(data, _)| data),
    })
}

/// The VMG's title table.
pub(crate) struct TtSrpt {
    /// Per title set, each title's (chapter_count, vts_title_number).
    pub titles: BTreeMap<u8, Vec<(u16, u8)>>,
    /// See [`DvdInfo::title_playback`]. The flags of duplicate entries are OR-ed, so that no
    /// warning is lost.
    pub playback: BTreeMap<(u8, u8), u8>,
    /// Every declared entry was read and kept: none past the cap or the table, none
    /// naming title set or title 0. A duplicate entry loses nothing.
    pub complete: bool,
}

// The titles of `table` whose title set has an IFO or a BUP on the disc.
fn present_titles(udf: &UdfFs, table: &TtSrpt) -> usize {
    let files = udf::FileIndex::of(udf.find_dir("/VIDEO_TS"));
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
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    ifo: &TtSrpt,
) -> Result<Option<(TtSrpt, Vec<u8>, usize)>> {
    let data = match udf
        .read_file(reader, "/VIDEO_TS/VIDEO_TS.BUP")
        .map_err(Error::from)
    {
        Ok(data) => data,
        Err(e) if e.ends(reader) => return Err(e),
        Err(e) => {
            tracing::warn!(target: "titles", error = %e, "VIDEO_TS.BUP cannot be read");
            return Ok(None);
        }
    };
    if !data.starts_with(VMG_MAGIC) {
        return Ok(None);
    }
    let table = table_offset(&data, VMG_TT_SRPT_PTR)
        .and_then(|at| Ok((parse_tt_srpt(&data, at)?, at)))
        .ok()
        .filter(|(t, _)| {
            let (ours, theirs) = (present_titles(udf, ifo), present_titles(udf, t));
            theirs > ours || (theirs == ours && t.complete && !t.playback.is_empty())
        });
    Ok(table.map(|(t, at)| (t, data, at)))
}

// How many titles the TT_SRPT at `at` declares, and the entries of them that the file holds, at
// most as many as a DVD can have.
fn tt_srpt_entries(vmg: &[u8], at: usize) -> Option<(usize, &[[u8; TT_SRPT_ENTRY_LEN]])> {
    let (header, rest) = vmg.get(at..)?.split_at_checked(TT_SRPT_HEADER_LEN)?;
    let declared = usize::from(be16(header, 0));
    let entries = rest.as_chunks::<TT_SRPT_ENTRY_LEN>().0;
    let held = entries.len().min(declared).min(MAX_TT_SRPT_TITLES);
    Some((declared, &entries[..held]))
}

pub(crate) fn parse_tt_srpt(vmg: &[u8], at: usize) -> Result<TtSrpt> {
    let (declared, entries) = tt_srpt_entries(vmg, at).ok_or(Error::Ifo)?;
    if declared > MAX_TT_SRPT_TITLES {
        tracing::warn!(
            target: "titles",
            declared,
            cap = MAX_TT_SRPT_TITLES,
            "TT_SRPT title count exceeds the DVD-Video maximum, clamping"
        );
    }
    let counted = declared.min(MAX_TT_SRPT_TITLES);
    let mut dropped = counted - entries.len();
    let mut titles: BTreeMap<u8, Vec<(u16, u8)>> = BTreeMap::new();
    let mut playback = BTreeMap::new();
    for entry in entries {
        let (vts, title) = (entry[TT_SRPT_VTSN], entry[TT_SRPT_VTS_TTN]);
        if vts == 0 || title == 0 {
            dropped += 1;
            continue;
        }
        match playback.entry((vts, title)) {
            Entry::Occupied(mut first) => *first.get_mut() |= entry[0],
            Entry::Vacant(new) => {
                new.insert(entry[0]);
                titles.entry(vts).or_default().push((be16(entry, 2), title));
            }
        }
    }
    if dropped > 0 {
        tracing::warn!(
            target: "titles",
            dropped,
            declared = counted,
            "TT_SRPT entries that name no title, or lie past the IFO, are dropped"
        );
    }
    Ok(TtSrpt {
        titles,
        playback,
        complete: declared <= MAX_TT_SRPT_TITLES && dropped == 0,
    })
}

// ── Text data (chapter names) ───────────────────────────────────────────────

// The text data manager (TXTDT_MG) has no public spec; this is the layout that discs have. Where
// the VMG has its sector, counted from the start of the file (0: none).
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

// The chapter names of each title in the TT_SRPT at `tt_srpt`. A title with another number of
// names than chapters gets none, rather than names on the wrong chapters. An entry may lack the
// start sector at its end.
fn parse_txtdt_chapter_names(
    vmg: &[u8],
    tt_srpt: usize,
) -> BTreeMap<(u8, u8), Vec<Option<String>>> {
    let mut out = BTreeMap::new();
    let (Some(named), Some(declared)) = (txtdt_titles(vmg), be16_at(vmg, tt_srpt)) else {
        return out;
    };
    let entries = vmg[tt_srpt..].get(TT_SRPT_HEADER_LEN..).unwrap_or_default();
    let entries = entries
        .chunks(TT_SRPT_ENTRY_LEN)
        .filter(|e| e.len() > TT_SRPT_VTS_TTN);
    let entries = entries.take(usize::from(declared).min(MAX_TT_SRPT_TITLES));
    for (i, (entry, names)) in entries.zip(named).enumerate() {
        let chapters = be16(entry, 2);
        if names.len() != usize::from(chapters) {
            tracing::debug!(
                target: "titles",
                title = i + 1,
                chapters,
                names = names.len(),
                "dvd text data chapter names do not match the title; ignored"
            );
        } else if names.iter().any(Option::is_some) {
            let title = (entry[TT_SRPT_VTSN], entry[TT_SRPT_VTS_TTN]);
            out.entry(title).or_insert(names);
        }
    }
    out
}

// The first language unit's chapter names, grouped by title in text-data order. Every
// read is bounded by the TXTDT_MG's own last byte and the IFO length.
fn txtdt_titles(vmg: &[u8]) -> Option<Vec<Vec<Option<String>>>> {
    let sector = be32_at(vmg, TXTDT_MG_PTR).filter(|&s| s != 0)?;
    let mg = (sector as usize).checked_mul(SECTOR_BYTES)?;
    let last = be32_at(vmg, mg.checked_add(0x10)?)? as usize;
    let end = mg.checked_add(last)?.saturating_add(1).min(vmg.len());
    let data = vmg.get(mg..end)?;
    if be16_at(data, 0x0E)? == 0 {
        return None;
    }
    let charset = *data.get(TXTDT_MG_HDR + 3)?;
    let unit = be32_at(data, TXTDT_MG_HDR + 4)? as usize;
    let base = unit.checked_add(TXTDT_LU_ITEMS)?;
    let count = usize::from(be16_at(data, base)?) / 2;
    let items = data.get(base + 4..).unwrap_or_default().as_chunks::<8>().0;

    let mut titles: Vec<Vec<Option<String>>> = Vec::new();
    for item in items.iter().take(count) {
        match item[0] {
            TXTDT_ITEM_TITLE => titles.push(Vec::new()),
            TXTDT_ITEM_CHAPTER => {
                if let Some(t) = titles.last_mut() {
                    t.push(txtdt_name(data, base + usize::from(be16(item, 6)), charset));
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
    let raw = raw.split(|&b| b == b'\t' || b == 0).next()?;
    let latin1 = matches!(charset, TXTDT_CHARSET_ISO646 | TXTDT_CHARSET_ISO8859_1);
    if raw.len() > TXTDT_MAX_NAME || !(latin1 || raw.is_ascii()) {
        return None;
    }
    let name: String = raw.iter().map(|&b| char::from(b)).collect();
    if name.chars().any(char::is_control) {
        return None;
    }
    let name = name.trim();
    (!name.is_empty()).then(|| name.to_string())
}

// ── VTS_xx_0.IFO ────────────────────────────────────────────────────────────

/// Parse VTS_XX_0.IFO for one title set, falling back to its VTS_XX_0.BUP copy when the IFO
/// fails, keeps fewer titles than `titles_info` declares, has a title with no cells or with cut or
/// damaged ones, or has titles its part table does not place or whose part list does not read.
/// `Err` for a Stop or a dead bus under either: what the copy holds is then unknown.
///
/// `titles_info` is a list of (chapter_count, vts_title_number) from TT_SRPT.
fn parse_vts(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    vts_number: u8,
    titles_info: &[(u16, u8)],
) -> Result<DvdTitleSet> {
    // Titles kept, then those whose PGC the part table proved, then those with all their cells (a
    // title without any may have a damaged PGC), then those whose part list reads.
    let rank = |ts: &DvdTitleSet| {
        let count = |has: fn(&DvdTitle) -> bool| ts.titles.iter().filter(|t| has(t)).count();
        let (mapped, whole) = (count(|t| t.mapped), count(DvdTitle::whole));
        (ts.titles.len(), mapped, whole, count(|t| t.pgcs > 0))
    };
    let all = titles_info.len();
    let ifo = match parse_vts_file(reader, udf, "IFO", vts_number, titles_info) {
        Ok(ts) if rank(&ts) >= (all, all, all, all) => return Ok(ts),
        Err(e) if e.ends(reader) => return Err(e),
        ifo => ifo,
    };
    let used = match parse_vts_file(reader, udf, "BUP", vts_number, titles_info) {
        Err(e) if e.ends(reader) => return Err(e),
        Ok(bup) if ifo.as_ref().ok().is_none_or(|i| rank(&bup) > rank(i)) => {
            tracing::warn!(
                target: "titles",
                vts = vts_number,
                error = ifo.as_ref().err().map(tracing::field::display),
                "VTS IFO bad; using BUP"
            );
            bup
        }
        bup => {
            // The same fault in both is said once, by the caller.
            if let Err(e) = &bup
                && ifo.as_ref().err().is_none_or(|i| !i.is_like(e))
            {
                tracing::warn!(
                    target: "titles",
                    vts = vts_number,
                    error = %e,
                    "VTS IFO incomplete or damaged, and its BUP cannot be used"
                );
            }
            ifo?
        }
    };
    if used.titles.iter().any(|t| !t.mapped) {
        tracing::warn!(target: "titles", vts = vts_number, "the part table in use does not place every title; the rest are matched to PGCs by position");
    } else if used.titles.iter().any(|t| t.pgcs == 0) {
        tracing::warn!(target: "titles", vts = vts_number, "a title's part list in use is unreadable; it may start early or miss later parts");
    }
    if used.titles.iter().any(|t| t.cells.is_empty()) {
        tracing::debug!(target: "titles", vts = vts_number, "a title has no cells in the copy of the VTS IFO in use");
    }
    Ok(used)
}

// The most read of an IFO: its tables are at the start, and a real one is well below 1 MiB.
const MAX_VTS_IFO_BYTES: usize = 4 << 20;

// Parses one copy of a title set's IFO: `copy` is its extension, IFO or BUP.
fn parse_vts_file(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    copy: &str,
    vts_number: u8,
    titles_info: &[(u16, u8)],
) -> Result<DvdTitleSet> {
    let path = |file: &str| format!("/VIDEO_TS/VTS_{vts_number:02}_{file}");
    // Asked before the data is read: the File Entries stand before the files.
    let ifo_lba = match udf
        .file_start_lba(reader, &path("0.IFO"))
        .map_err(Error::from)
    {
        Err(e) if copy == "IFO" || e.ends(reader) => return Err(e),
        found => found,
    };
    let vts = udf.read_file_prefix(reader, &path(&format!("0.{copy}")), MAX_VTS_IFO_BYTES)?;
    if vts.len() < 0x204 || !vts.starts_with(b"DVDVIDEO-VTS") {
        return Err(Error::Ifo);
    }

    // Cells count from the title VOBs, which the u32 at 0xC4 places from the IFO (0xC0 is the
    // menu's). That is the IFO itself, also when its copy is read.
    let vob_start_sector = match ifo_lba {
        Ok(ifo_lba) => ifo_lba.saturating_add(be32(&vts, 0xC4)),
        // The IFO's place on the disc is lost with it: the title VOBS starts at its first VOB.
        Err(e) => {
            tracing::warn!(target: "titles", vts = vts_number, error = %e, "VTS IFO not located; using its first VOB's place");
            udf.file_start_lba(reader, &path("1.VOB"))?
        }
    };

    let audio = attribute_blocks::<8>(&vts, 0x202, 8);
    let subtitles = attribute_blocks::<6>(&vts, 0x254, 32);
    let pgcit = table_offset(&vts, 0xCC)?;
    let ptt_srpt = table_offset(&vts, 0xC8)?;
    Ok(DvdTitleSet {
        vts_number,
        vob_start_sector,
        video: video_attr(vts[0x200], vts[0x201]),
        audio_streams: (audio.iter())
            .map(|a| parse_audio_attr(a, 0))
            .collect::<Result<_>>()?,
        subtitle_streams: (subtitles.iter())
            .map(|s| DvdSubtitleAttr {
                language: language(&s[2..4]),
                code_extension: s[5],
            })
            .collect(),
        titles: parse_pgcit(&vts, pgcit, ptt_srpt, titles_info)?,
    })
}

// A u16 count at `at`, then that many blocks of `N` bytes: those the file holds, at most `cap`.
fn attribute_blocks<const N: usize>(vts: &[u8], at: usize, cap: usize) -> &[[u8; N]] {
    let count = be16_at(vts, at).map_or(0, usize::from);
    let blocks = vts.get(at + 2..).unwrap_or_default().as_chunks::<N>().0;
    &blocks[..blocks.len().min(count).min(cap)]
}

// VTS_V_ATR. Its first byte has the MPEG version (bits 7-6), the TV system (5-4), the display
// aspect (3-2) and how a 4:3 screen may show it (1-0); bits 3-2 of the second the picture size.
fn video_attr(b0: u8, b1: u8) -> DvdVideoAttr {
    let (standard, resolution) = match (b0 >> 4) & 0x03 {
        1 => (TvSystem::Pal, Resolution::R576i),
        _ => (TvSystem::Ntsc, Resolution::R480i),
    };
    let aspect = match (b0 >> 2) & 0x03 {
        3 => DvdAspect::R16x9,
        _ => DvdAspect::R4x3,
    };
    // Version 0 is MPEG-1, but two zero bytes say nothing, and DVD video is then MPEG-2.
    let codec = match b0 >> 6 == 0 && (b0, b1) != (0, 0) {
        true => Codec::Mpeg1,
        false => Codec::Mpeg2,
    };
    // Sizes 1-3 are narrower or half height, and `Resolution` has no name for them.
    let picture_size = (b1 >> 2) & 0x03;
    if picture_size != 0 {
        tracing::warn!(target: "titles", picture_size, "DVD video is not full size; it is listed as full size");
    }
    DvdVideoAttr {
        codec,
        resolution,
        aspect,
        standard,
    }
}

/// Parses the 8 bytes at `offset` that describe an audio stream. `Err` when `data` ends in them.
#[doc(hidden)]
pub fn parse_audio_attr(data: &[u8], offset: usize) -> Result<DvdAudioAttr> {
    let block = data.get(offset..).and_then(|d| d.first_chunk::<8>());
    let b = block.ok_or(Error::Ifo)?;
    let coding_mode = b[0] >> 5;
    Ok(DvdAudioAttr {
        codec: match coding_mode {
            0 => Codec::Ac3,
            2 | 3 => Codec::Mp2,
            4 => Codec::Lpcm,
            6 => Codec::Dts,
            _ => Codec::Unknown(coding_mode),
        },
        channels: (b[1] & 0x07) + 1,
        sample_rate: match (b[1] >> 4) & 0x03 {
            1 => 96000,
            _ => 48000,
        },
        language: language(&b[2..4]),
        mpeg_ext: coding_mode == 3,
        code_extension: b[5],
    })
}

// A stream's language, which the disc gives as ISO 639-1 or leaves at zero, as ISO 639-2.
fn language(code: &[u8]) -> String {
    std::str::from_utf8(code)
        .ok()
        .and_then(crate::language::iso639_1_to_iso639_2)
        .unwrap_or("und")
        .to_string()
}

// ── Program chains ──────────────────────────────────────────────────────────

// Where a PGC has the number of the next one, its playback mode (0: in order), and the u16
// offsets, from its own start, of its program map and its cells.
const PGC_NEXT_PGCN: usize = 0x9C;
const PGC_PG_PLAYBACK_MODE: usize = 0xA2;
const PGC_PGM_MAP_PTR: usize = 0xE6;
const PGC_CELL_PLAYBACK_PTR: usize = 0xE8;
// To the end of its last fixed field.
const PGC_MIN_LEN: usize = 0xEA;

// One entry of the cell playback table.
const CELL_PLAYBACK_LEN: usize = 24;

// PTTN is a 10-bit number in every command that takes one.
const MAX_PTTS: usize = 1023;

// Where title `ttn`'s part entries are and how many: from its offset to the next higher offset of
// any title (a later title at the same one leaves it none), else to the table's last byte.
// `None` when it holds none.
fn ptt_srpt_span(data: &[u8], ptt_offset: usize, ttn: u8) -> Option<(usize, usize)> {
    if ptt_offset == 0 || ttn == 0 {
        return None;
    }
    let table = data.get(ptt_offset..)?;
    let count = usize::from(be16_at(table, 0)?);
    let table_end = (be32_at(table, 4)? as usize).checked_add(1)?;
    if usize::from(ttn) > count {
        return None;
    }
    let at = |t: usize| be32_at(table, 8 + (t - 1) * 4).map(|r| r as usize);
    let start = at(usize::from(ttn))?;
    let end = (1..=count)
        .map_while(|t| at(t).map(|o| (t, o)))
        .filter(|&(t, o)| o > start || (o == start && t > usize::from(ttn)))
        .fold(table_end, |end, (_, o)| end.min(o));
    let parts = end.saturating_sub(start) / 4;
    (parts > 0).then_some((ptt_offset.checked_add(start)?, parts))
}

// 0-based PGC index of title `ttn`'s first part-of-title, from VTS_PTT_SRPT at `ptt_offset`
// (count, reserved, last byte, u32 offsets to (pgcn, pgn) entries); None if absent/unusable.
fn ptt_srpt_pgc_index(data: &[u8], ptt_offset: usize, ttn: u8) -> Option<usize> {
    let (start, _) = ptt_srpt_span(data, ptt_offset, ttn)?;
    usize::from(be16_at(data, start)?).checked_sub(1)
}

// Title `ttn`'s part-of-title entries, (PGCN, PGN) each, in chapter order; `None` when the
// table is absent or does not hold the title.
fn ptt_srpt_parts(data: &[u8], ptt_offset: usize, ttn: u8) -> Option<Vec<(u16, u16)>> {
    let (start, parts) = ptt_srpt_span(data, ptt_offset, ttn).filter(|s| s.1 <= MAX_PTTS)?;
    let entries = data.get(start..)?.get(..parts * 4)?.as_chunks::<4>().0;
    Some(entries.iter().map(|e| (be16(e, 0), be16(e, 2))).collect())
}

// Where PGC `index` (from 0) of the VTS_PGCIT at `pgcit` is. Its entries of 8 bytes follow a
// header of 8, and end with the PGC's offset from the table.
fn pgc_offset(data: &[u8], pgcit: usize, index: usize) -> Option<usize> {
    let entry = pgcit.checked_add(8 + index * 8)?;
    pgcit.checked_add(be32_at(data, entry + 4)? as usize)
}

// PGCs a title's reach may span; past this it is unknown (bounds hostile chains).
const MAX_REACH_PGCS: usize = 256;
// Distinct `beyond` ranges a title's reach may hold; past this it is unknown.
const MAX_REACH_CELLS: usize = 4 * MAX_REACH_PGCS;

// `DvdTitle::reach`: the PGCs the parts name (none read: unknown) and their NextPGCN
// chains, each in cell order (PGC mode 0), uncut, no cell inverted, commands never leaving it,
// acyclic, and no part links between PGCs. `own` is the title's PGC (0-based).
fn title_reach(
    data: &[u8],
    pgcit: usize,
    num_pgcs: usize,
    own: usize,
    parts: Option<&[(u16, u16)]>,
) -> Option<DvdReach> {
    let mut pgcs: Vec<usize> = (parts.filter(|parts| !parts.is_empty())?.iter())
        .map(|&(pgcn, _)| usize::from(pgcn).checked_sub(1))
        .collect::<Option<_>>()?;
    pgcs.sort_unstable();
    pgcs.dedup();
    let mut next = HashMap::new();
    let (mut secs, mut sectors, mut by_part) = (0.0, 0u64, false);
    let mut beyond = Vec::new();
    let mut i = 0;
    while let Some(&index) = pgcs.get(i) {
        i += 1;
        if index >= num_pgcs || pgcs.len() > MAX_REACH_PGCS {
            return None;
        }
        let offset = pgc_offset(data, pgcit, index)?;
        let title = parse_pgc(data, offset, 0).ok()?;
        let pgc = &data[offset..];
        by_part |= command_flow_in_order(pgc)?;
        if title.truncated || title.has_inverted_cell() || pgc[PGC_PG_PLAYBACK_MODE] != 0 {
            return None;
        }
        let to = usize::from(be16(pgc, PGC_NEXT_PGCN)).checked_sub(1);
        if let Some(to) = to
            && !pgcs.contains(&to)
        {
            pgcs.push(to);
        }
        next.insert(index, to);
        secs += title.duration_secs;
        if index != own {
            beyond.extend(title.cells.iter().map(|c| (c.first_sector, c.last_sector)));
            beyond.sort_unstable();
            beyond.dedup();
            if beyond.len() > MAX_REACH_CELLS {
                return None;
            }
        }
        for cell in played_cells(&title.cells) {
            let n = cell_sectors(cell.first_sector, cell.last_sector);
            sectors = sectors.saturating_add(u64::from(n));
        }
    }
    // A chain that loops plays without end.
    let mut done = HashSet::new();
    for &start in &pgcs {
        let mut path = HashSet::new();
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

/// The titles of `titles_info` (chapters, TTN) from the VTS_PGCIT and VTS_PTT_SRPT (0: absent) at
/// these offsets. One that cannot be read is left out, with a warning.
pub(crate) fn parse_pgcit(
    data: &[u8],
    pgcit: usize,
    ptt_srpt: usize,
    titles_info: &[(u16, u8)],
) -> Result<Vec<DvdTitle>> {
    let header = data.get(pgcit..).and_then(|d| d.first_chunk::<8>());
    let num_pgcs = usize::from(be16(header.ok_or(Error::Ifo)?, 0));

    let mut titles = Vec::new();
    for &(chapter_count, vts_title_num) in titles_info {
        // TTN -> PGC goes through PTT_SRPT (mandatory in VTSI). When it does not name a PGC
        // in the table, the title is still listed 1:1 (TTN is 1-based), but unproven.
        let mapped = ptt_srpt_pgc_index(data, ptt_srpt, vts_title_num).filter(|&i| i < num_pgcs);
        let pgc_index = mapped.unwrap_or(vts_title_num.saturating_sub(1) as usize);
        if pgc_index >= num_pgcs {
            tracing::warn!(
                target: "titles",
                pgc_index,
                num_pgcs,
                "title points past the end of the PGC table; its title is omitted"
            );
            continue;
        }
        let Some(offset) = pgc_offset(data, pgcit, pgc_index) else {
            tracing::warn!(
                target: "titles",
                pgc_index,
                len = data.len(),
                "PGC entry table is truncated; this title is omitted"
            );
            continue;
        };

        let parts = ptt_srpt_parts(data, ptt_srpt, vts_title_num);
        let pgcns: BTreeSet<u16> = parts.iter().flatten().map(|part| part.0).collect();
        match parse_title_pgc(data, offset, chapter_count, pgcns.len() == 1) {
            Ok(mut title) => {
                title.vts_title_num = vts_title_num;
                log_damage(&data[offset..], &title);
                title.pgcs = pgcns.len();
                title.mapped = mapped.is_some();
                title.reach = mapped
                    .and_then(|own| title_reach(data, pgcit, num_pgcs, own, parts.as_deref()));
                if let Some(parts) = parts {
                    let marked = mapped.is_some()
                        && apply_parts(&data[offset..], &mut title, &parts, pgc_index + 1);
                    title.ptt_programs = Some(if marked { parts.len() } else { 0 });
                }
                titles.push(title);
            }
            Err(e) => tracing::warn!(
                target: "titles",
                pgc = pgc_index + 1,
                of = num_pgcs,
                error = %e,
                "PGC could not be parsed; its title is omitted"
            ),
        }
    }

    let skipped = titles_info.len() - titles.len();
    if skipped > 0 {
        tracing::warn!(
            target: "titles",
            skipped,
            kept = titles.len(),
            declared = titles_info.len(),
            "some titles were omitted from this title set"
        );
    }
    Ok(titles)
}

// Cuts `title` to where its first part starts and marks its chapters where its parts start, and
// says whether all of them could be marked. `own` is the PGCN of `pgc`, the one it was read from.
// What the tables cannot place stays whole.
fn apply_parts(pgc: &[u8], title: &mut DvdTitle, parts: &[(u16, u16)], own: usize) -> bool {
    let here: Vec<usize> = parts
        .iter()
        .filter(|p| usize::from(p.0) == own)
        .map(|p| usize::from(p.1))
        .collect();
    // Program numbers that are 0, repeat or fall place nothing, and a part list short of the
    // chapter count is damaged.
    let Some(&start) = here.first().filter(|&&p| p > 0) else {
        return false;
    };
    if !here.is_sorted_by(|a, b| a < b) || parts.len() != usize::from(title.chapters) {
        return false;
    }
    // The program `chapter_times[0]` stands for.
    let mut first = 1;
    if start > 1
        && let Some(cell) = program_first_cell(pgc, start)
        && (1..title.cells.len()).contains(&cell)
        && let Some(&skipped) = title.chapter_times.get(start - 1)
    {
        // `cells` no longer holds them, so the reach must.
        let cut = title.cells.drain(..cell);
        let cut: Vec<(u32, u32)> = cut.map(|c| (c.first_sector, c.last_sector)).collect();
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
            target: "titles",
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
    let Some(marks) = marks else {
        return false;
    };
    title.chapter_times = marks;
    here.len() == parts.len()
}

// How long the cells play.
fn cells_secs(cells: &[DvdCell]) -> f64 {
    played_cells(cells).map(|c| c.duration_secs).sum()
}

// The 0-based cell program `pgn` (1-based) starts at, from the PGC's program map.
fn program_first_cell(pgc: &[u8], pgn: usize) -> Option<usize> {
    let map = usize::from(be16_at(pgc, PGC_PGM_MAP_PTR)?);
    let cell = *pgc.get(map + pgn.checked_sub(1)?)?;
    usize::from(cell).checked_sub(1)
}

pub(crate) fn parse_pgc(data: &[u8], pgc_offset: usize, chapters: u16) -> Result<DvdTitle> {
    parse_title_pgc(data, pgc_offset, chapters, false)
}

// Whether the hours, minutes and seconds of a playback time are decimal.
fn has_valid_digits(time: u32) -> bool {
    time.to_be_bytes()[..3].iter().all(|&b| bcd(b).is_some())
}

// Says what the PGC of a title has lost. Its parser does not: it also reads each PGC that a title
// can reach, again for every title.
fn log_damage(pgc: &[u8], title: &DvdTitle) {
    let (cells, marks) = (title.cells.len(), title.chapter_times.len());
    if title.truncated {
        tracing::warn!(
            target: "titles",
            declared = pgc[0x03],
            kept = cells,
            "PGC cell table runs past the IFO; its title keeps only the leading cells"
        );
    }
    if cells == 0 {
        return;
    }
    let time = be32(pgc, 0x04);
    if playing_secs(time) != 0.0 && !has_valid_digits(time) {
        tracing::warn!(
            target: "titles",
            "a PGC's playback time holds an invalid digit; its cells' own times are used"
        );
    }
    if marks < usize::from(pgc[0x02]) {
        tracing::warn!(
            target: "titles",
            declared = pgc[0x02],
            kept = marks,
            "a PGC's program map is missing or cut short; its later chapters are lost"
        );
    }
}

// Parses a PGC into a title of `chapters` chapters; what only the tables around it say is left for
// the caller. A LinkPTTN before its first cell keeps it `sequential` when `one_pgc_title`.
fn parse_title_pgc(
    data: &[u8],
    pgc_offset: usize,
    chapters: u16,
    one_pgc_title: bool,
) -> Result<DvdTitle> {
    // With its fixed fields, only what its table offsets point at can be missing.
    let pgc = data.get(pgc_offset..).filter(|p| p.len() >= PGC_MIN_LEN);
    let pgc = pgc.ok_or(Error::Ifo)?;
    let num_programs = usize::from(pgc[0x02]);
    let num_cells = usize::from(pgc[0x03]);
    let time = be32(pgc, 0x04);

    // The tables at an offset from the PGC's start, 0 for none, as far as the IFO holds them.
    let table_at = |ptr: usize| match usize::from(be16(pgc, ptr)) {
        0 => &[][..],
        at => pgc.get(at..).unwrap_or_default(),
    };
    let cell_table = table_at(PGC_CELL_PLAYBACK_PTR).as_chunks::<CELL_PLAYBACK_LEN>();
    let cell_table = &cell_table.0[..num_cells.min(cell_table.0.len())];
    let cells: Vec<DvdCell> = cell_table
        .iter()
        .map(|c| DvdCell {
            first_sector: be32(c, 8),
            last_sector: be32(c, 20),
            last_vobu: be32(c, 16),
            category: c[0],
            duration_secs: playing_secs(be32(c, 4)),
        })
        .collect();

    let truncated = cells.len() < num_cells;

    // The cells give the time where the PGC has none, or one with an invalid digit, which reads
    // short. Its frames are worth less than a second.
    let mut duration_secs = playing_secs(time);
    if !cells.is_empty() && (duration_secs == 0.0 || !has_valid_digits(time)) {
        duration_secs = cells_secs(&cells).max(duration_secs);
    }

    // The playback time before each cell and after the last, as exact FRAME counts, converted once
    // per chapter so marks stay on frame boundaries (summing f64 seconds would drift). Cells
    // with no rate flag fall back to plain seconds, tracked separately.
    let mut rate: Option<TvSystem> = None;
    let (mut frames, mut extra) = (0u64, 0u64);
    let skip = skips_other_angles(&cells);
    let mut before = Vec::with_capacity(cells.len() + 1);
    before.push((frames, extra));
    for (entry, cell) in cell_table.iter().zip(&cells) {
        let time = be32(entry, 4);
        // An angle block plays one angle: its other angles' cells take no time.
        match timecode_frames(time) {
            _ if skip && cell.other_angle() => {}
            Some((f, r)) => {
                // First rate wins; a mixed-rate PGC is malformed, and reinterpreting earlier
                // cells would be worse than staying on the rate the title started in.
                rate.get_or_insert(r);
                frames += f;
            }
            None => extra += timecode_secs(time),
        }
        before.push((frames, extra));
    }
    // Program map: each byte is the first cell number (1-based) for that program. Chapter time =
    // sum of cell durations before it; a corrupt IFO can name a cell past the last one.
    let program_map = match be16(pgc, PGC_CELL_PLAYBACK_PTR) {
        0 => &[][..],
        _ => table_at(PGC_PGM_MAP_PTR),
    };
    let chapter_times = program_map
        .iter()
        .take(num_programs)
        .map(|&first_cell| {
            let skipped = usize::from(first_cell).saturating_sub(1);
            let (frames, extra) = before[skipped.min(cells.len())];
            rate.map_or(0.0, |r| frames_to_secs(frames, r)) + extra as f64
        })
        .collect();

    // 16 colours; some discs leave them all at zero.
    let colors = pgc[0xA4..0xE4].as_chunks::<4>().0;
    let palette = colors.iter().any(|c| c[1..] != [0; 3]);

    Ok(DvdTitle {
        chapters,
        duration_secs,
        cells,
        chapter_times,
        palette: palette.then(|| colors.to_vec()),
        ast_ctl: std::array::from_fn(|i| be16(pgc, 0x0C + i * 2)),
        spst_ctl: std::array::from_fn(|i| be32(pgc, 0x1C + i * 4)),
        vts_title_num: 0,
        pgcs: 0,
        ptt_programs: None,
        mapped: false,
        reach: None,
        sequential: pgc[PGC_PG_PLAYBACK_MODE] == 0
            && be16(pgc, PGC_NEXT_PGCN) == 0
            && command_flow_in_order(pgc).is_some_and(|by_part| !by_part || one_pgc_title),
        truncated,
    })
}

// ── Program chain commands ──────────────────────────────────────────────────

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
        // A link, which the other two can have at their end. LinkSub's target is in byte 7.
        (vm::TYPE_LINK_JUMP | vm::TYPE_SET_SYSTEM | vm::TYPE_SET_GPRM, _) => {
            match (code, raw[7] & 0x1F) {
                (0, _) | (vm::LK_SUB, 0) => Flow::Stays,
                (vm::LK_SUB, 1 | 5) | (vm::LK_PGN | vm::LK_CN, _) => Flow::EntersPgc,
                (vm::LK_PTTN, _) => Flow::EntersPart,
                _ => Flow::Leaves,
            }
        }
        _ => Flow::Leaves,
    }
}

/// `Some(links_by_part)` when the PGC's commands (table at PGC+0xE4: pre, post, cell
/// counts, last byte, 8-byte commands) play its cells once, in order: pre commands may
/// only pick the entry point, with some path through them starting at the first cell,
/// post commands may only end the title, and the cell commands its cells run may not
/// move playback. `None` otherwise or when unreadable.
fn command_flow_in_order(pgc: &[u8]) -> Option<bool> {
    let table = usize::from(be16_at(pgc, PGC_CMD_TBL_PTR)?);
    if table == 0 {
        return Some(false);
    }
    let count = |at| be16_at(pgc, table + at).map(usize::from);
    let (pre, post, cell) = (count(0)?, count(2)?, count(4)?);
    let total = pre + post + cell;
    if total > 255 {
        return None;
    }
    let cmds = pgc.get(table + 8..table + 8 + total * 8)?;
    let (pre, rest) = cmds.as_chunks::<8>().0.split_at(pre);
    let (post, cell) = rest.split_at(post);
    let mut by_part = false;
    for raw in pre {
        match command_flow(raw) {
            Flow::Stays | Flow::EntersPgc => {}
            Flow::EntersPart => by_part = true,
            Flow::EndsTitle | Flow::Leaves => return None,
        }
    }
    let post_ok = |raw| matches!(command_flow(raw), Flow::Stays | Flow::EndsTitle);
    if !may_start_at_first_cell(pre) || !post.iter().all(post_ok) {
        return None;
    }
    // Each cell names its command by number (cell playback byte 3, 0 = none).
    let num_cells = usize::from(*pgc.get(0x03)?);
    let cells = usize::from(be16_at(pgc, PGC_CELL_PLAYBACK_PTR)?);
    for i in 0..num_cells {
        let Some(&n) = pgc.get(cells + i * CELL_PLAYBACK_LEN + 3) else {
            break;
        };
        if n != 0 && cell.get(usize::from(n) - 1).map(command_flow) != Some(Flow::Stays) {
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

#[cfg(test)]
#[path = "ifo_tests.rs"]
mod tests;
