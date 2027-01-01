//! DVD title scanning — IFO parsing, stream mapping, VOB extent building.

use super::selection_partition::Reach;
use super::*;
use crate::ifo;
use crate::keys::evidence::fatal_read_of;
use crate::sector::SectorSource;
use crate::udf;

// Reads and parses a VMG copy (VIDEO_TS.IFO or .BUP), returning its bytes for dvdnav reuse.
fn load_vmg(
    reader: &mut dyn SectorSource,
    udf_fs: &udf::UdfFs,
    path: &str,
) -> Result<(Vec<u8>, ifo::DvdInfo)> {
    let bytes = udf_fs.read_file(reader, path)?;
    let info = ifo::parse_vmg_with(reader, udf_fs, Some(&bytes))?;
    Ok((bytes, info))
}

// Navigation pack layout: the DSI packet starts at byte 0x400 of the pack, its data after the
// 6-byte PES header and the 0x01 substream byte; SML_PBI follows the 32-byte DSI_GI.
const DSI_DATA: usize = 0x407;
const DSI_NV_PCK_LBN: usize = DSI_DATA + 4;
const DSI_ILVU_EA: usize = DSI_DATA + 32 + 2;
const DSI_NEXT_ILVU_SA: usize = DSI_DATA + 32 + 6;
// SML_PBI's "no next unit": 0xFFFFFFFF by the book, and discs also write 0x7FFFFFFF.
const NO_NEXT_ILVU: u32 = 0x7FFF_FFFF;

/// Whether `sector` is a navigation pack: a pack header, and the DSI packet at 0x400.
pub(crate) fn is_nav_pack(sector: &[u8]) -> bool {
    sector.len() > DSI_DATA
        && sector[..4] == [0, 0, 1, 0xBA]
        && sector[0x400..0x404] == [0, 0, 1, 0xBF]
        && sector[0x406] == 0x01
}

/// The sector a navigation pack gives as its own, within its title set's VOBs (`nv_pck_lbn`).
pub(crate) fn nav_pack_lbn(pack: &[u8]) -> Option<u32> {
    let field = pack.get(DSI_NV_PCK_LBN..)?.first_chunk()?;
    Some(u32::from_be_bytes(*field))
}

// Most interleaved units one scan reads, and again adds to its titles.
const MAX_SCAN_UNITS: usize = 1 << 22;
// A cell's walked units, shared by the titles that name it, or why there are none.
type UnitChain = std::result::Result<std::rc::Rc<[Extent]>, &'static str>;
const CHAIN_UNREADABLE: &str = "unit chain unreadable";
const UNITS_SPENT: &str = "scan's unit budget spent";

// Bytes in `extents`, saturating: the lengths are the disc's own claims.
fn extents_bytes(extents: &[Extent]) -> u64 {
    extents.iter().fold(0, |sum: u64, e| {
        sum.saturating_add(u64::from(e.sector_count) * crate::consts::SECTOR_BYTES_U64)
    })
}

// An interleaved cell's own units, each unit's nav pack naming the next, clipped to the cell.
// `room`: units the scan may still read. `Ok(None)` when it is spent or a pack does not read
// whole or parse: the caller takes the cell's range. `Err` for a Stop or a dead bus.
fn walk_units(
    reader: &mut dyn SectorSource,
    vob_start: u32,
    cell: &ifo::DvdCell,
    halt: Option<&crate::halt::Halt>,
    room: &mut usize,
) -> Result<Option<Vec<Extent>>> {
    let mut buf = vec![0u8; crate::consts::SECTOR_BYTES];
    let mut at = cell.first_sector;
    let mut units = Vec::new();
    while at <= cell.last_sector {
        if halt.is_some_and(|h| h.is_cancelled()) {
            return Err(Error::Halted);
        }
        if *room == 0 {
            return Ok(None);
        }
        *room -= 1;
        let Some(lba) = vob_start.checked_add(at) else {
            return Ok(None);
        };
        match reader.read_sectors(lba, 1, &mut buf, false) {
            Ok(n) if n >= buf.len() => {}
            // Not a damaged chain: the cell's whole range would add another program's units.
            Err(e) if fatal_read_of(reader, &e) => return Err(e),
            Ok(_) | Err(_) => return Ok(None),
        }
        if !is_nav_pack(&buf) {
            return Ok(None);
        }
        let word = |o: usize| u32::from_be_bytes([buf[o], buf[o + 1], buf[o + 2], buf[o + 3]]);
        let (end_rel, next_rel) = (word(DSI_ILVU_EA), word(DSI_NEXT_ILVU_SA));
        let next = match next_rel {
            0 | NO_NEXT_ILVU.. => None,
            rel => at.checked_add(rel),
        };
        // Units lie one after another: one that runs into the next ends before it, so no sector
        // is listed twice.
        let end = at.saturating_add(end_rel).min(cell.last_sector);
        let end = next.map_or(end, |n| end.min(n - 1));
        let Some(sector_count) = (end - at).checked_add(1).filter(|_| end_rel != 0) else {
            return Ok(None);
        };
        units.push(Extent {
            start_lba: lba,
            sector_count,
        });
        let Some(next) = next else {
            break;
        };
        at = next;
    }
    Ok((!units.is_empty()).then_some(units))
}

#[cfg(test)]
fn interleaved_units(
    reader: &mut dyn SectorSource,
    vob_start: u32,
    cell: &ifo::DvdCell,
    halt: Option<&crate::halt::Halt>,
) -> Result<Option<Vec<Extent>>> {
    let mut room = usize::MAX;
    walk_units(reader, vob_start, cell, halt, &mut room)
}

// A cell's VOB-relative sectors `first..=last` as read from the VOB at `vob_start`,
// saturating: the one rule for extents and reach ranges, which the roster compares.
fn cell_extent(vob_start: u32, first: u32, last: u32) -> Extent {
    Extent {
        start_lba: vob_start.saturating_add(first),
        sector_count: ifo::cell_sectors(first, last),
    }
}

// `cell_extent` as a half-open `[start, end)` sector range.
fn cell_range(vob_start: u32, first: u32, last: u32) -> (u64, u64) {
    let e = cell_extent(vob_start, first, last);
    let start = u64::from(e.start_lba);
    (start, start + u64::from(e.sector_count))
}

// Chapter (part of title) names for the title's chapter marks, one each. `None` when the marks
// are not its parts (one lies in another PGC, or they name no programs in order).
fn program_names(names: &[Option<String>], title: &ifo::DvdTitle) -> Option<Vec<Option<String>>> {
    match title.ptt_programs.as_deref() {
        Some(parts) if parts.len() != names.len() => None,
        _ => Some(names.to_vec()),
    }
}

impl Disc {
    // Scan DVD titles; a Stop or a dead bus is `Err`, never a short or empty list. Also
    // returns the nav-resolved main feature (or None) and the VMG's region coding.
    pub(super) fn scan_dvd_titles(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
        halt: Option<&crate::halt::Halt>,
    ) -> Result<(Vec<DiscTitle>, Option<u16>, DiscRegion)> {
        if halt.is_some_and(|h| h.is_cancelled()) {
            return Err(Error::Halted);
        }
        // Read VIDEO_TS.IFO once and reuse for both the VMG parse and the nav
        // resolver below; otherwise the VTS reads in parse_vmg evict the single
        // sector-cache window, forcing a duplicate physical read of the same file.
        let mut from_bup = false;
        let (mut vmg_bytes, mut dvd_info) = match load_vmg(reader, udf_fs, "/VIDEO_TS/VIDEO_TS.IFO")
        {
            Ok(v) => v,
            // Not this copy's fault, and no empty disc.
            Err(e) if fatal_read_of(reader, &e) => return Err(e),
            Err(ifo_err) => match load_vmg(reader, udf_fs, "/VIDEO_TS/VIDEO_TS.BUP") {
                Ok(v) => {
                    tracing::warn!(target: "freemkv::scan", code = ifo_err.code(), "dvd: VIDEO_TS.IFO bad; using BUP");
                    from_bup = true;
                    v
                }
                Err(e) if fatal_read_of(reader, &e) => return Err(e),
                Err(bup_err) => {
                    // Neither copy usable: nothing to enumerate (a missing pair is not a fault).
                    let missing = |e: &Error| matches!(e, Error::UdfNotFound { .. });
                    if !(missing(&ifo_err) && missing(&bup_err)) {
                        tracing::warn!(target: "freemkv::scan", ifo = ifo_err.code(), bup = bup_err.code(), "dvd: VIDEO_TS.IFO and BUP unusable");
                    }
                    return Ok((Vec::new(), None, DiscRegion::Unknown));
                }
            },
        };

        // An IFO that reads well but lists no title may still have a whole copy.
        if !from_bup && dvd_info.title_playback.is_empty() {
            match load_vmg(reader, udf_fs, "/VIDEO_TS/VIDEO_TS.BUP") {
                Ok(v) if !v.1.title_playback.is_empty() => {
                    tracing::warn!(target: "freemkv::scan", "dvd: VIDEO_TS.IFO lists no title; using BUP");
                    (vmg_bytes, dvd_info) = v;
                }
                Err(e) if fatal_read_of(reader, &e) => return Err(e),
                _ => {
                    tracing::warn!(target: "freemkv::scan", "dvd: neither VIDEO_TS.IFO nor its BUP lists a title")
                }
            }
        }

        // Follow the disc's First-Play navigation like a player would, to find the
        // nav-chosen feature title (issue #40); a failure yields `None`, so it only re-ranks.
        // A title the BUP's table restored is missing from the IFO's.
        let nav_target = dvd_info
            .bup_vmg
            .as_deref()
            .and_then(|bup| crate::dvdnav::resolve_main_title(reader, udf_fs, Some(bup)))
            .or_else(|| crate::dvdnav::resolve_main_title(reader, udf_fs, Some(&vmg_bytes)));
        let mut nav_feature: Option<u16> = None;

        let mut titles = Vec::new();
        let mut reach = Vec::new();
        let mut title_number: u16 = 0;
        // Cleared when a title's cells are cut short or damaged: such a title could prove a
        // smaller roster than the disc authored.
        let mut complete = dvd_info.complete;
        // Titles share cells: each chain is walked once, and the units are bounded.
        let mut room = MAX_SCAN_UNITS;
        let mut held = MAX_SCAN_UNITS;
        let mut chains: std::collections::HashMap<(u32, u32, u32), UnitChain> = Default::default();

        for ts in &dvd_info.title_sets {
            // Diagnostic dump (--log-level 3): IFO video/audio attrs for this
            // title set. No-op unless the freemkv::diag target is enabled.
            crate::diag::dump_dvd_attrs(ts);

            let video_stream = Stream::Video(VideoStream {
                pid: 0xE0, // DVD video PID (standard MPEG PS video stream)
                codec: ts.video.codec,
                resolution: ts.video.resolution,
                // The frame rate is the standard's; an MKV corrects it from the measured cadence.
                frame_rate: match ts.video.standard {
                    crate::ifo::TvSystem::Pal => FrameRate::F25,
                    crate::ifo::TvSystem::Ntsc => FrameRate::F29_97,
                },
                hdr: HdrFormat::Sdr,
                // DVD is SD, not HD: PAL is BT.470BG, NTSC is SMPTE-170M.
                // Stamping BT.709 (HD) mis-tags the colour primaries/transfer.
                color_space: match ts.video.standard {
                    crate::ifo::TvSystem::Pal => ColorSpace::Bt470bg,
                    crate::ifo::TvSystem::Ntsc => ColorSpace::Smpte170m,
                },
                // DVD pixels are anamorphic 720x480/576; real display shape comes from the
                // IFO aspect flag, not the pixel grid. Carry it so the MKV muxer emits correct
                // 16:9/4:3 DisplayWidth/Height instead of the wrong square-pixel 3:2/5:4.
                display_aspect: Some(match ts.video.aspect {
                    crate::ifo::DvdAspect::R16x9 => (16, 9),
                    crate::ifo::DvdAspect::R4x3 => (4, 3),
                }),
                secondary: false,
                label: Default::default(),
                // TODO(spec): measured colour/TFF await a CodecParser->title channel.
                measured_cicp: None,
            });

            for (vts_title_idx, dvd_title) in ts.titles.iter().enumerate() {
                title_number += 1;

                // Match the nav target by VTS number + the REAL vts_title_num, not
                // by position (a dropped sibling PGC or non-monotonic TT_SRPT
                // desyncs position from vts_ttn); remember its playlist for ranking.
                if let Some(rt) = nav_target
                    && rt.vtsn == ts.vts_number
                    && rt.vts_ttn == dvd_title.vts_title_num
                {
                    nav_feature = Some(title_number);
                }

                // Diagnostic dump (--log-level 3): per-cell category table +
                // chapter map for this title, BEFORE lowering drops the
                // per-cell IFO detail. No-op unless freemkv::diag is enabled.
                crate::diag::dump_dvd_cells(ts.vts_number, title_number, dvd_title);

                // Feature-start nav resolution is PARKED (#40): the "menu at start" symptom
                // was actually a sector-mapping fault in `ifo::parse_vts`'s VOB rebase, not
                // navigation. Bypassed via `USE_NAV_RESOLVER = false`; fallback is the filter.
                const USE_NAV_RESOLVER: bool = false;
                let feature_start = if USE_NAV_RESOLVER {
                    crate::dvdnav::resolve_feature_start(
                        reader,
                        udf_fs,
                        ts.vts_number as u16,
                        (vts_title_idx + 1) as u16,
                    )
                    .unwrap_or_else(|| dvd_title.feature_start_cell())
                } else {
                    dvd_title.feature_start_cell()
                }
                .min(dvd_title.cells.len());
                let dropped_secs: f64 = dvd_title.cells[..feature_start]
                    .iter()
                    .map(|c| c.duration_secs)
                    .sum();
                if feature_start > 0 {
                    tracing::debug!(
                        target: "freemkv::scan",
                        vts = ts.vts_number,
                        title = title_number,
                        dropped_cells = feature_start,
                        dropped_secs,
                        "dvd: dropped leading non-feature cell(s)"
                    );
                }

                // Extents are cell ranges (vob_start + offset) from the feature-start cell. An angle
                // block reads its first angle only; an interleaved cell reads its own unit chain,
                // since its range also holds another program's units.
                let mut extents: Vec<Extent> = Vec::new();
                // A cell read whole for want of its unit chain is a read plan, not exact content.
                let mut exact = true;
                let feature_cells = &dvd_title.cells[feature_start..];
                let skip_secondary = feature_cells
                    .iter()
                    .any(|c| !ifo::CellCategory::decode(c.category).is_secondary_block_piece());
                for cell in feature_cells {
                    let category = ifo::CellCategory::decode(cell.category);
                    if skip_secondary && category.is_secondary_block_piece() {
                        continue;
                    }
                    let whole =
                        cell_extent(ts.vob_start_sector, cell.first_sector, cell.last_sector);
                    if !category.interleaved {
                        extents.push(whole);
                        continue;
                    }
                    let key = (ts.vob_start_sector, cell.first_sector, cell.last_sector);
                    let chain = match chains.get(&key) {
                        Some(known) => known.clone(),
                        None => {
                            let units: UnitChain =
                                match walk_units(reader, key.0, cell, halt, &mut room)? {
                                    Some(units) => Ok(units.into()),
                                    None if room == 0 => Err(UNITS_SPENT),
                                    None => Err(CHAIN_UNREADABLE),
                                };
                            chains.insert(key, units.clone());
                            units
                        }
                    };
                    match chain.and_then(|u| {
                        if u.len() <= held {
                            Ok(u)
                        } else {
                            Err(UNITS_SPENT)
                        }
                    }) {
                        Ok(units) => {
                            held -= units.len();
                            extents.extend_from_slice(&units);
                        }
                        Err(cause) => {
                            tracing::warn!(
                                target: "freemkv::scan",
                                vts = ts.vts_number,
                                title = title_number,
                                first = cell.first_sector,
                                cause,
                                "dvd: interleaved cell's units not followed; reading its whole range"
                            );
                            extents.push(whole);
                            exact = false;
                        }
                    }
                }

                let size_bytes = extents_bytes(&extents);

                // Build pre-formatted VobSub `.idx` codec_data. The `size:` line carries the
                // coded video frame (720x480 NTSC / 720x576 PAL) so players place/scale the
                // subpicture correctly; format_palette omits it on unresolved (0,0).
                let (vid_w, vid_h) = ts.video.resolution.pixels().unwrap_or((0, 0));
                let codec_data: Option<std::sync::Arc<[u8]>> = dvd_title
                    .palette
                    .as_ref()
                    .map(|pal| crate::mux::codec::dvdsub::format_palette(pal, vid_w, vid_h).into());

                // Logical stream i routes to the physical id this PGC's SPST_CTL names (not
                // 0x20+i: anamorphic discs interleave wide/letterbox/pan-scan variants).
                // Absent streams get no track; a repeated physical id keeps the first.
                let mut subtitle_streams: Vec<Stream> = Vec::new();
                let mut unlisted: Vec<u16> = Vec::new();
                let mut kept_langs: [Option<&str>; 32] = [None; 32];
                let n_subs = ts.subtitle_streams.len().min(dvd_title.spst_ctl.len());
                let resolved_ids = crate::ifo::resolve_subpicture_ids(
                    &dvd_title.spst_ctl[..n_subs],
                    ts.video.aspect,
                );
                let twins = version_twins(ts, vts_title_idx);
                let own = ts.subtitle_streams.iter().zip(resolved_ids);
                let own = own.filter_map(|(s, id)| Some((s, id?, false)));
                for (s, sub_id, borrowed) in own.chain(twin_subtitles(ts, dvd_title, &twins)) {
                    let slot = &mut kept_langs[(sub_id & 0x1F) as usize];
                    if let Some(kept) = slot {
                        if borrowed {
                            continue;
                        }
                        crate::diag::dvd_ctl_duplicate(
                            "spst",
                            ts.vts_number,
                            title_number,
                            sub_id.into(),
                            kept,
                            &s.language,
                        );
                        continue;
                    }
                    *slot = Some(&s.language);
                    let (forced, qualifier) = subpicture_label(s.code_extension);
                    let pid = crate::mux::ps::dvd_subtitle_pid(sub_id).unwrap_or(sub_id as u16);
                    if borrowed {
                        unlisted.push(pid);
                    }
                    subtitle_streams.push(Stream::Subtitle(SubtitleStream {
                        pid,
                        codec: Codec::DvdSub,
                        language: s.language.as_str().into(),
                        forced,
                        qualifier,
                        codec_data: codec_data.clone(),
                    }));
                }
                if subtitle_streams.is_empty() && !ts.subtitle_streams.is_empty() {
                    crate::diag::dvd_ctl_none_present(
                        "spst",
                        ts.vts_number,
                        title_number,
                        ts.subtitle_streams.len(),
                        "no subtitle tracks",
                    );
                }

                let mut streams = vec![video_stream.clone()];
                let (audio, unlisted_audio) =
                    title_audio_streams(ts, dvd_title, title_number, &twins);
                streams.extend(audio);
                unlisted.extend(unlisted_audio);
                streams.extend(subtitle_streams);

                // The dropped head is angle pieces, which chapter times already leave out (an
                // angle block plays one angle); marks inside it collapse to one at 0.0.
                let times: Vec<f64> = dvd_title
                    .chapter_times
                    .iter()
                    .map(|&t| t.max(0.0))
                    .collect();
                let in_head = times.iter().filter(|&&t| t <= 0.0).count();
                let skipped = in_head.saturating_sub(1);
                // Disc text names each chapter; names are indexed from before the head was
                // dropped.
                let names = dvd_info
                    .chapter_names
                    .get(&(ts.vts_number, dvd_title.vts_title_num))
                    .and_then(|n| program_names(n, dvd_title));
                let chapters: Vec<Chapter> = times
                    .into_iter()
                    .skip(skipped)
                    .enumerate()
                    .map(|(i, time_secs)| Chapter {
                        time_secs,
                        name: names
                            .as_ref()
                            .and_then(|n| n.get(skipped + i).cloned().flatten())
                            .unwrap_or_else(|| chapter_name(i)),
                    })
                    .collect();

                // Cut short, or a damaged cell: some of its content is missing.
                let cut = dvd_title.truncated || dvd_title.has_inverted_cell();
                complete &= !cut;
                let playback = dvd_info
                    .title_playback
                    .get(&(ts.vts_number, dvd_title.vts_title_num));
                let one_sequential_pgc =
                    playback.is_some_and(|t| t & ifo::TT_MULTI_OR_RANDOM_PGC == 0);
                // Highlight buttons that jump can take playback anywhere.
                let buttons_jump = playback.is_none_or(|t| t & ifo::TT_BUTTON_JUMPS != 0);
                reach.push(match &dvd_title.reach {
                    Some(r) if !buttons_jump => Reach::AtMost {
                        secs: r.secs,
                        sectors: r.sectors,
                        beyond: (r.beyond.iter())
                            .map(|&(first, last)| cell_range(ts.vob_start_sector, first, last))
                            .collect(),
                    },
                    _ => Reach::Unknown,
                });
                titles.push(DiscTitle {
                    selection_evidence: TitleSelectionEvidence {
                        // Random, shuffle, chained, multi-PGC, branching, button-jumping,
                        // cut and guessed titles do not play just these cells in this order.
                        segments: match dvd_title.sequential
                            && dvd_title.mapped
                            && dvd_title.pgcs == 1
                            && one_sequential_pgc
                            && !buttons_jump
                            && !cut
                            && exact
                        {
                            true => ContentSegment::from_cell_extents(&extents),
                            false => Vec::new(),
                        },
                        unlisted,
                        ..Default::default()
                    },
                    playlist: format!("VTS_{:02}_{}.VOB", ts.vts_number, title_number),
                    playlist_id: title_number,
                    // The dropped head is angle pieces, which the title time already leaves out.
                    duration_secs: dvd_title.duration_secs,
                    size_bytes,
                    clips: Vec::new(),
                    streams,
                    chapters,
                    extents,
                    content_format: ContentFormat::DvdPs,
                    codec_privates: Vec::new(),
                });
            }
        }

        // Polled again AFTER the loop: a cancel raised during per-title-set IFO reads in
        // `parse_vmg` has nothing left to poll otherwise, so without this a partially
        // enumerated disc could still be handed back as success.
        if halt.is_some_and(|h| h.is_cancelled()) {
            return Err(Error::Halted);
        }
        warn_multi_pgc_titles(&vmg_bytes, &dvd_info);
        super::selection_partition::annotate(
            &mut titles,
            "dvd-playall-partition-v1",
            complete,
            &reach,
            0, // Cell extents are sectors: an authored piece matches exactly.
        );
        Ok((titles, nav_feature, dvd_region(dvd_info.region_mask)))
    }
}

/// The region a VMG region mask (VMGI_MAT 0x23) allows: bit n set means region n+1 is
/// prohibited, so the playable regions are the clear bits. 0x00 is region-free; 0xFF
/// leaves no region at all, an empty [`DiscRegion::Dvd`].
pub(super) fn dvd_region(mask: u8) -> DiscRegion {
    if mask == 0 {
        return DiscRegion::Free;
    }
    DiscRegion::Dvd(
        (0..8u8)
            .filter(|n| mask & (1 << n) == 0)
            .map(|n| n + 1)
            .collect(),
    )
}

// An audio stream's purpose from its IFO code extension (libdvdread dvd_audio_code_ext_t):
// 2 visually impaired is descriptive audio, 3 and 4 are director's comments.
fn audio_purpose(code_extension: u8) -> LabelPurpose {
    match code_extension {
        2 => LabelPurpose::Descriptive,
        3 | 4 => LabelPurpose::Commentary,
        _ => LabelPurpose::Normal,
    }
}

/// A subpicture stream's `(forced, qualifier)` from its IFO code extension (libdvdread
/// dvd_subp_code_ext_t). Captions (5-7, any size) are the closed captions BD calls SDH;
/// 9 is forced. Large (2), children (3) and director's comments (13-15) have no slot in
/// the subtitle label model and stay unlabelled.
fn subpicture_label(code_extension: u8) -> (bool, LabelQualifier) {
    match code_extension {
        5..=7 => (false, LabelQualifier::Sdh),
        9 => (true, LabelQualifier::Forced),
        _ => (false, LabelQualifier::None),
    }
}

// One warning per disc per process for titles split across PGCs (only the first is read):
// a rip scans its disc more than once, and each scan would repeat it. Later scans log at
// debug. The disc is told apart by its VIDEO_TS.IFO.
fn warn_multi_pgc_titles(vmg: &[u8], info: &ifo::DvdInfo) {
    use std::hash::{Hash, Hasher};
    const MAX_WARNED_DISCS: usize = 256;
    static WARNED: std::sync::Mutex<Vec<u64>> = std::sync::Mutex::new(Vec::new());
    let split: Vec<String> = info
        .title_sets
        .iter()
        .flat_map(|ts| {
            ts.titles.iter().filter(|t| t.pgcs > 1).map(move |t| {
                format!(
                    "VTS {} title {} ({} PGCs)",
                    ts.vts_number, t.vts_title_num, t.pgcs
                )
            })
        })
        .collect();
    if split.is_empty() {
        return;
    }
    let mut h = std::hash::DefaultHasher::new();
    vmg.hash(&mut h);
    let key = h.finish();
    let first = {
        let mut warned = WARNED.lock().unwrap_or_else(|e| e.into_inner());
        let first = !warned.contains(&key);
        if first {
            // Bounded for a long-running daemon: the oldest disc is forgotten first.
            if warned.len() >= MAX_WARNED_DISCS {
                warned.remove(0);
            }
            warned.push(key);
        }
        first
    };
    let titles = split.join(", ");
    if first {
        tracing::warn!(target: "freemkv::scan", titles = %titles, "titles span several PGCs; only the first PGC of each is read, the rest of those titles is missing");
    } else {
        tracing::debug!(target: "freemkv::scan", titles = %titles, "titles span several PGCs; only the first PGC of each is read");
    }
}

// The other titles of the set that are versions of title `at`: over half of its sectors are
// cells they play too, so the tracks they mark present are stored in this title as well.
fn version_twins(ts: &ifo::DvdTitleSet, at: usize) -> Vec<&ifo::DvdTitle> {
    let sectors = |c: &ifo::DvdCell| u64::from(ifo::cell_sectors(c.first_sector, c.last_sector));
    let cells = &ts.titles[at].cells;
    let total: u64 = cells.iter().map(sectors).sum();
    let others = ts.titles.iter().enumerate().filter(|&(i, _)| i != at);
    others
        .map(|(_, other)| other)
        .filter(|other| {
            let theirs: std::collections::HashSet<_> = (other.cells.iter())
                .map(|c| (c.first_sector, c.last_sector))
                .collect();
            let shared = cells
                .iter()
                .filter(|c| theirs.contains(&(c.first_sector, c.last_sector)));
            shared.map(sectors).sum::<u64>() * 2 > total
        })
        .collect()
}

// The subtitles `t` leaves unmarked and a twin marks, with the sub-stream id the twin gives
// them; `true` says borrowed.
fn twin_subtitles<'a>(
    ts: &'a ifo::DvdTitleSet,
    t: &ifo::DvdTitle,
    twins: &[&ifo::DvdTitle],
) -> Vec<(&'a ifo::DvdSubtitleAttr, u8, bool)> {
    let n = ts.subtitle_streams.len().min(t.spst_ctl.len());
    let ids: Vec<_> = (twins.iter())
        .map(|twin| ifo::resolve_subpicture_ids(&twin.spst_ctl[..n], ts.video.aspect))
        .collect();
    (ts.subtitle_streams.iter().enumerate().take(n))
        .filter(|&(i, _)| ifo::subpicture_stream_id(t.spst_ctl[i], ts.video.aspect).is_none())
        .filter_map(|(i, s)| Some((s, ids.iter().find_map(|ids| ids[i])?, true)))
        .collect()
}

// Logical stream i plays the physical stream its PGC_AST_CTL names (libdvdnav semantics); absent
// ones get no track, a repeated id keeps the first, none present keeps the positional ids.
// Streams only `twins` mark follow, their PIDs returned beside the tracks.
fn title_audio_streams(
    ts: &ifo::DvdTitleSet,
    t: &ifo::DvdTitle,
    title: u16,
    twins: &[&ifo::DvdTitle],
) -> (Vec<Stream>, Vec<u16>) {
    let declared = &ts.audio_streams;
    let any_present = declared
        .iter()
        .zip(t.ast_ctl)
        .any(|(_, c)| ifo::audio_stream_number(c).is_some());
    if !any_present && !declared.is_empty() {
        let outcome = "positional routing (codec base | position)";
        crate::diag::dvd_ctl_none_present("ast", ts.vts_number, title, declared.len(), outcome);
    }
    let mut kept: Vec<(u16, &str)> = Vec::new();
    let mut out = Vec::new();
    let mut unlisted = Vec::new();
    let own = declared.iter().zip(t.ast_ctl).enumerate();
    let own = own.map(|(i, (a, ctl))| (i, a, ctl, false));
    let borrowed = declared.iter().enumerate().filter_map(|(i, a)| {
        let marked = |t: &ifo::DvdTitle| {
            let ctl = t.ast_ctl.get(i).copied()?;
            ifo::audio_stream_number(ctl).map(|_| ctl)
        };
        if !any_present || marked(t).is_some() {
            return None;
        }
        Some((i, a, twins.iter().find_map(|twin| marked(twin))?, true))
    });
    for (i, a, ctl, borrowed) in own.chain(borrowed) {
        let n = if any_present {
            match ifo::audio_stream_number(ctl) {
                Some(n) => n,
                None => {
                    crate::diag::dvd_audio_route(ts.vts_number, title, i, a, ctl, None);
                    continue;
                }
            }
        } else {
            i as u8
        };
        // No route (an unknown coding mode): a unique placeholder PID nothing feeds.
        let pid = ifo::audio_pid(a.codec, n).unwrap_or(0xBD00 + i as u16);
        crate::diag::dvd_audio_route(ts.vts_number, title, i, a, ctl, Some(pid));
        if let Some((_, first)) = kept.iter().find(|(p, _)| *p == pid) {
            if borrowed {
                continue;
            }
            crate::diag::dvd_ctl_duplicate("ast", ts.vts_number, title, pid, first, &a.language);
            continue;
        }
        kept.push((pid, &a.language));
        if borrowed {
            unlisted.push(pid);
        }
        out.push(Stream::Audio(AudioStream {
            pid,
            codec: a.codec,
            channels: AudioChannels::from_count(a.channels),
            language: a.language.as_str().into(),
            sample_rate: SampleRate::from_hz(a.sample_rate),
            secondary: false,
            purpose: audio_purpose(a.code_extension),
            label: Default::default(),
        }));
        // Coding mode 3, "MPEG-2 with extension bitstream" (EP0867877A2): its extension stream
        // `0xD0|n` becomes a dependent track right after the base (pairing inferred, see
        // ps::dvd_mpeg_audio_extension_pid).
        if a.mpeg_ext && a.codec == Codec::Mp2 {
            let Some(ext_pid) = crate::mux::ps::dvd_mpeg_audio_extension_pid(0xD0 | n) else {
                continue;
            };
            if borrowed {
                unlisted.push(ext_pid);
            }
            out.push(Stream::Audio(AudioStream {
                pid: ext_pid,
                codec: Codec::Mp2,
                channels: AudioChannels::Unknown,
                language: a.language.as_str().into(),
                sample_rate: SampleRate::from_hz(a.sample_rate),
                secondary: false,
                purpose: audio_purpose(a.code_extension),
                label: std::borrow::Cow::Borrowed(crate::disc::MP2_EXTENSION_LABEL),
            }));
        }
    }
    (out, unlisted)
}

#[cfg(test)]
#[path = "dvd_tests.rs"]
mod tests;
