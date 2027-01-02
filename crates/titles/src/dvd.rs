//! The titles of a DVD: their cells as sectors of the disc, their streams and their chapters.

use crate::bytes::be32;
use crate::dvd_streams::{audio_pid, dvd_mpeg_audio_extension_pid, format_palette};
use crate::error::{Error, Result};
use crate::selection_partition::{self, Reach};
use crate::{
    AudioChannels, AudioStream, Codec, ColorSpace, ContentFormat, ContentSegment, DiscRegion,
    DiscTitle, Extent, FrameRate, HdrFormat, LabelPurpose, LabelQualifier, MP2_EXTENSION_LABEL,
    SampleRate, Stream, SubtitleStream, TitleSelectionEvidence, VideoStream, diag, ifo,
    numbered_chapters,
};
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use udf::{Fault, SECTOR_BYTES, SectorRead, UdfFs};

// Reads and parses a VMG copy (VIDEO_TS.IFO or .BUP), returning its bytes for the navigation.
fn load_vmg(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    path: &str,
) -> Result<(Vec<u8>, ifo::DvdInfo)> {
    let bytes = udf.read_file(reader, path)?;
    let info = ifo::parse_vmg_with(reader, udf, &bytes)?;
    Ok((bytes, info))
}

// Navigation pack layout: the DSI packet starts at byte 0x400 of the pack, its data after the
// 6-byte PES header and the 0x01 substream byte; SML_PBI follows the 32-byte DSI_GI.
const DSI_DATA: usize = 0x407;
const DSI_ILVU_EA: usize = DSI_DATA + 32 + 2;
const DSI_NEXT_ILVU_SA: usize = DSI_DATA + 32 + 6;
// SML_PBI's "no next unit": 0xFFFFFFFF by the book, and discs also write 0x7FFFFFFF.
const NO_NEXT_ILVU: u32 = 0x7FFF_FFFF;

// Most interleaved units one scan reads, and again adds to its titles.
const MAX_SCAN_UNITS: usize = if cfg!(test) { 1 << 12 } else { 1 << 22 };
// A cell's walked units, shared by the titles that name it, or why there are none.
type UnitChain = std::result::Result<Rc<[Extent]>, &'static str>;
const CHAIN_UNREADABLE: &str = "unit chain unreadable";
const UNITS_SPENT: &str = "scan's unit budget spent";

// Bytes in `extents`, saturating: the lengths are the disc's own claims.
pub(crate) fn extents_bytes(extents: &[Extent]) -> u64 {
    extents.iter().fold(0, |sum: u64, e| {
        sum.saturating_add(u64::from(e.sector_count) * SECTOR_BYTES as u64)
    })
}

// An interleaved cell's own units, each unit's nav pack naming the next, clipped to the cell.
// `room`: units the scan may still read. `Ok(None)` when it is spent, a pack does not read whole
// or parse, or the chain ends early: the caller takes the cell's range. `Err` when reading is over.
fn walk_units(
    reader: &mut dyn SectorRead,
    vob_start: u32,
    cell: &ifo::DvdCell,
    room: &mut usize,
) -> Result<Option<Vec<Extent>>> {
    let mut buf = [0u8; SECTOR_BYTES];
    let mut at = cell.first_sector;
    let mut units = Vec::new();
    while at <= cell.last_sector {
        if *room == 0 {
            return Ok(None);
        }
        *room -= 1;
        let Some(lba) = vob_start.checked_add(at) else {
            return Ok(None);
        };
        let read = reader.read_sectors(lba, &mut buf, false);
        let whole = match read {
            // No damaged chain: the cell's whole range would add another program's units.
            Err(e) if reader.fault(&e) == Fault::Ended => return Err(udf::Error::Read(e).into()),
            read => read.is_ok_and(|n| n >= buf.len()),
        };
        if !whole || !udf::is_nav_pack(&buf) {
            return Ok(None);
        }
        let (end_rel, next_rel) = (be32(&buf, DSI_ILVU_EA), be32(&buf, DSI_NEXT_ILVU_SA));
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
    // A chain that ends before the cell's last VOBU is damaged. A last VOBU outside the cell is
    // no evidence.
    let known = (cell.first_sector..=cell.last_sector).contains(&cell.last_vobu);
    let cut = units
        .last()
        .is_none_or(|u| known && u.start_lba - vob_start + (u.sector_count - 1) < cell.last_vobu);
    Ok((!cut).then_some(units))
}

// A cell's VOB-relative sectors `first..=last` as read from the VOB at `vob_start`,
// saturating. The roster compares these with the reach's ranges.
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

/// The disc's titles, the number of the one its First-Play program leads to, and its regions. A Stop
/// or a dead bus is `Err`, never a short or empty list.
pub(crate) fn scan_dvd_titles(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
) -> Result<(Vec<DiscTitle>, Option<u16>, DiscRegion)> {
    let mut from_bup = false;
    let (mut vmg_bytes, mut dvd_info) = match load_vmg(reader, udf, "/VIDEO_TS/VIDEO_TS.IFO") {
        Ok(v) => v,
        // Not this copy's fault, and no empty disc.
        Err(e) if e.ends(reader) => return Err(e),
        Err(ifo_err) => match load_vmg(reader, udf, "/VIDEO_TS/VIDEO_TS.BUP") {
            Ok(v) => {
                tracing::warn!(target: "titles", error = %ifo_err, "dvd: VIDEO_TS.IFO bad; using BUP");
                from_bup = true;
                v
            }
            Err(e) if e.ends(reader) => return Err(e),
            Err(bup_err) => {
                // Neither copy usable: nothing to enumerate (a missing pair is not a fault).
                let missing = |e: &Error| matches!(e, Error::Udf(udf::Error::NotFound { .. }));
                if !(missing(&ifo_err) && missing(&bup_err)) {
                    tracing::warn!(target: "titles", ifo = %ifo_err, bup = %bup_err, "dvd: VIDEO_TS.IFO and BUP unusable");
                }
                return Ok((Vec::new(), None, DiscRegion::Unknown));
            }
        },
    };

    // An IFO that reads well but lists no title may still have a whole copy.
    if !from_bup && dvd_info.title_playback.is_empty() {
        match load_vmg(reader, udf, "/VIDEO_TS/VIDEO_TS.BUP") {
            Ok(v) if !v.1.title_playback.is_empty() => {
                tracing::warn!(target: "titles", "dvd: VIDEO_TS.IFO lists no title; using BUP");
                (vmg_bytes, dvd_info) = v;
            }
            Err(e) if e.ends(reader) => return Err(e),
            _ => {
                tracing::warn!(target: "titles", "dvd: neither VIDEO_TS.IFO nor its BUP lists a title")
            }
        }
    }

    // The title that the disc's First-Play program leads to. A title that the BUP's table restored is
    // missing from the IFO's.
    let first_play = |vmg: &[u8]| {
        let first = menus::dvd::first_play(vmg)?;
        tracing::debug!(
            target: "titles",
            title = first.title,
            vtsn = first.vtsn,
            vts_ttn = first.vts_ttn,
            "nav resolved main-feature title from First-Play program"
        );
        Some(first)
    };
    let nav_target = (dvd_info.bup_vmg.as_deref())
        .and_then(first_play)
        .or_else(|| first_play(&vmg_bytes));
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
    let mut chains: HashMap<(u32, u32, u32), UnitChain> = HashMap::new();

    for ts in &dvd_info.title_sets {
        diag::dump_dvd_attrs(ts);

        let video_stream = Stream::Video(VideoStream {
            pid: 0xE0, // Its PES stream id.
            codec: ts.video.codec,
            resolution: ts.video.resolution,
            // The frame rate is the standard's; an MKV corrects it from the measured cadence.
            frame_rate: match ts.video.standard {
                ifo::TvSystem::Pal => FrameRate::F25,
                ifo::TvSystem::Ntsc => FrameRate::F29_97,
            },
            hdr: HdrFormat::Sdr,
            color_space: match ts.video.standard {
                ifo::TvSystem::Pal => ColorSpace::Bt470bg,
                ifo::TvSystem::Ntsc => ColorSpace::Smpte170m,
            },
            // The pixel grid is the same for both shapes, so only the IFO tells which it is.
            display_aspect: Some(match ts.video.aspect {
                ifo::DvdAspect::R16x9 => (16, 9),
                ifo::DvdAspect::R4x3 => (4, 3),
            }),
            secondary: false,
            label: Default::default(),
            measured_cicp: None,
        });

        for (i, dvd_title) in ts.titles.iter().enumerate() {
            title_number += 1;
            let key = (ts.vts_number, dvd_title.vts_title_num);
            if nav_target.is_some_and(|t| (t.vtsn, t.vts_ttn) == key) {
                nav_feature = Some(title_number);
            }
            diag::dump_dvd_cells(ts.vts_number, title_number, dvd_title);

            // An interleaved cell reads its own units, as its range also holds another program's.
            let mut extents: Vec<Extent> = Vec::new();
            // A cell read whole for want of its unit chain is a read plan, not exact content.
            let mut exact = true;
            for cell in ifo::played_cells(&dvd_title.cells) {
                let whole = cell_extent(ts.vob_start_sector, cell.first_sector, cell.last_sector);
                if !ifo::CellCategory::decode(cell.category).interleaved {
                    extents.push(whole);
                    continue;
                }
                let range = (ts.vob_start_sector, cell.first_sector, cell.last_sector);
                let chain = match chains.get(&range) {
                    Some(known) => known.clone(),
                    None => {
                        let units: UnitChain = match walk_units(reader, range.0, cell, &mut room)? {
                            Some(units) => Ok(units.into()),
                            None if room == 0 => Err(UNITS_SPENT),
                            None => Err(CHAIN_UNREADABLE),
                        };
                        chains.insert(range, units.clone());
                        units
                    }
                };
                let cause = match chain {
                    Ok(units) if units.len() <= held => {
                        held -= units.len();
                        extents.extend_from_slice(&units);
                        continue;
                    }
                    Ok(_) => UNITS_SPENT,
                    Err(cause) => cause,
                };
                tracing::warn!(
                    target: "titles",
                    vts = ts.vts_number,
                    title = title_number,
                    first = cell.first_sector,
                    cause,
                    "dvd: interleaved cell's units not followed; reading its whole range"
                );
                extents.push(whole);
                exact = false;
            }

            let (vid_w, vid_h) = ts.video.resolution.pixels().unwrap_or((0, 0));
            let codec_data: Option<std::sync::Arc<[u8]>> = dvd_title
                .palette
                .as_ref()
                .map(|pal| format_palette(pal, vid_w, vid_h).into());

            // A stream has the id that the PGC's SPST_CTL gives it, which is not its place: a 16:9
            // disc can store a wide, a letterbox and a pan-scan version of each. An absent one
            // gets no track, and of a repeated id the first stays.
            let mut subtitle_streams: Vec<Stream> = Vec::new();
            let mut unlisted: Vec<u16> = Vec::new();
            let mut kept_langs: [Option<&str>; 32] = [None; 32];
            let n_subs = ts.subtitle_streams.len().min(dvd_title.spst_ctl.len());
            let resolved_ids =
                ifo::resolve_subpicture_ids(&dvd_title.spst_ctl[..n_subs], ts.video.aspect);
            let twins = version_twins(ts, i);
            let own = ts.subtitle_streams.iter().zip(resolved_ids);
            let own = own.filter_map(|(s, id)| Some((s, id?, false)));
            for (s, sub_id, borrowed) in own.chain(twin_subtitles(ts, dvd_title, &twins)) {
                let slot = &mut kept_langs[(sub_id & 0x1F) as usize];
                if let Some(kept) = slot {
                    if borrowed {
                        continue;
                    }
                    diag::dvd_ctl_duplicate(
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
                let pid = u16::from(sub_id);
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
                diag::dvd_ctl_none_present(
                    "spst",
                    ts.vts_number,
                    title_number,
                    ts.subtitle_streams.len(),
                    "no subtitle tracks",
                );
            }

            let mut streams = vec![video_stream.clone()];
            let (audio, unlisted_audio) = title_audio_streams(ts, dvd_title, title_number, &twins);
            streams.extend(audio);
            unlisted.extend(unlisted_audio);
            streams.extend(subtitle_streams);

            // Programs that start in other angles at the head of the title all have a mark at 0.0:
            // one of them stays.
            let times = &dvd_title.chapter_times;
            let in_head = times.iter().filter(|&&t| t <= 0.0).count();
            let skipped = in_head.saturating_sub(1);
            let mut chapters = numbered_chapters(times.iter().skip(skipped).copied());
            // Names fit only when the marks are the parts they name, or without a part list the
            // programs.
            let marked = dvd_title.ptt_programs.unwrap_or(times.len());
            let names = dvd_info.chapter_names.get(&key);
            let names = names.filter(|n| n.len() == marked);
            for (chapter, name) in chapters
                .iter_mut()
                .zip(names.into_iter().flatten().skip(skipped))
            {
                if let Some(name) = name {
                    chapter.name.clone_from(name);
                }
            }

            // Cut short, or a damaged cell: some of its content is missing.
            let cut = dvd_title.truncated || dvd_title.has_inverted_cell();
            complete &= !cut;
            let playback = dvd_info.title_playback.get(&key);
            let one_sequential_pgc = playback.is_some_and(|t| t & ifo::TT_MULTI_OR_RANDOM_PGC == 0);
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
            let mut selection_evidence = TitleSelectionEvidence {
                unlisted,
                ..Default::default()
            };
            // Random, shuffle, chained, multi-PGC, branching, button-jumping,
            // cut and guessed titles do not play just these cells in this order.
            if dvd_title.sequential
                && dvd_title.mapped
                && dvd_title.pgcs == 1
                && one_sequential_pgc
                && !buttons_jump
                && !cut
                && exact
            {
                selection_evidence.segments = ContentSegment::from_cell_extents(&extents);
            }
            titles.push(DiscTitle {
                selection_evidence,
                playlist: format!("VTS_{:02}_{}.VOB", ts.vts_number, title_number),
                playlist_id: title_number,
                duration_secs: dvd_title.duration_secs,
                size_bytes: extents_bytes(&extents),
                streams,
                chapters,
                extents,
                content_format: ContentFormat::DvdPs,
                ..DiscTitle::empty()
            });
        }
    }

    warn_multi_pgc_titles(&vmg_bytes, &dvd_info);
    selection_partition::annotate(
        &mut titles,
        "dvd-playall-partition-v1",
        complete,
        &reach,
        0, // Cell extents are sectors: an authored piece matches exactly.
    );
    Ok((titles, nav_feature, dvd_region(dvd_info.region_mask)))
}

// The regions that a VMG region mask allows, which are its clear bits: bit n is region n + 1. 0xFF
// leaves none at all, an empty `DiscRegion::Dvd`.
fn dvd_region(mask: u8) -> DiscRegion {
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

// An audio stream's purpose from its code extension: see `DvdAudioAttr::code_extension`.
fn audio_purpose(code_extension: u8) -> LabelPurpose {
    match code_extension {
        2 => LabelPurpose::Descriptive,
        3 | 4 => LabelPurpose::Commentary,
        _ => LabelPurpose::Normal,
    }
}

// A subpicture stream's `(forced, qualifier)` from its code extension: see
// `DvdSubtitleAttr::code_extension`. Captions of any size are what a Blu-ray calls SDH. Large,
// children's and director's subtitles have no qualifier of their own.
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
    let titles = info.title_sets.iter();
    let titles = titles.flat_map(|ts| ts.titles.iter().map(move |t| (ts.vts_number, t)));
    let split: Vec<String> = titles
        .filter(|(_, t)| t.pgcs > 1)
        .map(|(vts, t)| format!("VTS {vts} title {} ({} PGCs)", t.vts_title_num, t.pgcs))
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
        tracing::warn!(target: "titles", titles = %titles, "titles span several PGCs; only the first PGC of each is read, the rest of those titles is missing");
    } else {
        tracing::debug!(target: "titles", titles = %titles, "titles span several PGCs; only the first PGC of each is read");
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
            let theirs: HashSet<_> = (other.cells.iter())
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
        .filter(|&(i, _)| !ifo::subpicture_present(t.spst_ctl[i]))
        .filter_map(|(i, s)| Some((s, ids.iter().find_map(|ids| ids[i])?, true)))
        .collect()
}

// A title's audio tracks. Stream i plays the physical stream that the PGC's AST_CTL gives it; an
// absent one gets no track, a repeated one the first only, and when none is present each has its own
// number. Streams that only `twins` mark follow, and their PIDs are returned beside the tracks.
fn title_audio_streams(
    ts: &ifo::DvdTitleSet,
    t: &ifo::DvdTitle,
    title: u16,
    twins: &[&ifo::DvdTitle],
) -> (Vec<Stream>, Vec<u16>) {
    let declared = || ts.audio_streams.iter().enumerate();
    let marked = |t: &ifo::DvdTitle, i: usize| {
        let ctl = t.ast_ctl.get(i).copied();
        ctl.filter(|&ctl| ifo::audio_stream_number(ctl).is_some())
    };
    let any_present = declared().any(|(i, _)| marked(t, i).is_some());
    if !any_present && !ts.audio_streams.is_empty() {
        let outcome = "positional routing (codec base | position)";
        diag::dvd_ctl_none_present("ast", ts.vts_number, title, ts.audio_streams.len(), outcome);
    }
    let own = declared().zip(t.ast_ctl);
    let own = own.map(|((i, a), ctl)| (i, a, ctl, false));
    let borrowed = declared().filter_map(|(i, a)| {
        if !any_present || marked(t, i).is_some() {
            return None;
        }
        Some((i, a, twins.iter().find_map(|twin| marked(twin, i))?, true))
    });
    let mut kept: Vec<(u16, &str)> = Vec::new();
    let mut out = Vec::new();
    let mut unlisted = Vec::new();
    for (i, a, ctl, borrowed) in own.chain(borrowed) {
        let n = match ifo::audio_stream_number(ctl) {
            Some(n) => n,
            None if any_present => {
                diag::dvd_audio_route(ts.vts_number, title, i, a, ctl, None);
                continue;
            }
            None => i as u8,
        };
        // No route (an unknown coding mode): a unique placeholder PID nothing feeds.
        let pid = audio_pid(a.codec, n).unwrap_or(0xBD00 + i as u16);
        diag::dvd_audio_route(ts.vts_number, title, i, a, ctl, Some(pid));
        if let Some((_, first)) = kept.iter().find(|(p, _)| *p == pid) {
            if !borrowed {
                diag::dvd_ctl_duplicate("ast", ts.vts_number, title, pid, first, &a.language);
            }
            continue;
        }
        kept.push((pid, &a.language));
        let mut add = |pid, codec, channels, label| {
            if borrowed {
                unlisted.push(pid);
            }
            out.push(Stream::Audio(AudioStream {
                pid,
                codec,
                channels,
                language: a.language.as_str().into(),
                sample_rate: SampleRate::from_hz(a.sample_rate),
                secondary: false,
                purpose: audio_purpose(a.code_extension),
                label,
            }));
        };
        let channels = AudioChannels::from_count(a.channels);
        add(pid, a.codec, channels, Default::default());
        // The extension stream is a track of its own, right after its base.
        if a.mpeg_ext
            && let Some(pid) = dvd_mpeg_audio_extension_pid(0xD0 | n)
        {
            let label = MP2_EXTENSION_LABEL.into();
            add(pid, Codec::Mp2, AudioChannels::Unknown, label);
        }
    }
    (out, unlisted)
}

#[cfg(test)]
#[path = "dvd_tests.rs"]
mod tests;
