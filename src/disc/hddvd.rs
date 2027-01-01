//! HD-DVD title scanning — `HVDVD_TS/` Enhanced-VOB (`.evo`) enumeration, a **tree-level peer**
//! of DVD/Blu-ray with its own scanner (this file), a peer to [`Disc::scan_bluray_titles`].
//! Title composition is authoritative, from the highest-numbered `ADV_OBJ/VPLST<n>.XPL`, the
//! Advanced-Content playlist (parsed with `roxmltree` into one [`DiscTitle`] per `<Title>`,
//! clips named by their `.MAP` sidecar and read as the `.EVO` of the same stem, no `.MAP` file
//! being read, container [`ContentFormat::MpegPs`]); falls back to the `HVA*.VTI` clip-name
//! heuristic when no playlist parses.

use super::*;
use crate::consts::pes_stream_id::PRIVATE_STREAM_1;
use crate::keys::evidence::fatal_read_of;
use crate::mux::ps::{EXTENDED_STREAM_ID, PsDemuxer, dvd_audio_pid, hddvd_extended_pid};
use crate::sector::SectorSource;
use crate::udf;
use std::collections::BTreeMap;

/// Clip stream-file extension in the HD-DVD `HVDVD_TS/` tree. HD-DVD is a
/// separate tree from BD, so this is a separate constant — deliberately NOT an
/// entry in [`super::bluray`]'s BD-tree `CLIP_STREAM_EXTS`.
const HDDVD_CLIP_EXT: &str = ".evo";

/// Sectors of an `.evo` clip head to demux when probing its elementary streams
/// (~16 MiB). Enough to see the opening video access unit (SPS) plus every
/// interleaved audio sub-stream, without imaging the whole multi-GiB clip.
const EVO_PROBE_SECTORS: u32 = 8192;

/// Cap on the elementary-stream sample retained per stream while probing — a
/// video SPS / audio syncword lands well inside the first few KiB, so 128 KiB
/// is generous while bounding probe memory.
const EVO_ES_SAMPLE_CAP: usize = 128 * 1024;

/// HD-DVD Advanced VTS information file magic (`HVDVD_TS/HVA00001.VTI`). The VTI
/// is the Advanced Content's DVD-IFO analogue: it holds a fixed-stride clip table
/// naming every `.evo` in authored order.
const HDDVD_VTI_MAGIC: &[u8] = b"ADVANCED-VTS";

/// Byte stride between clip-table entries in the VTI. Each entry holds a
/// NUL-terminated `<name>.EVO` at a constant sub-offset, so every clip name
/// shares one residue modulo this stride — the signal used to isolate the table.
const VTI_CLIP_ENTRY_STRIDE: usize = 0x140;

/// Cap on clip-name hits collected from a VTI. A real clip table holds a few
/// dozen entries; this bounds the scan so a crafted VTI packed with millions of
/// `.EVO` tokens (up to the 64 MiB UDF read cap) can't burn CPU/memory.
const MAX_VTI_HITS: usize = 8192;

// Windows sampled per EVO, sectors per window, and EVOs sampled when judging whether an
// HD DVD's content is scrambled.
const SCRAMBLE_SAMPLE_WINDOWS: u64 = 2;
const SCRAMBLE_SAMPLE_SECTORS: u32 = 32;
const SCRAMBLE_SAMPLE_EVOS: usize = 3;
// More windows of an EVO tried when those sampled first hold only zeros: its head, then each
// 17th of it.
const SCRAMBLE_BLANK_WINDOWS: u64 = 16;
// Windows of the largest EVO tried when those sampled first did not read.
const SCRAMBLE_UNREAD_WINDOWS: u64 = 5;
// The gaps between EVOs sampled, and the shortest worth it.
const SCRAMBLE_SAMPLE_GAPS: usize = 3;
const SCRAMBLE_MIN_GAP: u32 = 45;

// What one sample window of an EVO held.
#[derive(Clone, Copy, PartialEq)]
enum SampleHeld {
    Scrambled,
    Clear,
    // Zeros, or nothing served: lost sectors of an image say nothing about the packs.
    Blank,
    Unread,
    // The EVO's extents could not be read.
    Unlocated,
}

// Reads the window at sector `off` of the file that `exts` lays out.
fn sample_window(
    reader: &mut dyn SectorSource,
    exts: &[(u32, u32)],
    mut off: u64,
) -> Result<SampleHeld> {
    let Some(&(lba, left)) = exts.iter().find(|e| {
        let hit = off < u64::from(e.1);
        if !hit {
            off -= u64::from(e.1);
        }
        hit
    }) else {
        return Ok(SampleHeld::Unread);
    };
    let n = (u64::from(left) - off).min(u64::from(SCRAMBLE_SAMPLE_SECTORS)) as u32;
    let mut buf = vec![0u8; n as usize * crate::consts::SECTOR_BYTES];
    let got = match reader.read_sectors(lba + off as u32, n as u16, &mut buf, false) {
        Ok(got) => got,
        Err(e) if fatal_read_of(reader, &e) => return Err(e),
        Err(_) => return Ok(SampleHeld::Unread),
    };
    let served = &buf[..got.min(buf.len())];
    let pack_scrambled = |p: &[u8; crate::consts::SECTOR_BYTES]| {
        crate::aacs::hddvd::classify(p) == crate::aacs::hddvd::PackKind::Scrambled
    };
    let packs = served.as_chunks::<{ crate::consts::SECTOR_BYTES }>().0;
    Ok(if packs.iter().any(pack_scrambled) {
        SampleHeld::Scrambled
    } else if served.iter().all(|&b| b == 0) {
        SampleHeld::Blank
    } else {
        SampleHeld::Clear
    })
}

// What the sample windows of one EVO held: its head alone unless `sampled`. The `largest` gets
// further windows when none of its first ones read.
fn sample_evo(
    reader: &mut dyn SectorSource,
    udf_fs: &udf::UdfFs,
    evo: &udf::DirEntry,
    sampled: bool,
    largest: bool,
) -> Result<SampleHeld> {
    let exts = match udf_fs.entry_extents(reader, evo, &evo.name) {
        Ok(exts) => exts,
        Err(e) if fatal_read_of(reader, &e) => return Err(e),
        Err(_) => return Ok(SampleHeld::Unlocated),
    };
    let total: u64 = exts.iter().map(|e| u64::from(e.1)).sum();
    if total == 0 {
        return Ok(SampleHeld::Unlocated);
    }
    let (mut clear, mut blank) = (false, false);
    let thirds = (1..=SCRAMBLE_SAMPLE_WINDOWS).map(|w| total * w / (SCRAMBLE_SAMPLE_WINDOWS + 1));
    let first: Vec<u64> = if sampled { thirds.collect() } else { vec![0] };
    for off in first {
        match sample_window(reader, &exts, off)? {
            SampleHeld::Scrambled => return Ok(SampleHeld::Scrambled),
            SampleHeld::Clear => clear = true,
            SampleHeld::Blank => blank = true,
            SampleHeld::Unread | SampleHeld::Unlocated => {}
        }
    }
    // Only blanks call for many more: unreadable windows alone cost a live disc little extra.
    if sampled && blank && !clear {
        for w in 0..=SCRAMBLE_BLANK_WINDOWS {
            let off = total * w / (SCRAMBLE_BLANK_WINDOWS + 1);
            match sample_window(reader, &exts, off)? {
                SampleHeld::Scrambled => return Ok(SampleHeld::Scrambled),
                SampleHeld::Clear => {
                    clear = true;
                    break;
                }
                SampleHeld::Blank | SampleHeld::Unread | SampleHeld::Unlocated => {}
            }
        }
    } else if largest && !blank && !clear {
        for w in 0..SCRAMBLE_UNREAD_WINDOWS {
            let off = total * w / SCRAMBLE_UNREAD_WINDOWS;
            match sample_window(reader, &exts, off)? {
                SampleHeld::Scrambled => return Ok(SampleHeld::Scrambled),
                SampleHeld::Clear => {
                    clear = true;
                    break;
                }
                SampleHeld::Blank => {
                    blank = true;
                    break;
                }
                SampleHeld::Unread | SampleHeld::Unlocated => {}
            }
        }
    }
    Ok(if clear {
        SampleHeld::Clear
    } else if blank {
        SampleHeld::Blank
    } else {
        SampleHeld::Unread
    })
}

// Scrambled packs in the sectors no EVO of `evos` owns, where a feature the list lost or cannot
// place lies: the longest gaps are sampled. `None`: nothing there held content.
fn unlisted_packs(
    reader: &mut dyn SectorSource,
    udf_fs: &udf::UdfFs,
    evos: &[&udf::DirEntry],
    capacity: u32,
) -> Result<Option<bool>> {
    let start = udf_fs.partition_start();
    if capacity <= start {
        return Ok(None);
    }
    let mut owned: Vec<(u32, u32)> = Vec::new();
    for evo in evos.iter().take(MAX_HDDVD_CLIPS) {
        if owned.len() >= MAX_HDDVD_EXTENTS {
            break;
        }
        let extents = match udf_fs.extents_abs_at(reader, evo.meta_lba) {
            Ok(extents) => extents,
            Err(e) if fatal_read_of(reader, &e) => return Err(e),
            Err(_) => continue,
        };
        let room = MAX_HDDVD_EXTENTS - owned.len();
        let recorded = extents.iter().filter(|e| e.recorded).take(room);
        owned.extend(recorded.map(|e| (e.lba, e.len.div_ceil(2048))));
    }
    let keyed: Vec<(u32, u32)> = crate::whole_disc::merge_ranges(owned)
        .into_iter()
        .map(|(s, n)| (s, s.saturating_add(n)))
        .collect();
    let mut gaps = crate::whole_disc::subtract_ranges(&[(start, capacity - start)], &keyed);
    gaps.retain(|&(s, e)| e - s >= SCRAMBLE_MIN_GAP);
    gaps.sort_by_key(|&(s, e)| std::cmp::Reverse(e - s));
    let mut seen = None;
    for &(s, e) in gaps.iter().take(SCRAMBLE_SAMPLE_GAPS) {
        match crate::session::judge_run(reader, (s, e - s), ContentFormat::MpegPs, None)? {
            Some(true) => return Ok(Some(true)),
            Some(false) => seen = Some(false),
            None => {}
        }
    }
    Ok(seen)
}

/// Whether an HD DVD's EVOs are AACS-scrambled, judged per pack (`[HD]` §4.3.2:
/// `PES_scrambling_control` is `01` on an encrypted pack). A rip keeps a renamed AACS
/// directory (`ANY!`, `AAC!`) over clear EVOs, so the directory alone proves nothing.
/// Samples windows of the largest EVOs; `None` when no window held data. `capacity` 0 is
/// unknown. `Err` for a Stop or a dead bus: the samples left would judge the wrong evidence.
pub(crate) fn hddvd_content_scrambled(
    reader: &mut dyn SectorSource,
    udf_fs: &udf::UdfFs,
    capacity: u32,
) -> Result<Option<bool>> {
    let Some(dir) = udf_fs.find_dir("/HVDVD_TS") else {
        return Ok(None);
    };
    let mut evos: Vec<&udf::DirEntry> = dir
        .entries
        .iter()
        .filter(|e| !e.is_dir && e.name.to_ascii_lowercase().ends_with(HDDVD_CLIP_EXT))
        .collect();
    evos.sort_by_key(|e| std::cmp::Reverse(e.size));
    let mut read_any = false;
    let mut blank = false;
    // The largest EVO's listed size, and what its windows held.
    let mut top = (0u64, SampleHeld::Unlocated);
    for (rank, evo) in evos.iter().enumerate() {
        let sampled = rank < SCRAMBLE_SAMPLE_EVOS;
        // Past the largest, EVOs are tried by their head, only while all held blanks, and no more
        // of them than a scan resolves.
        if !sampled && (read_any || !blank || rank >= MAX_HDDVD_CLIPS) {
            break;
        }
        let held = sample_evo(reader, udf_fs, evo, sampled, rank == 0)?;
        if held == SampleHeld::Scrambled {
            return Ok(Some(true));
        }
        read_any |= held == SampleHeld::Clear;
        blank |= held == SampleHeld::Blank;
        if rank == 0 {
            top = (evo.size, held);
        }
    }
    if !read_any {
        if blank {
            tracing::warn!(
                target: "freemkv::disc",
                "every sampled EVO window is blank: taking the AACS folder's word"
            );
        }
        return Ok(None);
    }
    // An EVO listed without a size may be the feature with a damaged File Entry: the others then
    // do not show that the disc is clear. One whose size reads now is sampled as any other.
    let mut late = Vec::new();
    for &evo in evos.iter().filter(|e| e.size == 0) {
        match udf_fs.file_size_at(reader, evo.meta_lba) {
            Ok(0) => {}
            Ok(size) => late.push((size, evo)),
            Err(e) if fatal_read_of(reader, &e) => return Err(e),
            Err(_) => {
                tracing::warn!(
                    target: "freemkv::disc",
                    file = ?evo.name,
                    "an EVO's File Entry cannot be read: taking the AACS folder's word"
                );
                return Ok(None);
            }
        }
    }
    late.sort_by_key(|l| std::cmp::Reverse(l.0));
    for (size, evo) in late.into_iter().take(SCRAMBLE_SAMPLE_EVOS) {
        let held = sample_evo(reader, udf_fs, evo, true, size > top.0)?;
        if held == SampleHeld::Scrambled {
            return Ok(Some(true));
        }
        if size > top.0 {
            top = (size, held);
        }
    }
    if (top.1 == SampleHeld::Unlocated || udf_fs.cut_short(dir).is_some())
        && unlisted_packs(reader, udf_fs, &evos, capacity)? == Some(true)
    {
        return Ok(Some(true));
    }
    match top.1 {
        SampleHeld::Unread => tracing::warn!(
            target: "freemkv::disc",
            "no window of the largest EVO can be read; the smaller ones speak for it"
        ),
        SampleHeld::Blank | SampleHeld::Unlocated => tracing::warn!(
            target: "freemkv::disc",
            "taking the EVOs as clear, but no window of the largest one held data"
        ),
        SampleHeld::Clear | SampleHeld::Scrambled => {}
    }
    Ok(Some(false))
}

// Parses the ADVANCED-VTS VTI clip-name table (authored order): collects every NUL-terminated
// `*.EVO` name and keeps the largest group sharing one residue mod the stride (the clip table).
fn parse_vti_clip_order(vti: &[u8]) -> Vec<String> {
    if !vti.starts_with(HDDVD_VTI_MAGIC) {
        return Vec::new();
    }
    let is_name_byte = |b: u8| b.is_ascii_graphic();
    // Bucket hits by residue-mod-stride in a SINGLE pass — the clip table shares
    // one residue, so the largest bucket is it (avoids an O(stride*hits) rescan).
    let mut buckets: std::collections::HashMap<usize, Vec<(usize, String)>> =
        std::collections::HashMap::new();
    let mut count = 0usize;
    let mut i = 0usize;
    while i < vti.len() && count < MAX_VTI_HITS {
        if !is_name_byte(vti[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < vti.len() && is_name_byte(vti[i]) {
            i += 1;
        }
        let name = &vti[start..i];
        let nul_terminated = i < vti.len() && vti[i] == 0;
        if nul_terminated && name.len() >= 5 && name[name.len() - 4..].eq_ignore_ascii_case(b".EVO")
        {
            buckets
                .entry(start % VTI_CLIP_ENTRY_STRIDE)
                .or_default()
                .push((start, String::from_utf8_lossy(name).into_owned()));
            count += 1;
        }
    }
    // Pick the largest residue bucket (the clip table). On a size tie, break by the
    // bucket's smallest offset, since `HashMap` iteration order is randomized and
    // `max_by_key` alone could pick a different bucket run-to-run on identical bytes.
    let Some(mut best) = buckets
        .into_values()
        .max_by_key(|g| (g.len(), std::cmp::Reverse(g.iter().map(|(o, _)| *o).min())))
    else {
        return Vec::new();
    };
    best.sort_by_key(|(o, _)| *o);
    best.into_iter().map(|(_, n)| n).collect()
}

// Whether a clip is a part of the split feature (case-insensitive): a name beginning `feature`
// (`FEATURE_1`/`_2`, `feature_Divide`) but not `featurette`, or a primary-EVOB part `PEVOB_<n>`.
fn is_feature_clip(name: &str) -> bool {
    let base = name.rsplit_once('.').map(|(b, _)| b).unwrap_or(name);
    let lower = base.to_ascii_lowercase();
    lower
        .strip_prefix("feature")
        .is_some_and(|rest| !rest.starts_with("tte"))
        || lower
            .strip_prefix("pevob_")
            .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

// Codes in a row, each one up, that only MPEG-2 slices make (`01`..`AF`, one per macroblock row).
const SLICE_RUN: u32 = 6;

// Sniffs a video codec from an MPEG-PS video ES sample by start code: MPEG-2 (`B3`, or a run of
// slices), VC-1 (`0F` with another VC-1 code after it; in MPEG-2 `0F` is slice row 15), or H.264
// (an SPS NAL, type 7).
fn sniff_video_codec(es: &[u8]) -> Option<Codec> {
    let mut saw_h264_sps = false;
    let (mut before, mut last): (Option<u8>, Option<u8>) = (None, None);
    let mut run = 1u32;
    let mut i = 0usize;
    while i + 4 <= es.len() {
        if es[i..i + 3] != [0x00, 0x00, 0x01] {
            i += 1;
            continue;
        }
        let code = es[i + 3];
        match (last, code) {
            (_, 0xB3) => return Some(Codec::Mpeg2),
            (Some(0x0F), 0x0A..=0x0E | 0x1B..=0x1F) => return Some(Codec::Vc1),
            _ => {}
        }
        // H.264 SPS: nal_ref_idc (bits 6-5) masked off, forbidden_zero_bit kept.
        saw_h264_sps |= (code & 0x9F) == 0x07;
        // A row may be cut into several slices: an equal code neither adds nor resets.
        run = match last {
            Some(l) if l == code => run,
            Some(l) if code <= 0xAF && l.checked_add(1) == Some(code) => run + 1,
            _ => 1,
        };
        if run >= SLICE_RUN {
            return Some(Codec::Mpeg2);
        }
        (before, last) = (last, Some(code));
        // Past the whole marker, so its code byte is not read as the start of another.
        i += 4;
    }
    if saw_h264_sps {
        return Some(Codec::H264);
    }
    // A sequence header that ends the sample; after `0E` or `0F` it is a slice.
    (last == Some(0x0F) && !matches!(before, Some(0x0E | 0x0F))).then_some(Codec::Vc1)
}

// Sniffs a `private_stream_1` sub-stream sample for the DD+ (E-AC-3) `0x0B77`
// syncword — the only audio codec recognized today (real HD-DVD titles use
// sub-ids `0xC0..=0xC7`). `None` on no match, so the caller drops the stream.
fn sniff_audio_codec(es: &[u8]) -> Option<Codec> {
    let has_sync = es.windows(2).any(|w| w[0] == 0x0B && w[1] == 0x77);
    has_sync.then_some(Codec::Ac3Plus)
}

// Samples an `.evo` clip head: its main video (the stream with the most data of a known codec) and
// each DD+ audio sub-stream, codecs sniffed from the ES bytes; the rest is logged. Empty when
// nothing is recognized; `Err` for a Stop, a gone source or a dead bus.
fn probe_evo_streams(
    reader: &mut dyn SectorSource,
    extents: &[Extent],
    halt: Option<&crate::halt::Halt>,
) -> Result<Vec<Stream>> {
    let mut demux = PsDemuxer::new();
    // PID -> sample of each video stream; the title lists one, under its own stream_id (or
    // `0xFD00 | stream_id_extension`), and the mux routes by that PID.
    let mut videos: BTreeMap<u16, VideoSample> = BTreeMap::new();
    // sub_id -> ES sample, ordered so audio tracks surface in sub-id order.
    let mut audio: BTreeMap<u8, Vec<u8>> = BTreeMap::new();

    let mut unlisted = std::collections::BTreeSet::new();
    let mut faults = 0u32;
    let mut remaining = EVO_PROBE_SECTORS;
    let mut buf = vec![0u8; 512 * crate::consts::SECTOR_BYTES];
    'outer: for ext in extents {
        let mut lba = ext.start_lba;
        let mut left = ext.sector_count;
        while left > 0 && remaining > 0 {
            // 1 MiB chunks (512 sectors). Poll every chunk, not just per-clip:
            // a 16 MiB probe can sit in the drive's retry path on marginal
            // media, and per-clip granularity alone would leave a Stop waiting.
            if halt.is_some_and(|h| h.is_cancelled()) {
                return Err(crate::error::Error::Halted);
            }
            let n = left.min(remaining).min(512) as u16;
            let chunk = &mut buf[..n as usize * crate::consts::SECTOR_BYTES];
            // A read that gives no whole sector is a failed one.
            let read = match reader.read_sectors(lba, n, chunk, false) {
                Ok(got) if got < crate::consts::SECTOR_BYTES => {
                    Err(crate::error::Error::DiscRead {
                        sector: u64::from(lba),
                        status: None,
                        sense: None,
                    })
                }
                read => read,
            };
            let step = match read {
                Ok(got) => {
                    let served = got.min(chunk.len()) / crate::consts::SECTOR_BYTES;
                    let pkts = demux.feed(&chunk[..served * crate::consts::SECTOR_BYTES]);
                    sample_packets(pkts, &mut videos, &mut audio, &mut unlisted, faults > 0);
                    served as u32
                }
                // A Stop or a dead bus surfaces HERE. Swallowing it like other read errors
                // would report an un-probed clip as probed.
                Err(e) if fatal_read_of(reader, &e) => return Err(e),
                Err(e) => {
                    tracing::warn!(
                        target: "freemkv::disc",
                        lba,
                        code = e.code(),
                        "evo probe read failed; stepping over it, tracks may be missing"
                    );
                    // The bytes on either side are not contiguous: end the open packet.
                    let pkts = std::mem::take(&mut demux).flush();
                    sample_packets(pkts, &mut videos, &mut audio, &mut unlisted, faults > 0);
                    faults += 1;
                    // What follows does not join on to the samples either.
                    for v in videos.values_mut().filter(|v| v.codec.is_none()) {
                        v.codec = sniff_video_codec(&v.es);
                        if v.codec.is_none() {
                            v.es.clear();
                        }
                    }
                    if faults >= MAX_PROBE_FAULTS {
                        break 'outer;
                    }
                    u32::from(n)
                }
            };
            lba += step;
            left -= step;
            remaining -= step;
        }
    }
    let pkts = demux.flush();
    sample_packets(pkts, &mut videos, &mut audio, &mut unlisted, faults > 0);

    for v in videos.values_mut() {
        v.codec = v.codec.or_else(|| sniff_video_codec(&v.es));
    }
    // The main video is the stream with the most data whose codec is known; on a tie, the
    // lowest id.
    let main = videos
        .iter()
        .filter_map(|(&pid, v)| Some((v.bytes, std::cmp::Reverse(pid), v.codec?)))
        .max_by_key(|&(bytes, pid, _)| (bytes, pid))
        .map(|(_, pid, codec)| (pid.0, codec));
    for &pid in videos
        .keys()
        .filter(|&&pid| main.is_none_or(|(m, _)| m != pid))
    {
        let [high, low] = pid.to_be_bytes();
        unlisted.insert(if high == 0 { (low, 0) } else { (high, low) });
    }

    let mut streams = Vec::new();
    // Only emit video once the codec is actually identified from the sampled
    // head; guessing would tag a VC-1 (or still-encrypted) clip wrong and feed
    // it the wrong parser. A real clear clip always carries its header early.
    if let Some((pid, codec)) = main {
        streams.push(Stream::Video(VideoStream {
            pid,
            codec,
            // HD-DVD is HD (1080). The muxer reads the true coded dimensions
            // from the H.264/VC-1 bitstream; this is a coarse default only.
            resolution: Resolution::R1080p,
            frame_rate: FrameRate::F23_976,
            hdr: HdrFormat::Sdr,
            color_space: ColorSpace::Bt709,
            display_aspect: None,
            secondary: false,
            label: Default::default(),
            measured_cicp: None,
        }));
    }
    for (sub, sample) in &audio {
        let Some(codec) = sniff_audio_codec(sample) else {
            unlisted.insert((PRIVATE_STREAM_1, *sub));
            continue;
        };
        let Some(pid) = dvd_audio_pid(*sub) else {
            continue;
        };
        streams.push(Stream::Audio(AudioStream {
            pid,
            codec,
            // DD+ main tracks are 5.1; E-AC-3 channel counts are not decoded at
            // scan time, so this is a default (a 2.0 track is over-stated as
            // 5.1 in the header — the compressed audio itself is unaffected).
            channels: AudioChannels::Surround51,
            language: Default::default(),
            sample_rate: SampleRate::S48,
            secondary: false,
            purpose: crate::disc::LabelPurpose::Normal,
            label: Default::default(),
        }));
    }
    if !unlisted.is_empty() {
        let ids: Vec<String> = unlisted
            .iter()
            .map(|(id, sub)| format!("{id:02x}:{sub:02x}"))
            .collect();
        tracing::warn!(
            target: "freemkv::disc",
            lba = extents.first().map(|e| e.start_lba),
            streams = %ids.join(" "),
            "sub-streams not recognised: not listed, and missing from the output"
        );
    }
    Ok(streams)
}

// The private_stream_1 sub-ids of HD DVD's DD+ tracks.
const DD_PLUS_SUB_IDS: std::ops::RangeInclusive<u8> = 0xC0..=0xC7;

// The VC-1 main and sub video extensions of the extended stream id.
const VC1_STREAM_ID_EXT: u8 = 0x55;
const VC1_SUB_VIDEO_EXT: u8 = 0x56;

// Samples each packet. `after_fault`: a read failed before them, so a full sample with no codec
// header is started again.
fn sample_packets(
    pkts: Vec<crate::mux::ps::PsPacket>,
    videos: &mut BTreeMap<u16, VideoSample>,
    audio: &mut BTreeMap<u8, Vec<u8>>,
    unlisted: &mut std::collections::BTreeSet<(u8, u8)>,
    after_fault: bool,
) {
    for pkt in pkts {
        collect_es(&pkt, videos, audio);
        note_unlisted(&pkt, unlisted);
        if after_fault && let Some(v) = video_key(&pkt).and_then(|p| videos.get_mut(&p)) {
            resample(v);
        }
    }
}

// Records a sub-stream the probe lists no track for: a private_stream_1 sub-picture, or audio
// id outside the DD+ ids, or an extended stream that is neither the main nor the sub video.
fn note_unlisted(
    pkt: &crate::mux::ps::PsPacket,
    unlisted: &mut std::collections::BTreeSet<(u8, u8)>,
) {
    let Some(sub) = pkt.sub_stream_id else { return };
    let missed = match pkt.stream_id {
        PRIVATE_STREAM_1 => {
            matches!(sub, 0x20..=0x3F | 0x80..=0xCF) && !DD_PLUS_SUB_IDS.contains(&sub)
        }
        EXTENDED_STREAM_ID => !matches!(sub, VC1_STREAM_ID_EXT | VC1_SUB_VIDEO_EXT),
        _ => false,
    };
    if missed {
        unlisted.insert((pkt.stream_id, sub));
    }
}

// What the probe keeps of one video stream.
#[derive(Default)]
struct VideoSample {
    // At most EVO_ES_SAMPLE_CAP bytes and one packet.
    es: Vec<u8>,
    // All its bytes in the probe, those past the sample too.
    bytes: u64,
    codec: Option<Codec>,
}

// The PID a video packet's stream is listed under: a plain one's own stream_id, or `0xFD55` for
// main-video VC-1 on the extended stream id. Ext `0x56`, the VC-1 sub-video, is not sampled;
// TrueHD rides private_stream_1, never `0xFD`.
fn video_key(pkt: &crate::mux::ps::PsPacket) -> Option<u16> {
    use crate::consts::pes_stream_id::{VIDEO, VIDEO_MAX};
    match (pkt.stream_id, pkt.sub_stream_id) {
        (id @ VIDEO..=VIDEO_MAX, _) => Some(u16::from(id)),
        (EXTENDED_STREAM_ID, Some(VC1_STREAM_ID_EXT)) => {
            Some(hddvd_extended_pid(VC1_STREAM_ID_EXT))
        }
        _ => None,
    }
}

/// Accumulate a demuxed PES packet's elementary-stream bytes into its video stream's or its
/// audio sub-id's sample (each bounded by [`EVO_ES_SAMPLE_CAP`]).
fn collect_es(
    pkt: &crate::mux::ps::PsPacket,
    videos: &mut BTreeMap<u16, VideoSample>,
    audio: &mut BTreeMap<u8, Vec<u8>>,
) {
    if let Some(pid) = video_key(pkt) {
        let video = videos.entry(pid).or_default();
        video.bytes += pkt.data.len() as u64;
        if video.es.len() < EVO_ES_SAMPLE_CAP {
            video.es.extend_from_slice(&pkt.data);
        }
    } else if pkt.stream_id == PRIVATE_STREAM_1
        && let Some(sub) = pkt.sub_stream_id
        && DD_PLUS_SUB_IDS.contains(&sub)
    {
        let slot = audio.entry(sub).or_default();
        if slot.len() < EVO_ES_SAMPLE_CAP {
            slot.extend_from_slice(&pkt.data);
        }
    }
}

// After a read fault a sample can start mid-GOP: a full one with no codec header is dropped for
// the next, its last 3 bytes apart, since a start code can span packets.
fn resample(video: &mut VideoSample) {
    if video.codec.is_some() || video.es.len() < EVO_ES_SAMPLE_CAP {
        return;
    }
    video.codec = sniff_video_codec(&video.es);
    if video.codec.is_none() {
        video.es.drain(..video.es.len() - 3);
    }
}

// ─── Advanced-Content playlist (XPL) ───
// `ADV_OBJ/VPLST<n>.XPL` (see `playlist_name`) is the real player playlist: `<Title>`s naming clips
// in order with in/out points, duration, name, chapters — parsed as real XML.

/// One clip reference inside an XPL `<Title>`: the resolved `.evo` name (lower
/// case) and the clip's placement on the title timeline, in seconds.
struct XplClip {
    evo: String,
    begin_secs: f64,
    end_secs: f64,
    /// `clipTimeBegin`: where the clip's own media starts, in seconds.
    clip_begin_secs: Option<f64>,
}

/// One `<Title>` from the XPL: number, display name, total duration, its clips
/// in playback order, and chapter start times (seconds).
struct XplTitle {
    number: u16,
    name: String,
    duration_secs: f64,
    clips: Vec<XplClip>,
    chapters: Vec<f64>,
    /// Every clip element was kept whole: none past the per-title cap, naming no `.evo`
    /// or lacking a title time.
    complete: bool,
}

/// Parse an `HH:MM:SS:FF` (or `MM:SS:FF`) title timecode, `FF` in `time_base`
/// frames/sec (the `<TitleSet timeBase>`), into seconds. `None` on a malformed field.
/// A 60fps timeBase is scaled by 1001/1000: measured, not from a spec (a real disc's
/// second feature clip starts at 2951.604 s where 60 exact puts it at 2948.667 s).
/// Other timeBases (24/30/50) are unverified on real media and taken at face value.
fn parse_timecode(s: &str, time_base: u32) -> Option<f64> {
    let n: Vec<u32> = s
        .split(':')
        .map(|p| p.trim().parse::<u32>())
        .collect::<std::result::Result<Vec<u32>, _>>()
        .ok()?;
    let tb = time_base.max(1) as f64;
    let (h, m, sec, f) = match n.as_slice() {
        [h, m, s, f] => (*h, *m, *s, *f),
        [m, s, f] => (0, *m, *s, *f),
        _ => return None,
    };
    let nominal = h as f64 * 3600.0 + m as f64 * 60.0 + sec as f64 + f as f64 / tb;
    Some(if time_base == 60 {
        nominal * 1.001
    } else {
        nominal
    })
}

/// `timeBase="60fps"` → 60. Defaults to 60 when unparseable.
fn parse_frame_rate(s: &str) -> u32 {
    let digits: String = s.chars().take_while(|c| c.is_ascii_digit()).collect();
    digits.parse().unwrap_or(60)
}

/// `<PrimaryAudioVideoClip src="file:///.../FEATURE_1.MAP">` → `feature_1.evo`:
/// take the basename, drop the extension, normalise to a lower-case `.evo` name
/// (the playlist references the `.MAP` sidecar; the A/V is the same-stem `.EVO`).
fn evo_from_src(src: &str) -> Option<String> {
    let base = src.rsplit(['/', '\\']).next().unwrap_or(src);
    let stem = base.rsplit_once('.').map(|(s, _)| s).unwrap_or(base);
    if stem.is_empty() {
        return None;
    }
    Some(format!("{}.evo", stem.to_ascii_lowercase()))
}

// Max XPL element nesting depth. A real playlist is ~6 deep; 32 gives a
// 5x margin for extra wrapper layers while staying trivially stack-safe.
const MAX_XPL_DEPTH: usize = 32;
// Most attributes on one XPL element, and namespace declarations in the whole file: the parser
// compares each with all before it. A real playlist has about ten and one.
const MAX_XPL_ATTRS_PER_TAG: usize = 256;
const MAX_XPL_NAMESPACES: usize = 256;

// Amplification bounds: cap declared titles/clips/chapters against a crafted playlist turning a
// small file into huge probe/memory cost.
const MAX_XPL_TITLES: usize = 512;

// Max XPL file size. A real playlist is KBs; 1 MiB bounds the DOM roxmltree builds from
// disc-supplied XML.
const MAX_XPL_BYTES: usize = 1024 * 1024;

// Max `.evo` clips resolved per scan (each costs an ICB read and a probe).
const MAX_HDDVD_CLIPS: usize = 512;

const MAX_XPL_CLIPS_PER_TITLE: usize = 256;

const MAX_XPL_CHAPTERS_PER_TITLE: usize = 1024;

// Unreadable chunks an EVO probe steps over before it gives up: each can cost a drive timeout.
const MAX_PROBE_FAULTS: u32 = 3;

// Most extents held over all clips, and again over all titles, of one scan.
const MAX_HDDVD_EXTENTS: usize = if cfg!(test) { 1 << 12 } else { 1 << 22 };

// Memoized `probe_evo_streams`, keyed on the resolved extent list so repeat probes of the same
// physical clip (via different names/titles) are one read.
#[derive(Default)]
struct EvoProbeCache {
    seen: std::collections::HashMap<Vec<(u32, u32)>, Vec<Stream>>,
}

impl EvoProbeCache {
    /// Streams for `extents` — probed on first sight, replayed from the memo
    /// afterwards.
    fn streams(
        &mut self,
        reader: &mut dyn SectorSource,
        extents: &[Extent],
        halt: Option<&crate::halt::Halt>,
    ) -> Result<Vec<Stream>> {
        // Key on the head the probe actually reads (first EVO_PROBE_SECTORS), so
        // titles sharing a head clip but differing later share one probe.
        let mut budget = EVO_PROBE_SECTORS;
        let mut key: Vec<(u32, u32)> = Vec::new();
        for e in extents {
            if budget == 0 {
                break;
            }
            let n = e.sector_count.min(budget);
            key.push((e.start_lba, n));
            budget -= n;
        }
        if let Some(hit) = self.seen.get(&key) {
            return Ok(hit.clone());
        }
        // A cancelled probe is not memoised: it never established what the
        // clip holds, so replaying it for the next title that shares these
        // extents would spread one Stop into a disc-wide "no streams" verdict.
        let streams = probe_evo_streams(reader, extents, halt)?;
        self.seen.insert(key, streams.clone());
        Ok(streams)
    }
}

// Rejects XML the recursive-descent parser cannot take safely: nesting past MAX_XPL_DEPTH can
// overflow the stack, which no Err or catch_unwind contains, and its attribute and namespace
// checks take quadratic time.
fn xpl_within_limits(text: &str) -> bool {
    let b = text.as_bytes();
    let mut i = 0usize;
    let mut depth = 0usize;
    let mut namespaces = 0usize;
    // Index just past `needle`, or the end of input when unterminated.
    let after = |from: usize, needle: &[u8]| -> usize {
        b[from..]
            .windows(needle.len())
            .position(|w| w == needle)
            .map_or(b.len(), |p| from + p + needle.len())
    };
    while i < b.len() {
        if b[i] != b'<' {
            i += 1;
            continue;
        }
        match b.get(i + 1) {
            Some(b'/') => {
                depth = depth.saturating_sub(1);
                i = after(i, b">");
            }
            Some(b'?') => i = after(i + 2, b"?>"),
            Some(b'!') if b[i..].starts_with(b"<!--") => i = after(i + 4, b"-->"),
            Some(b'!') if b[i..].starts_with(b"<![CDATA[") => i = after(i + 9, b"]]>"),
            // `<!DOCTYPE …>` and friends. An internal subset is not tracked;
            // `allow_dtd` is off by default, so such a document is rejected by
            // the parser anyway.
            Some(b'!') => i = after(i, b">"),
            _ => {
                // Element start tag: walk to its `>`, ignoring `>` inside
                // quoted attribute values, and note whether it self-closes.
                let mut j = i + 1;
                let mut quote = 0u8;
                let mut attrs = 0usize;
                let mut prev = 0u8;
                while j < b.len() {
                    let c = b[j];
                    if quote != 0 {
                        if c == quote {
                            quote = 0;
                        }
                    } else if c == b'"' || c == b'\'' {
                        quote = c;
                    } else if c == b'>' {
                        break;
                    } else if c == b'=' {
                        attrs += 1;
                    } else if b[j..].starts_with(b"xmlns") {
                        namespaces += 1;
                    }
                    prev = c;
                    j += 1;
                }
                if attrs > MAX_XPL_ATTRS_PER_TAG || namespaces > MAX_XPL_NAMESPACES {
                    return false;
                }
                if prev != b'/' {
                    depth += 1;
                    if depth > MAX_XPL_DEPTH {
                        return false;
                    }
                }
                i = j + 1;
            }
        }
    }
    true
}

// `[HD]` §4.4.2: the 283-byte header of an AACS-encapsulated Advanced Resource File, and its
// FILE_ID. Bytes 7..11 hold the Resource Data size Nfs (Tables 4-12 to 4-14).
const ARF_HEADER_LEN: usize = 283;
const ARF_FILE_ID: &[u8; 4] = b"AACS";

// The Resource Data of an AACS-encapsulated ARF (a genuine disc's playlist), or the bytes
// themselves when bare (a rip strips the wrapper). Hash (`12h`), MAC (`02h`) and Non-Protected
// (`21h`) formats carry it in the clear after the header; `None` for the encrypted ones.
fn arf_resource(bytes: &[u8]) -> Option<&[u8]> {
    if bytes.len() < ARF_HEADER_LEN || !bytes.starts_with(ARF_FILE_ID) {
        return Some(bytes);
    }
    match bytes[4] {
        0x02 | 0x12 | 0x21 => {
            let nfs = u32::from_be_bytes([bytes[7], bytes[8], bytes[9], bytes[10]]) as usize;
            let end = ARF_HEADER_LEN.saturating_add(nfs).min(bytes.len());
            Some(&bytes[ARF_HEADER_LEN..end])
        }
        _ => None,
    }
}

// Parses the Advanced-Content playlist into its titles, matching elements by
// LOCAL name (default `HDDVDVideo/Playlist` namespace). Empty for a non-playlist or
// non-XML blob or one over the caps of `xpl_within_limits` (falls back to clip-name).
fn parse_xpl_titles(xpl: &[u8]) -> Vec<XplTitle> {
    let Some(xpl) = arf_resource(xpl) else {
        tracing::warn!(target: "freemkv::disc", "playlist is an encrypted AACS ARF: not parsed");
        return Vec::new();
    };
    let text = xml_text(xpl);
    if !xpl_within_limits(&text) {
        tracing::warn!(target: "freemkv::disc", "playlist exceeds the nesting, attribute or namespace cap: not parsed");
        return Vec::new();
    }
    let doc = match roxmltree::Document::parse(&text) {
        Ok(doc) => doc,
        Err(e) => {
            tracing::warn!(target: "freemkv::disc", error = %e,
                "playlist is not valid XML: not parsed");
            return Vec::new();
        }
    };
    let local = |n: &roxmltree::Node, name: &str| n.tag_name().name() == name;

    // Title timecodes count frames in <TitleSet timeBase>; tickBase is the markup
    // clock and only a fallback when timeBase is absent (default 60fps).
    let title_set = doc.descendants().find(|n| local(n, "TitleSet"));
    let time_base = title_set
        .and_then(|n| n.attribute("timeBase").or_else(|| n.attribute("tickBase")))
        .map(parse_frame_rate)
        .unwrap_or(60);

    let mut titles = Vec::new();
    for tnode in doc
        .descendants()
        .filter(|n| local(n, "Title"))
        .take(MAX_XPL_TITLES)
    {
        let number = tnode
            .attribute("titleNumber")
            .and_then(|s| s.trim().parse::<u16>().ok())
            .unwrap_or(0);
        let name = crate::labels::display_text(
            tnode
                .attribute("displayName")
                .or_else(|| tnode.attribute("id"))
                .unwrap_or(""),
        );
        let duration_secs = tnode
            .attribute("titleDuration")
            .and_then(|s| parse_timecode(s, time_base))
            .unwrap_or(0.0);

        let mut clips = Vec::new();
        // False once a clip element is cut by the cap, names no `.evo` or lacks a title time
        // (or ends at or before its begin).
        let mut complete = true;
        let (mut nameless, mut capped) = (0usize, false);
        for c in tnode
            .descendants()
            .filter(|n| local(n, "PrimaryAudioVideoClip"))
        {
            // Bounded by MAX_XPL_CLIPS_PER_TITLE. `descendants()`, not
            // `children()`, is needed to reach wrapped clips, but that also
            // means nested `<Title>`s multiply hits, so `break` bounds the walk.
            if clips.len() >= MAX_XPL_CLIPS_PER_TITLE {
                complete = false;
                capped = true;
                break;
            }
            let Some(evo) = c.attribute("src").and_then(evo_from_src) else {
                complete = false;
                nameless += 1;
                continue;
            };
            let begin = c
                .attribute("titleTimeBegin")
                .and_then(|s| parse_timecode(s, time_base));
            let end = c
                .attribute("titleTimeEnd")
                .and_then(|s| parse_timecode(s, time_base));
            // Without both title times, the end after the begin, the clip's length is a guess.
            complete &= matches!((begin, end), (Some(b), Some(e)) if e > b);
            let begin_secs = begin.unwrap_or(0.0);
            let end_secs = end.unwrap_or(begin_secs);
            let clip_begin_secs = c
                .attribute("clipTimeBegin")
                .and_then(|s| parse_timecode(s, time_base));
            clips.push(XplClip {
                evo,
                begin_secs,
                end_secs,
                clip_begin_secs,
            });
        }
        if nameless > 0 || capped {
            tracing::warn!(target: "freemkv::disc", title = number, nameless, capped,
                "playlist title lists clips that are left out");
        }
        if clips.is_empty() {
            continue;
        }

        // Bounded by MAX_XPL_CHAPTERS_PER_TITLE — the same `descendants()`
        // amplification as the clip loop above, on the same crafted playlist.
        let chapters = tnode
            .descendants()
            .filter(|n| local(n, "Chapter"))
            .filter_map(|ch| {
                ch.attribute("titleTimeBegin")
                    .and_then(|s| parse_timecode(s, time_base))
            })
            .take(MAX_XPL_CHAPTERS_PER_TITLE)
            .collect();

        titles.push(XplTitle {
            number,
            name,
            duration_secs,
            clips,
            chapters,
            complete,
        });
    }
    titles
}

// Reads `path`; `Ok(None)` when it exceeds MAX_XPL_BYTES (no over-read).
fn read_xpl_capped(
    reader: &mut dyn SectorSource,
    udf_fs: &udf::UdfFs,
    path: &str,
) -> Result<Option<Vec<u8>>> {
    let bytes = udf_fs.read_file_prefix(reader, path, MAX_XPL_BYTES + 1)?;
    Ok((bytes.len() <= MAX_XPL_BYTES).then_some(bytes))
}

/// The name of the Advanced-Content playlist the titles are composed from: the
/// `ADV_OBJ/VPLST<n>.XPL` of the highest number, the first listed of equals (the startup
/// sequence in US 2007/0098359, Fig. 50 step 3-4; `DISCID.DAT` only adds persistent
/// storage to the search). Its number names its Title Key File too (`aacs::role_paths`).
pub(crate) fn playlist_name(udf_fs: &udf::UdfFs) -> Option<&str> {
    let mut best: Option<(Option<u32>, &str)> = None;
    for e in &udf_fs.find_dir("/ADV_OBJ")?.entries {
        let lower = e.name.to_ascii_lowercase();
        let Some(n) = lower
            .strip_prefix("vplst")
            .and_then(|r| r.strip_suffix(".xpl"))
        else {
            continue;
        };
        // `None < Some(_)`: an unnumbered name is used only when no numbered one exists.
        let n = n.parse::<u32>().ok();
        if !e.is_dir && best.is_none_or(|(b, _)| n > b) {
            best = Some((n, e.name.as_str()));
        }
    }
    best.map(|(_, name)| name)
}

/// Read the Advanced-Content playlist `ADV_OBJ/VPLST*.XPL`, if present. `Err` only on
/// a Stop or a dead bus; an unreadable or oversized playlist is logged and reads as absent.
fn read_adv_obj_xpl(reader: &mut dyn SectorSource, udf_fs: &udf::UdfFs) -> Result<Option<Vec<u8>>> {
    let Some(name) = playlist_name(udf_fs) else {
        return Ok(None);
    };
    // The name came from the directory listing, so a failure is a real error.
    match read_xpl_capped(reader, udf_fs, &format!("/ADV_OBJ/{name}")) {
        Ok(Some(b)) => Ok(Some(b)),
        Ok(None) => {
            tracing::warn!(
                target: "freemkv::disc",
                xpl = ?name,
                code = crate::error::E_XPL_TOO_LARGE,
                "playlist exceeds the parser cap; falling back to the per-clip heuristic"
            );
            Ok(None)
        }
        Err(e) if fatal_read_of(reader, &e) => Err(e),
        Err(e) => {
            tracing::warn!(
                target: "freemkv::disc",
                xpl = ?name,
                code = e.code(),
                "playlist unreadable; falling back to the per-clip heuristic"
            );
            Ok(None)
        }
    }
}

// Filters a file's (lba, sectors) list to readable extents. The flag is set when a non-empty
// extent at lba 0 was dropped, so the plan is short of the declared size.
fn usable_extents(file_exts: &[(u32, u32)]) -> (Vec<Extent>, bool) {
    let mut truncated = false;
    let mut extents = Vec::new();
    for &(lba, sectors) in file_exts {
        if sectors > 0 && lba == 0 {
            truncated = true;
        }
        if sectors > 0 && lba > 0 {
            extents.push(Extent {
                start_lba: lba,
                sector_count: sectors,
            });
        }
    }
    (extents, truncated)
}

// Composes DiscTitles from parsed XPL titles: resolves clips to extents,
// concatenates in playback order, carries title-time in/out points (45 kHz
// ticks) onto each Clip, and attaches duration/name/chapters.
fn compose_xpl_titles(
    reader: &mut dyn SectorSource,
    xpl_titles: &[XplTitle],
    clip_extents: &BTreeMap<String, (String, u64, Vec<Extent>)>,
    unusable: &std::collections::HashSet<String>,
    halt: Option<&crate::halt::Halt>,
) -> Result<Vec<DiscTitle>> {
    let mut titles = Vec::new();
    // One memo for the whole playlist: a playlist legitimately carries several
    // titles over the same clip (angles, a branch, a seamless-join variant), and
    // a crafted one can name a single `.evo` from all MAX_XPL_TITLES titles.
    let mut probes = EvoProbeCache::default();
    let mut room = MAX_HDDVD_EXTENTS;
    for t in xpl_titles {
        // A clip with no truthful read plan poisons every title naming it:
        // composing around it emits a title short by that clip's bytes while
        // its durations and chapter offsets still assume them.
        if t.clips.iter().any(|c| unusable.contains(&c.evo)) {
            continue;
        }
        // A clip absent from the disc (or dropped by MAX_HDDVD_CLIPS) is equally
        // unrenderable: drop the title rather than emit it short.
        if let Some(gone) = t.clips.iter().find(|c| !clip_extents.contains_key(&c.evo)) {
            tracing::warn!(target: "freemkv::disc", title = t.number, clip = ?gone.evo,
                "playlist title names a clip that is not on the disc; title dropped");
            continue;
        }
        // Each distinct clip's extents are held once per title.
        let named: std::collections::HashSet<&str> =
            t.clips.iter().map(|c| c.evo.as_str()).collect();
        let held: usize = named
            .iter()
            .filter_map(|n| clip_extents.get(*n))
            .map(|(_, _, exts)| exts.len())
            .sum();
        let Some(left) = room.checked_sub(held) else {
            tracing::warn!(target: "freemkv::disc", title = t.number,
                "title list too large; title dropped");
            continue;
        };
        room = left;
        let mut extents = Vec::new();
        let mut size_bytes = 0u64;
        let mut parts = Vec::new();
        // The clip's own range, not the title timeline; None if any clip lacks it or the
        // playlist's clip list for this title was not kept whole.
        let mut own_range: Option<Vec<Clip>> = t.complete.then(Vec::new);
        // A crafted clip list can name the same `.evo` any number of times.
        // Mirrors bluray.rs's `seen_clips.insert(...)` gate: push a clip's
        // extents/size only the first time its `.evo` key is seen.
        let mut seen_evos: std::collections::HashSet<&str> = std::collections::HashSet::new();
        let ticks =
            |secs: f64| (secs * crate::disc::MPLS_TICKS_PER_SEC).clamp(0.0, u32::MAX as f64) as u32;
        for c in &t.clips {
            let Some((orig, size, exts)) = clip_extents.get(&c.evo) else {
                continue;
            };
            if seen_evos.insert(c.evo.as_str()) {
                extents.extend_from_slice(exts);
                size_bytes = size_bytes.saturating_add(*size);
            }
            let clip_id: ClipId = orig.rsplit_once('.').map(|(b, _)| b).unwrap_or(orig).into();
            match (own_range.as_mut(), c.clip_begin_secs) {
                (Some(v), Some(cb)) => v.push(Clip {
                    feed_span: None,
                    marks_on_pes_clock: false,
                    clip_id: clip_id.clone(),
                    in_time: ticks(cb),
                    out_time: ticks(cb + (c.end_secs - c.begin_secs).max(0.0)),
                    duration_secs: 0.0,
                    source_packets: 0,
                }),
                _ => own_range = None,
            }
            parts.push(Clip {
                feed_span: None,
                marks_on_pes_clock: false,
                clip_id,
                in_time: ticks(c.begin_secs),
                out_time: ticks(c.end_secs),
                duration_secs: (c.end_secs - c.begin_secs).max(0.0),
                source_packets: 0,
            });
        }
        if parts.is_empty() {
            continue;
        }
        let streams = probes.streams(reader, &extents, halt)?;
        let chapters = t
            .chapters
            .iter()
            .enumerate()
            .map(|(i, &ts)| Chapter {
                time_secs: ts.max(0.0),
                name: super::chapter_name(i),
            })
            .collect();
        titles.push(DiscTitle {
            selection_evidence: TitleSelectionEvidence {
                segments: own_range
                    .as_deref()
                    .map(ContentSegment::from_clips)
                    .unwrap_or_default(),
                ..Default::default()
            },
            // Language-neutral identifier (no user-facing English in the library):
            // matches the UDF `TITLE_*` volume-label style. Apps localize display.
            playlist: if t.name.is_empty() {
                format!("TITLE_{}", t.number)
            } else {
                t.name.clone()
            },
            playlist_id: t.number,
            duration_secs: t.duration_secs,
            size_bytes,
            clips: parts,
            streams,
            chapters,
            extents,
            content_format: ContentFormat::MpegPs,
            codec_privates: Vec::new(),
        });
    }
    Ok(titles)
}

impl Disc {
    // HD DVD titles from the ADV_OBJ playlist (XPL); without a usable one, from the HVDVD_TS
    // clips, the feature's joined in the VTI's order, else one title per clip. `Err` for a Stop
    // or a dead bus, everything else best-effort.
    pub(super) fn scan_hddvd_titles(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
        halt: Option<&crate::halt::Halt>,
    ) -> Result<Vec<DiscTitle>> {
        let Some(ts_dir) = udf_fs.find_dir("/HVDVD_TS") else {
            return Ok(Vec::new());
        };
        // Snapshot the clips (name, size) and the VTI navigation file's name.
        let mut clips: Vec<(String, u64)> = Vec::new();
        let mut vti_name: Option<String> = None;
        let mut listed = std::collections::HashSet::new();
        let mut surplus = 0usize;
        for e in &ts_dir.entries {
            if e.is_dir {
                continue;
            }
            let lower = e.name.to_ascii_lowercase();
            if lower.ends_with(HDDVD_CLIP_EXT) {
                // Entries past MAX_HDDVD_CLIPS are dropped, not `break`ed on, so a wall of
                // `.evo` names (each costs an ICB read + probe) can't hide the `.vti`.
                // A name listed twice is one clip: a lookup by path finds the first.
                let first = listed.insert(lower);
                if first && clips.len() < MAX_HDDVD_CLIPS {
                    clips.push((e.name.clone(), e.size));
                } else if first {
                    surplus += 1;
                }
            } else if lower.ends_with(".vti") && vti_name.is_none() {
                vti_name = Some(e.name.clone());
            }
        }
        if surplus > 0 {
            tracing::warn!(
                target: "freemkv::disc",
                surplus,
                cap = MAX_HDDVD_CLIPS,
                "more clips than a scan lists; the surplus is left out"
            );
        }

        // Authored clip order from the VTI clip table (empty if no VTI). The
        // name came from `ts_dir.entries`, so a failed read is a real I/O
        // error, not an absent file — log it rather than silently falling back.
        let order: Vec<String> = match vti_name {
            None => Vec::new(),
            Some(n) => match udf_fs.read_file(reader, &format!("/HVDVD_TS/{n}")) {
                Ok(bytes) => {
                    let order = parse_vti_clip_order(&bytes);
                    if order.is_empty() {
                        tracing::warn!(
                            target: "freemkv::disc",
                            vti = ?n,
                            "no clip table in the VTI; without a playlist each clip is its own title"
                        );
                    }
                    order
                }
                Err(e) if fatal_read_of(reader, &e) => return Err(e),
                Err(e) => {
                    tracing::warn!(
                        target: "freemkv::disc",
                        vti = ?n,
                        code = e.code(),
                        "authored clip order unreadable; falling back to the per-clip heuristic"
                    );
                    Vec::new()
                }
            },
        };

        // Resolve each clip's physical extents once, keyed by lower-case name.
        let mut clip_extents: BTreeMap<String, (String, u64, Vec<Extent>)> = BTreeMap::new();
        // Clips that EXIST but have no truthful read plan (unrecorded extent,
        // see `UdfFs::file_extents`). Composing around one silently shorts a
        // title's runtime, so any title naming one is dropped instead.
        let mut unusable: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut room = MAX_HDDVD_EXTENTS;
        for (name, size) in &clips {
            if halt.is_some_and(|h| h.is_cancelled()) {
                return Err(crate::error::Error::Halted);
            }
            let mut extents = Vec::new();
            let mut truncated = false;
            match udf_fs.file_extents(reader, &format!("/HVDVD_TS/{name}")) {
                Ok(file_exts) => {
                    (extents, truncated) = usable_extents(&file_exts);
                }
                Err(crate::error::Error::UdfUnrecordedExtent { .. }) => {
                    // Marking unusable drops every title naming this clip;
                    // silently composing without it would present half a movie
                    // as a whole one. Named constant, not the old literal 6017.
                    tracing::warn!(
                        target: "freemkv::disc",
                        clip = ?name,
                        code = crate::error::E_UDF_UNRECORDED_EXTENT,
                        "clip carries an unrecorded extent; dropping every title that names it"
                    );
                    unusable.insert(name.to_ascii_lowercase());
                }
                Err(e) if fatal_read_of(reader, &e) => return Err(e),
                // EVERY other failure (scratched ICB, dead AD chain, embedded
                // data, ...) means no truthful read plan; used to fall through
                // a bare `Err(_) => {}`, unmarked and unlogged.
                Err(e) => {
                    tracing::warn!(
                        target: "freemkv::disc",
                        clip = ?name,
                        code = e.code(),
                        "clip extents could not be resolved; dropping every title that names it"
                    );
                    unusable.insert(name.to_ascii_lowercase());
                }
            }
            // `Ok` with NO usable extent (empty/filtered AD list) is unusable
            // too: else a zero-byte `FEATURE_2.EVO` beside a healthy part one
            // silently composed a whole-runtime title missing half the movie.
            if extents.is_empty() || truncated || extents.len() > room {
                if unusable.insert(name.to_ascii_lowercase()) {
                    // Not the neighbouring 6017: an empty AD list is not an
                    // unrecorded extent, and flattening the two would account a
                    // zero-byte file as an authoring hole.
                    tracing::warn!(
                        target: "freemkv::disc",
                        clip = ?name,
                        code = crate::error::E_UDF_NO_USABLE_EXTENT,
                        "clip resolved to no usable extent; dropping every title that names it"
                    );
                }
            } else {
                room -= extents.len();
                // A size not read at the mount: what its extents hold, as for Blu-ray and DVD.
                let size = match *size {
                    0 => extents
                        .iter()
                        .map(|e| u64::from(e.sector_count) * 2048)
                        .sum(),
                    n => n,
                };
                clip_extents.insert(name.to_ascii_lowercase(), (name.clone(), size, extents));
            }
        }

        // Authoritative composition from `ADV_OBJ/VPLST*.XPL`, if present and
        // parseable. The clip-name heuristic below is the fallback when it's
        // absent, unparseable, or resolves to no on-disc clips.
        if let Some(xpl) = read_adv_obj_xpl(reader, udf_fs)? {
            let composed = compose_xpl_titles(
                reader,
                &parse_xpl_titles(&xpl),
                &clip_extents,
                &unusable,
                halt,
            )?;
            if !composed.is_empty() {
                return Ok(composed);
            }
        }

        // The authored feature parts, each once. With any part missing from the disc or
        // unreadable there is no composed feature: it would be short by that part.
        let mut feature_set: std::collections::HashSet<String> = Default::default();
        let mut feature: Vec<String> = order
            .iter()
            .filter(|n| is_feature_clip(n))
            .map(|n| n.to_ascii_lowercase())
            .filter(|n| feature_set.insert(n.clone()))
            .collect();
        if let Some(gone) = feature.iter().find(|n| !clip_extents.contains_key(*n)) {
            tracing::warn!(target: "freemkv::disc", clip = ?gone,
                "authored feature part missing or unusable; feature not composed");
            feature.clear();
            feature_set.clear();
        }

        let mut titles = Vec::new();
        let mut next_id = 0u16;
        // One memo across the composed feature title and every per-clip title:
        // nothing de-duplicates a FID's ICB LBA, so any number of directory
        // entries can name ONE File Entry and resolve to identical extents.
        let mut probes = EvoProbeCache::default();

        // The composed feature title: concatenate its parts' extents in authored
        // order. Streams are probed from the head (the first part). One `Clip` per
        // part records the composition.
        if !feature.is_empty() {
            let mut extents = Vec::new();
            let mut size_bytes = 0u64;
            let mut parts = Vec::new();
            for n in &feature {
                if let Some((orig, size, exts)) = clip_extents.get(n) {
                    extents.extend_from_slice(exts);
                    size_bytes = size_bytes.saturating_add(*size);
                    parts.push(Clip {
                        feed_span: None,
                        marks_on_pes_clock: false,
                        clip_id: orig.rsplit_once('.').map(|(b, _)| b).unwrap_or(orig).into(),
                        in_time: 0,
                        out_time: 0,
                        duration_secs: 0.0,
                        source_packets: 0,
                    });
                }
            }
            let streams = probes.streams(reader, &extents, halt)?;
            titles.push(DiscTitle {
                // An untimed clip has no exact content segments.
                selection_evidence: Default::default(),
                playlist: "FEATURE".to_string(),
                playlist_id: next_id,
                duration_secs: 0.0,
                size_bytes,
                clips: parts,
                streams,
                chapters: Vec::new(),
                extents,
                content_format: ContentFormat::MpegPs,
                codec_privates: Vec::new(),
            });
            next_id = next_id.saturating_add(1);
        }

        // Every remaining clip is its own title (unchanged behaviour). Iterated in
        // directory order; when there is no VTI/feature this emits ALL clips.
        for (name, _size) in &clips {
            if halt.is_some_and(|h| h.is_cancelled()) {
                return Err(crate::error::Error::Halted);
            }
            let key = name.to_ascii_lowercase();
            if feature_set.contains(&key) {
                continue;
            }
            let Some((orig, size, extents)) = clip_extents.get(&key) else {
                continue;
            };
            // Probe the clip head for its elementary streams so the mux path
            // builds a non-empty `pid_to_track` and actually routes packets.
            let streams = probes.streams(reader, extents, halt)?;
            let clip_id: ClipId = orig
                .rsplit_once('.')
                .map_or(orig.as_str(), |(base, _)| base)
                .into();
            titles.push(DiscTitle {
                // An untimed clip has no exact content segments.
                selection_evidence: Default::default(),
                playlist: orig.clone(),
                playlist_id: next_id,
                duration_secs: 0.0,
                size_bytes: *size,
                clips: vec![Clip {
                    feed_span: None,
                    marks_on_pes_clock: false,
                    clip_id,
                    in_time: 0,
                    out_time: 0,
                    duration_secs: 0.0,
                    source_packets: 0,
                }],
                streams,
                chapters: Vec::new(),
                extents: extents.clone(),
                content_format: ContentFormat::MpegPs,
                codec_privates: Vec::new(),
            });
            next_id = next_id.saturating_add(1);
        }
        Ok(titles)
    }
}

#[cfg(test)]
#[path = "hddvd_tests.rs"]
mod tests;
