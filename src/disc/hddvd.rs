//! What a scan samples of an HD DVD's clips (`.evo`): whether they are encrypted, and the streams
//! of its titles, which the disc lists nowhere. `titles` composes the titles themselves.

use super::*;
use crate::consts::pes_stream_id::PRIVATE_STREAM_1;
use crate::keys::evidence::{fatal_read_of, survivable};
use crate::sector::SectorSource;
use crate::udf;
use mpeg::ps::{EXTENDED_STREAM_ID, PsDemuxer, hddvd_extended_pid};
use std::collections::BTreeMap;
use titles::dvd_streams::dvd_audio_pid;
use titles::{HDDVD_CLIP_EXT, MAX_HDDVD_CLIPS, MAX_HDDVD_EXTENTS};

/// Sectors of an `.evo` clip head to demux when probing its elementary streams
/// (~16 MiB). Enough to see the opening video access unit (SPS) plus every
/// interleaved audio sub-stream, without imaging the whole multi-GiB clip.
const EVO_PROBE_SECTORS: u32 = 8192;

/// Cap on the elementary-stream sample retained per stream while probing — a
/// video SPS / audio syncword lands well inside the first few KiB, so 128 KiB
/// is generous while bounding probe memory.
const EVO_ES_SAMPLE_CAP: usize = 128 * 1024;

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
    let read = reader.read_sectors(lba + off as u32, n as u16, &mut buf, false);
    let Some(got) = survivable(read, reader)? else {
        return Ok(SampleHeld::Unread);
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
    let Some(exts) = survivable(
        udf_fs
            .entry_extents(reader, evo, &evo.name)
            .map_err(Into::into),
        reader,
    )?
    else {
        return Ok(SampleHeld::Unlocated);
    };
    let total: u64 = exts.iter().map(|e| u64::from(e.1)).sum();
    if total == 0 {
        return Ok(SampleHeld::Unlocated);
    }
    let (mut clear, mut blank) = (false, false);
    let spread = |from: u64, n: u64| (from..n).map(move |w| total * w / n);
    for more in [false, true] {
        // Only blanks call for many more: unreadable windows alone cost a live disc little extra.
        let windows = match (more, clear, blank) {
            (false, ..) if sampled => spread(1, SCRAMBLE_SAMPLE_WINDOWS + 1),
            (false, ..) => spread(0, 1),
            (true, false, true) if sampled => spread(0, SCRAMBLE_BLANK_WINDOWS + 1),
            (true, false, false) if largest => spread(0, SCRAMBLE_UNREAD_WINDOWS),
            _ => break,
        };
        for off in windows {
            match sample_window(reader, &exts, off)? {
                SampleHeld::Scrambled => return Ok(SampleHeld::Scrambled),
                SampleHeld::Clear => clear = true,
                SampleHeld::Blank => blank = true,
                SampleHeld::Unread | SampleHeld::Unlocated => {}
            }
            // The first windows are all read; further ones only look for content.
            if more && clear {
                break;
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
        // An EVO that cannot be located owns nothing: its packs are looked for too.
        let extents = udf_fs.entry_extents(reader, evo, &evo.name);
        let Some(extents) = survivable(extents.map_err(Into::into), reader)? else {
            continue;
        };
        let room = MAX_HDDVD_EXTENTS - owned.len();
        owned.extend(extents.into_iter().take(room));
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
        match survivable(
            udf_fs
                .file_size_at(reader, evo.meta_lba)
                .map_err(Into::into),
            reader,
        )? {
            Some(0) => {}
            Some(size) => late.push((size, evo)),
            None => {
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
fn probe_evo_streams(reader: &mut dyn SectorSource, extents: &[Extent]) -> Result<Vec<Stream>> {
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
            // 1 MiB chunks (512 sectors), so that a Stop is not late on marginal media.
            let n = left.min(remaining).min(512) as u16;
            let chunk = &mut buf[..n as usize * crate::consts::SECTOR_BYTES];
            // A read that gives no whole sector is a failed one.
            let read = match reader.read_sectors(lba, n, chunk, false) {
                Ok(got) if got < crate::consts::SECTOR_BYTES => {
                    Err(crate::error::Error::unread(lba))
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

// Unreadable chunks an EVO probe steps over before it gives up: each can cost a drive timeout.
const MAX_PROBE_FAULTS: u32 = 3;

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
        let streams = probe_evo_streams(reader, extents)?;
        self.seen.insert(key, streams.clone());
        Ok(streams)
    }
}

/// Fills in the streams of HD DVD `titles`, sampled from the head of each. `Err` when reading is
/// over: without streams the mux has no track to route packets to.
pub(super) fn probe_streams(reader: &mut dyn SectorSource, titles: &mut [DiscTitle]) -> Result<()> {
    // One memo for all: many titles can play one clip, and any number of directory entries can
    // name one File Entry.
    let mut probes = EvoProbeCache::default();
    for t in titles {
        t.streams = probes.streams(reader, &t.extents)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "hddvd_tests.rs"]
mod tests;
