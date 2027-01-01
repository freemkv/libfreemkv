//! Progressive MP4 (ISO-BMFF) demuxer — the read side of `mp4://`.
//!
//! The inverse of the writer in [`super`]: parse `moov`/`trak`/`stbl`, rebuild a
//! [`DiscTitle`] and each track's sample tables (offset/size/timing/sync from
//! `stsc`+`stco`/`co64`+`stsz`, `stts`+`ctts`, `stss`), then stream each sample
//! out as a [`PesFrame`] in decode order. Video NALs are length-prefixed in MP4,
//! so `mp4://` → any sink needs no reframing.
//!
//! Scope: progressive MP4 (`moov` + `mdat`); fragmented MP4 (`moof`, samples in
//! `traf`/`trun`) is out of scope for now.

use crate::disc::{
    AudioChannels, AudioStream, Codec, ColorSpace, DeclaredTrack, DiscTitle, FrameRate, HdrFormat,
    MeasuredCicp, Resolution, SampleRate, Stream as DiscStream, VideoStream,
};
use crate::labels::LabelPurpose;
use crate::mux::mkvstream::{color_space_from_primaries, hdr_from_transfer};
use crate::pes::{PesFrame, PesSource};
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::io::{self, Read, Seek, SeekFrom};

const NS: i128 = 1_000_000_000;

// Upper bound on the number of tracks — the per-track PID (`0x1011 + track_idx`) overflows u16
// past ~61k.
const MAX_TRACKS: usize = 512;
/// Codec configuration caps, a track and in all: as the MKV reader's CodecPrivate caps.
const MAX_CONFIG: usize = 16 << 20;
const MAX_CONFIG_TOTAL: usize = 32 << 20;

// Upper bound on a track's decoded sample count; caps a crafted box's allocation.
const MAX_SAMPLE_COUNT: usize = 1 << 24;

// Smallest FILE bytes one indexed sample is assumed to occupy (divisor for `from_reader`'s
// sample budget). Applies to a fixed-size stsz, which states a count without holding a table.
const MIN_FILE_BYTES_PER_SAMPLE: u64 = 16;

// The same for a compact `stz2`, which holds at least 4 bits per sample: looser, as the table
// itself is in the file.
const MIN_FILE_BYTES_PER_COMPACT_SAMPLE: u64 = 4;

// Ceiling on a single allocation sized from an untrusted MP4 field, since a sparse file can
// inflate `file_len` cheaply.
pub(super) const MAX_ALLOC_BYTES: u64 = 256 << 20; // 256 MiB

/// One sample's location + timing in the emission plan.
struct SampleRef {
    track: usize,
    offset: u64,
    size: u32,
    /// Composition (presentation) time in nanoseconds.
    pts_ns: i64,
    /// Decode time in nanoseconds — the key the global emission order sorts on.
    dts_ns: i64,
    keyframe: bool,
}

// A kept track's sample sizes: one for all of them, or one each.
enum Sizes {
    One(u32),
    Each(Vec<u32>),
}

impl Sizes {
    // The bytes of samples `from..n`.
    fn sum_from(&self, from: usize, n: usize) -> u64 {
        match self {
            Self::One(size) => u64::from(*size).saturating_mul(n.saturating_sub(from) as u64),
            Self::Each(sizes) => (sizes.iter().skip(from))
                .map(|&size| u64::from(size))
                .fold(0, u64::saturating_add),
        }
    }
}

// A kept track's tables, no larger than the boxes they come from: its samples are worked
// out one at a time.
struct TrackTables {
    track: usize,
    n: usize,
    sizes: Sizes,
    // (where its chunks end in `chunks`, samples in each), from `used_chunks`.
    runs: Vec<(usize, u32)>,
    // The chunks the samples lie in, in order.
    chunks: Vec<u64>,
    // (samples, decode duration) and (samples, composition offset), in media ticks.
    stts: Vec<(u32, u32)>,
    ctts: Vec<(u32, i32)>,
    // Sync sample numbers, from 1; `None` when every sample is one.
    sync: Option<std::collections::HashSet<u32>>,
    edit_ticks: i64,
    timescale: u32,
}

// Where a walk over a track's samples stands.
#[derive(Clone, Copy, Default)]
struct At {
    sample: usize,
    run: usize,
    chunk: usize,
    in_chunk: u32,
    offset: u64,
    // (run, samples of it taken).
    stts: (usize, u32),
    ctts: (usize, u32),
    decode_ticks: i64,
}

// The next value of a run-length table, or `None` past its end.
fn run_value<T: Copy>(runs: &[(u32, T)], at: &mut (usize, u32)) -> Option<T> {
    while let Some(&(count, value)) = runs.get(at.0) {
        if at.1 < count {
            at.1 += 1;
            return Some(value);
        }
        *at = (at.0 + 1, 0);
    }
    None
}

impl SampleRef {
    // Whether the whole sample lies in a file of `file_len` bytes.
    fn in_file(&self, file_len: u64) -> bool {
        (self.offset.checked_add(u64::from(self.size))).is_some_and(|end| end <= file_len)
    }

    // Whether the sample can be read: whole in a file of `file_len` bytes and under the buffer
    // cap.
    fn readable(&self, file_len: u64) -> bool {
        self.in_file(file_len) && u64::from(self.size) <= MAX_ALLOC_BYTES
    }
}

impl TrackTables {
    // The sample at `at`, which then moves on.
    fn next(&self, at: &mut At) -> Option<SampleRef> {
        if at.sample >= self.n {
            return None;
        }
        // Samples the stsc did not place have no known location, so the walk ends with its
        // chunks; `from_reader` drops such a track by `runs_capacity` before this.
        if at.in_chunk == 0 {
            while self.runs.get(at.run)?.0 <= at.chunk {
                at.run += 1;
            }
            at.offset = *self.chunks.get(at.chunk)?;
        }
        let per = self.runs.get(at.run)?.1;
        let size = match &self.sizes {
            Sizes::One(size) => *size,
            Sizes::Each(sizes) => *sizes.get(at.sample)?,
        };
        let offset = at.offset;
        // `offset`/`size` are untrusted; saturate so a crafted co64 offset near u64::MAX
        // can't overflow-panic (read() leaves it out).
        // After an impossible size the rest of the chunk has no known place.
        at.offset = if u64::from(size) > MAX_ALLOC_BYTES {
            u64::MAX
        } else {
            offset.saturating_add(u64::from(size))
        };
        at.in_chunk += 1;
        if at.in_chunk >= per {
            at.chunk += 1;
            at.in_chunk = 0;
        }

        // ticks → ns, saturating: a crafted tiny timescale + huge stts deltas can
        // push the i128 quotient past i64::MAX; wrapping it would silently corrupt
        // the sort/timestamps, so clamp instead.
        let to_ns = |ticks: i64| -> i64 {
            (ticks as i128 * NS / self.timescale as i128).clamp(i64::MIN as i128, i64::MAX as i128)
                as i64
        };
        let dur = run_value(&self.stts, &mut at.stts).unwrap_or(0);
        let comp = run_value(&self.ctts, &mut at.ctts).unwrap_or(0);
        let dts_ns = to_ns(at.decode_ticks.saturating_add(self.edit_ticks));
        let pts_ticks = at
            .decode_ticks
            .saturating_add(comp as i64)
            .saturating_add(self.edit_ticks);
        at.decode_ticks = at.decode_ticks.saturating_add(dur as i64);
        at.sample += 1;
        let keyframe = match &self.sync {
            Some(set) => set.contains(&(at.sample as u32)),
            None => true, // no stss → every sample is a sync sample
        };
        Some(SampleRef {
            track: self.track,
            offset,
            size,
            pts_ns: to_ns(pts_ticks),
            dts_ns,
            keyframe,
        })
    }
}

// The global emission order over the tracks' walks.
struct Plan {
    // Per track: where it stands, and its next sample.
    heads: Vec<(At, Option<SampleRef>)>,
    // (dts_ns, track position) of each next sample. A track's decode times never fall, so this
    // is a stable sort of all samples by decode time: monotonic, ties in track order.
    queue: BinaryHeap<Reverse<(i64, usize)>>,
}

impl Plan {
    fn new(tracks: &[TrackTables]) -> Self {
        let mut queue = BinaryHeap::with_capacity(tracks.len());
        let heads = (tracks.iter().enumerate())
            .map(|(i, track)| {
                let mut at = At::default();
                let next = track.next(&mut at);
                if let Some(s) = &next {
                    queue.push(Reverse((s.dts_ns, i)));
                }
                (at, next)
            })
            .collect();
        Self { heads, queue }
    }

    fn pop(&mut self, tracks: &[TrackTables]) -> Option<SampleRef> {
        let Reverse((_, i)) = self.queue.pop()?;
        let (at, next) = self.heads.get_mut(i)?;
        let sample = next.take()?;
        *next = tracks.get(i)?.next(at);
        if let Some(s) = next {
            self.queue.push(Reverse((s.dts_ns, i)));
        }
        Some(sample)
    }
}

// Tracks and tables the reader could not take as written, surfaced through
// `PesSource::errors` / `lost_bytes`.
#[derive(Default)]
struct Damage {
    errors: u64,
    bytes: u64,
}

impl Damage {
    fn hit(&mut self, bytes: u64) {
        self.errors = self.errors.saturating_add(1);
        self.bytes = self.bytes.saturating_add(bytes);
    }
}

/// MP4 reader: a [`PesSource`] that emits a file's samples as PES frames.
/// Generic over the backing reader so it works over a `File` (the `mp4://`
/// source) or an in-memory `Cursor` (round-trip tests).
pub struct Mp4Reader<R: Read + Seek> {
    file: R,
    /// Length of the backing file at open: samples past it are left out.
    file_len: u64,
    title: DiscTitle,
    tracks: Vec<TrackTables>,
    plan: Plan,
    damage: Damage,
    // A fragmented file with no samples in `moov`: `read` errors rather than end cleanly.
    unread_fragments: bool,
}

impl<R: Read + Seek> Mp4Reader<R> {
    /// Index an already-opened seekable MP4 reader.
    pub fn from_reader(mut file: R, name: String) -> io::Result<Self> {
        let file_len = file.seek(SeekFrom::End(0))?;
        file.seek(SeekFrom::Start(0))?;
        let moov = read_moov(&mut file)?;
        let mut title = DiscTitle::empty();
        title.playlist = name;

        // Movie timescale (ISO/IEC 14496-12 §8.2.2). An edit list's
        // `segment_duration` is expressed in it, while its `media_time` is in the
        // track's own media timescale, so both are needed to place an edit.
        let movie_timescale = find_box(&moov, b"mvhd")
            .and_then(mvhd_timescale)
            .filter(|&t| t != 0);

        let mut damage = Damage::default();
        let mut tracks: Vec<TrackTables> = Vec::new();
        let mut codec_privates: Vec<Option<Vec<u8>>> = Vec::new();
        let mut track_idx = 0usize;
        // Global caps on samples across ALL tracks, since many small `trak` boxes could each stay
        // under a per-track cap yet sum past it. A fixed-size `stsz` is also bounded by file bytes.
        let mut table_left = MAX_SAMPLE_COUNT;
        let mut fixed_left = MAX_SAMPLE_COUNT
            .min((file_len / MIN_FILE_BYTES_PER_SAMPLE).min(usize::MAX as u64) as usize);
        // Bytes the tracks may emit between them: aliased tables could otherwise repeat the
        // file without limit. Two tracks may share samples, and a tiny file may reuse one.
        let mut bytes_left = file_len.saturating_mul(2).max(256 << 20);
        let mut config_left = MAX_CONFIG_TOTAL;

        // Bound the scan at MAX_TRACKS *matches* so a crafted moov packed with tiny
        // (8-byte) trak headers can't force the scan to materialize a Vec far
        // larger than the moov payload before the per-track cap below ever runs.
        let mut traks = find_boxes_capped(&moov, b"trak", MAX_TRACKS);
        // Mapped tracks first (stable), so an unmapped one never shifts their index or PID.
        traks.sort_by_cached_key(|t| !mapped_entry(t));
        // A trak with too large a size swallows the ones after it.
        let swallowed =
            (traks.iter()).any(|t| find_box(t, b"trak").is_some() || hides(t, &[b"trak"]));
        if swallowed || hides(&moov, &[b"trak", b"mdia"]) {
            tracing::warn!(target: "mux", "mp4: a damaged box in moov hides the tracks after it");
            damage.hit(0);
        }
        for trak in traks {
            // `find_boxes_capped` yields at most MAX_TRACKS matches, so `track_idx`
            // never reaches MAX_TRACKS here (old runtime `break` was dead). Assert the
            // invariant instead so the per-track PID stays within u16 without dead flow.
            debug_assert!(track_idx < MAX_TRACKS, "trak scan exceeded MAX_TRACKS");
            let Some(mdia) = find_box(trak, b"mdia") else {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    "mp4: trak has no mdia, dropping track"
                );
                damage.hit(0);
                continue;
            };
            let stated_timescale = find_box(mdia, b"mdhd")
                .and_then(mdhd_timescale)
                .filter(|&t| t != 0); // a crafted mdhd timescale of 0 would divide-by-zero below
            let timescale = stated_timescale.unwrap_or(90_000);
            let language = find_box(mdia, b"mdhd").and_then(mdhd_language);
            let handler = find_box(mdia, b"hdlr").and_then(hdlr_type);
            let Some(minf) = find_box(mdia, b"minf") else {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    "mp4: mdia has no minf, dropping track"
                );
                damage.hit(0);
                continue;
            };
            let Some(stbl) = find_box(minf, b"stbl") else {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    "mp4: minf has no stbl, dropping track"
                );
                damage.hit(0);
                continue;
            };
            let Some(stsd) = find_box(stbl, b"stsd") else {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    "mp4: stbl has no stsd, dropping track"
                );
                damage.hit(declared_bytes(stbl, file_len));
                continue;
            };

            let StsdInfo {
                codec,
                width,
                height,
                pasp,
                config,
                cicp,
                dolby_vision,
                channels,
                layout,
                sample_rate: entry_sample_rate,
                dts_max_rate,
                dts_hd,
                config_over,
                hidden,
            } = parse_stsd(stsd).unwrap_or_else(|| {
                if matches!(handler, Some(h) if &h == b"vide" || &h == b"soun") {
                    tracing::warn!(
                        target: "mux",
                        track = track_idx,
                        "mp4: sample entry not recognised; track kept as an unknown codec"
                    );
                }
                StsdInfo::unknown()
            });
            let over = config_over
                || (config.as_ref()).is_some_and(|c| c.len() > config_left.min(MAX_CONFIG));
            let config = config.filter(|_| !over);
            config_left -= config.as_ref().map_or(0, Vec::len);
            if over {
                tracing::warn!(
                    target: "mux",
                    code = crate::error::E_MP4_INVALID,
                    track = track_idx,
                    "mp4: codec configuration is too large; it is left out"
                );
                damage.hit(0);
            }
            if matches!(handler, Some(h) if &h == b"vide")
                && matches!(codec, Codec::H264 | Codec::Hevc)
                && config.is_none()
                && !over
            {
                tracing::warn!(
                    target: "mux",
                    code = crate::error::E_MP4_INVALID,
                    track = track_idx,
                    "mp4: video track has no codec configuration; it may not decode"
                );
                damage.hit(0);
            }
            if hidden {
                tracing::warn!(
                    target: "mux",
                    code = crate::error::E_MP4_INVALID,
                    track = track_idx,
                    "mp4: a damaged box hides the video track's colour or Dolby Vision data"
                );
                damage.hit(0);
            }

            let resolution = match codec {
                Codec::Unknown(_) => Resolution::Unknown,
                _ => Resolution::from_height(height as u32),
            };

            // Build the stream model for this track.
            let mut stream = match handler {
                Some(h) if &h == b"vide" => DiscStream::Video(VideoStream {
                    pid: 0x1011 + track_idx as u16,
                    codec,
                    resolution,
                    frame_rate: FrameRate::Unknown,
                    hdr: hdr_from_cicp(cicp, dolby_vision),
                    color_space: cicp.map_or(ColorSpace::Unknown, |c| {
                        color_space_from_primaries(c.primaries)
                    }),
                    display_aspect: display_aspect(
                        (width, height),
                        pasp,
                        find_box(trak, b"tkhd").and_then(tkhd_size),
                        resolution,
                    ),
                    // An unreadable video track is never the primary one.
                    secondary: matches!(codec, Codec::Unknown(_)),
                    label: Default::default(),
                    measured_cicp: cicp,
                }),
                Some(h) if &h == b"soun" => DiscStream::Audio(AudioStream {
                    pid: 0x1100 + track_idx as u16,
                    codec,
                    channels: audio_layout(channels, layout),
                    language: language.as_deref().unwrap_or("und").into(),
                    sample_rate: SampleRate::from_hz(
                        dts_max_rate
                            .unwrap_or_else(|| audio_rate(entry_sample_rate, timescale, dts_hd)),
                    ),
                    secondary: false,
                    purpose: LabelPurpose::Normal,
                    label: Default::default(),
                }),
                Some(h) if matches!(&h, b"sbtl" | b"subt" | b"text" | b"clcp" | b"subp") => {
                    tracing::warn!(
                        target: "mux",
                        track = track_idx,
                        "mp4: text or subtitle track is not read"
                    );
                    continue;
                }
                Some(_) => {
                    tracing::debug!(
                        target: "mux",
                        track = track_idx,
                        "mp4: non-audio/video handler, skipping track"
                    );
                    continue;
                }
                None => {
                    tracing::warn!(
                        target: "mux",
                        track = track_idx,
                        "mp4: mdia has no readable hdlr, dropping track"
                    );
                    damage.hit(declared_bytes(stbl, file_len));
                    continue;
                }
            };

            if stated_timescale.is_none() {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    "mp4: track states no media timescale, assuming 90 kHz"
                );
                damage.hit(0);
            }

            // Per-sample tables. Nothing is expanded until every table is known to cover the
            // track; `stts`/`ctts` need at most one entry per sample.
            let table = SizeTable::of(stbl);
            // One size for every sample is uncompressed audio: listed, not read one PCM frame
            // at a time.
            if table.fixed && matches!(codec, Codec::Unknown(_)) {
                if table.declared > 0 {
                    tracing::warn!(
                        target: "mux",
                        track = track_idx,
                        "mp4: a track of an unknown codec with samples of one size is not read; \
                         it is listed without them"
                    );
                    title.selection_evidence.declared.push(DeclaredTrack {
                        pid: crate::mux::m2ts::stream_pid(&stream),
                        default: false,
                        pixels: None,
                        field_order: None,
                        sample_rate_hz: None,
                        channels: None,
                        unread: true,
                    });
                }
                track_idx += 1;
                title.streams.push(stream);
                codec_privates.push(config);
                continue;
            }
            if !table.present {
                // Without samples in `stts` either, the track is merely empty.
                let timed = find_box(stbl, b"stts").map_or(0, stts_samples);
                if timed > 0 || !unread_tail(stbl).is_empty() {
                    tracing::warn!(
                        target: "mux",
                        track = track_idx,
                        "mp4: no readable sample size table; track has no samples"
                    );
                    damage.hit(0);
                }
            }
            let budget = if table.fixed {
                fixed_left.min(table_left)
            } else if table.compact {
                table_left.min(
                    (file_len / MIN_FILE_BYTES_PER_COMPACT_SAMPLE).min(usize::MAX as u64) as usize,
                )
            } else {
                table_left
            };
            let n = table.declared.min(table.held).min(budget);
            if n < table.declared {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    declared = table.declared,
                    kept = n,
                    "mp4: sample table cut short"
                );
                damage.hit(0);
            }
            if n == 0 {
                track_idx += 1;
                title.streams.push(stream);
                codec_privates.push(config);
                continue;
            }
            let chunks = find_box(stbl, b"stco")
                .map(|b| ChunkOffsets::new(b, false))
                .or_else(|| find_box(stbl, b"co64").map(|b| ChunkOffsets::new(b, true)))
                .filter(|c| c.len() > 0);
            let Some(chunks) = chunks else {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    samples = n,
                    "mp4: stbl has samples but no stco/co64 chunk-offset table, dropping track"
                );
                damage.hit(declared_bytes(stbl, file_len));
                // No chunk-offset table means every sample offset would resolve to file
                // byte 0 (muxing header bytes as frame data); drop the track instead.
                continue;
            };
            let stsc_box = find_box(stbl, b"stsc");
            let held = stsc_box.map_or(0, |b| table_entries(b, 12).len() / 12);
            if held == 0 {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    samples = n,
                    "mp4: stbl has samples but no stsc sample-to-chunk map, dropping track"
                );
                damage.hit(declared_bytes(stbl, file_len));
                // No sample-to-chunk map: samples can't be placed against the chunk
                // offsets (they would pack from byte 0). Drop the track rather than
                // emit header bytes as frame data — a valid stbl always has stsc.
                continue;
            }
            let runs =
                stsc_box.map_or_else(Vec::new, |b| stsc_runs(stsc_entries(b), chunks.len(), n));
            let placed = runs_capacity(&runs);
            if placed < n as u64 {
                // The unplaced tail has no real offset, so carrying the track would read
                // frames from arbitrary file bytes.
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    placed,
                    samples = n,
                    "mp4: stsc places fewer samples than stsz declares, dropping track"
                );
                damage.hit(declared_bytes(stbl, file_len));
                continue;
            }
            let stts = find_box(stbl, b"stts");
            let timed = stts.map_or(0, stts_samples);
            if timed < n as u64 {
                // `stts` is mandatory and must cover every sample (ISO/IEC 14496-12
                // §8.6.1); absent or short gives unmapped tail samples dur=0,
                // collapsing them onto one instant, so refuse both cases.
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    durations = timed,
                    samples = n,
                    "mp4: stts does not cover every sample, dropping track"
                );
                damage.hit(declared_bytes(stbl, file_len));
                continue;
            }
            // Entries the box lost start after the last held one. Its run holds to the end only if
            // the samples run out in the last chunk; else only its first chunk is certain.
            let stsc_cut = stsc_box.is_some_and(|b| be32(b, 4) as usize > held);
            let kept = match runs.last() {
                Some(&(entry, start, end, per))
                    if stsc_cut && entry + 1 == held && placed - n as u64 >= u64::from(per) =>
                {
                    let unsure = ((end - start - 1) as u64).saturating_mul(u64::from(per));
                    placed.saturating_sub(unsure).min(n as u64) as usize
                }
                _ => n,
            };
            let mut sizes = table.sizes(n);
            // Charged once walked, kept or not: a dropped track must not leave every later
            // one the same work.
            table_left = table_left.saturating_sub(n);
            if table.fixed {
                fixed_left = fixed_left.saturating_sub(n);
            }
            let left_out = sizes.sum_from(kept, n);
            if let Sizes::Each(sizes) = &mut sizes {
                sizes.truncate(kept);
            }
            let n = kept;
            let (used, chunks) = used_chunks(&runs, n, |i| chunks.at(i));
            let mut samples = TrackTables {
                track: track_idx,
                n,
                sizes,
                runs: used,
                chunks,
                stts: Vec::new(),
                ctts: Vec::new(),
                sync: None,
                edit_ticks: 0,
                timescale,
            };
            // Samples that cannot be read are counted here and left out by `read`.
            let mut at = At::default();
            let (mut in_file, mut cut, mut cut_bytes) = (0u64, 0u64, 0u64);
            while let Some(s) = samples.next(&mut at) {
                let size = u64::from(s.size);
                if s.readable(file_len) {
                    in_file = in_file.saturating_add(size);
                } else {
                    cut += 1;
                    cut_bytes = cut_bytes.saturating_add(size.min(file_len));
                }
            }
            if in_file > bytes_left {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    bytes = in_file,
                    "mp4: samples overlap beyond the file size limit, dropping track"
                );
                damage.hit(declared_bytes(stbl, file_len));
                continue;
            }
            if cut > 0 {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    samples = cut,
                    bytes = cut_bytes,
                    "mp4: samples end past the file or are too large; they are left out"
                );
                damage.hit(cut_bytes);
            }
            let first = samples.next(&mut At::default());
            if let (DiscStream::Audio(a), Some(first)) = (&mut stream, &first) {
                let found = match a.codec {
                    // ISO 11172-3 layer field: `Mp3` from the esds OTI covers Layers I-III.
                    Codec::Mp3 => mpeg_audio_layer(&mut file, file_len, first.offset),
                    // A `dtsh`, `dtsl` or `mp4a` entry does not say which DTS: the first sample
                    // does.
                    Codec::Dts if dts_hd != Some(false) => {
                        dts_hd_variant(&mut file, file_len, first.offset, first.size)
                    }
                    _ => Ok(None),
                };
                match found {
                    Ok(codec) => a.codec = codec.unwrap_or(a.codec),
                    Err(e) => {
                        tracing::warn!(
                            target: "mux",
                            track = track_idx,
                            codec = ?a.codec,
                            error = %e,
                            "mp4: the first audio sample could not be read; the codec is the \
                             one its sample entry states"
                        );
                        damage.hit(0);
                    }
                }
            }
            // `stsc` is not empty here, so its header is whole.
            if stsc_cut {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    held,
                    kept = n,
                    "mp4: stsc is cut short; samples it does not place are left out"
                );
                damage.hit(left_out.min(file_len));
            }
            let other = other_description_samples(stsd, stsc_box, &runs).min(n as u64);
            if other != 0 {
                // Entries differing only in `btrt` or `colr` count too.
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    samples = other,
                    "mp4: samples use another sample description; the first one's \
                     configuration is applied"
                );
                damage.hit(0);
            }
            samples.stts = timing_runs(stts, n, |delta| delta);
            // The bytes of a kept track only.
            bytes_left -= in_file;
            if let DiscStream::Video(v) = &mut stream {
                v.frame_rate = frame_rate_from_stts(timescale, &samples.stts);
            }
            let ticks = (samples.stts.iter()).map(|&(c, d)| u64::from(c) * u64::from(d));
            let track_secs = ticks.sum::<u64>() as f64 / timescale as f64;
            title.duration_secs = title.duration_secs.max(track_secs);
            let ctts_box = find_box(stbl, b"ctts");
            // Version 0 offsets are unsigned and version 1 signed; the bit-cast reads both.
            samples.ctts = timing_runs(ctts_box, n, |offset| offset as i32);
            let offsets = covered(&samples.ctts);
            if ctts_box.is_some() && offsets < n as u64 {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    offsets,
                    samples = n,
                    "mp4: ctts does not cover every sample, assuming no offset for the rest"
                );
                damage.hit(0);
            }
            let stss = find_box(stbl, b"stss");
            let mut sync = stss.map(|b| parse_stss(b, n));
            if let (Some(b), Some(set)) = (stss, &mut sync) {
                let held = b.len().saturating_sub(8) / 4;
                if b.len() < 8 || held < (be32(b, 4) as usize).min(n) {
                    tracing::warn!(
                        target: "mux",
                        track = track_idx,
                        "mp4: stss is cut short; sync samples are missing"
                    );
                    damage.hit(0);
                    set.insert(1);
                }
                // Decoding starts at the first sample; without one sync sample a sink that
                // waits for a keyframe stores nothing. An empty table is legal, not damage.
                if set.is_empty() && n > 0 {
                    tracing::warn!(
                        target: "mux",
                        track = track_idx,
                        "mp4: stss names no sync sample; the first sample is taken as one"
                    );
                    if be32(b, 4) != 0 {
                        damage.hit(0);
                    }
                    set.insert(1);
                }
            }
            if hides(stbl, &[b"stss", b"ctts"]) {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    "mp4: a damaged box hides sync or composition times"
                );
                damage.hit(0);
            }

            // Edit list (ISO/IEC 14496-12 §8.6.5 `edts` / §8.6.6 `elst`): presentation
            // timeline != media timeline. Ignoring it starts every track at media time
            // 0, silently shifting tracks with an encoder-delay/A-V-offset edit.
            let edts = find_box(trak, b"edts");
            let elst = edts.and_then(|e| find_box(e, b"elst"));
            let entries = elst.map_or_else(Vec::new, parse_elst);
            let cut = hides(trak, &[b"edts"])
                || edts.is_some_and(|e| hides(e, &[b"elst"]))
                || elst.is_some_and(|b| {
                    b.len() < 8 || entries.len() < (be32(b, 4) as usize).min(MAX_ELST_ENTRIES)
                });
            let unscaled = movie_timescale.is_none()
                && entries.first().is_some_and(|&(d, t, _)| t < 0 && d > 0);
            if cut {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    "mp4: the edit list is cut short; the track may be out of sync"
                );
            }
            // `elst_offset_ticks` says why for an unscaled one.
            if cut || unscaled {
                damage.hit(0);
            }
            samples.sync = sync;
            samples.edit_ticks = elst_offset_ticks(&entries, movie_timescale, timescale, track_idx);
            tracks.push(samples);

            // A coded size the resolution does not stand for is carried to a remux.
            if let DiscStream::Video(v) = &stream {
                let (w, h) = (u32::from(width), u32::from(height));
                let coded = (w, crate::mux::decode_ts::picture_lines(w, h));
                if width != 0 && height != 0 && v.resolution.pixels() != Some(coded) {
                    let coded = (
                        w,
                        crate::mux::decode_ts::shown_lines(w, h, v.display_aspect),
                    );
                    title.selection_evidence.declared.push(DeclaredTrack {
                        pid: v.pid,
                        default: false,
                        pixels: Some(coded),
                        field_order: None,
                        sample_rate_hz: None,
                        channels: None,
                        unread: false,
                    });
                }
            }
            title.streams.push(stream);
            codec_privates.push(config);
            track_idx += 1;
        }

        let mut unread_fragments = false;
        if find_box(&moov, b"mvex").is_some() {
            if tracks.is_empty() {
                tracing::warn!(
                    target: "mux",
                    "mp4: fragmented file; samples in moof boxes are not read"
                );
                unread_fragments = true;
            } else {
                tracing::warn!(
                    target: "mux",
                    "mp4: mvex present; any samples in moof boxes are not read"
                );
                damage.hit(0);
            }
        }

        // A file with nothing but unknown codecs is not one this reader can read.
        if !title.streams.iter().any(is_known) {
            return Err(crate::error::Error::Mp4Invalid.into());
        }
        title.codec_privates = codec_privates;

        // Emitted in global decode order so the consumer sees interleaved frames.
        let plan = Plan::new(&tracks);

        Ok(Self {
            file,
            file_len,
            title,
            tracks,
            plan,
            damage,
            unread_fragments,
        })
    }
}

fn is_known(s: &DiscStream) -> bool {
    let codec = match s {
        DiscStream::Video(v) => v.codec,
        DiscStream::Audio(a) => a.codec,
        DiscStream::Subtitle(s) => s.codec,
    };
    !matches!(codec, Codec::Unknown(_))
}

// Whether a `trak`'s first sample entry is one this reader maps.
fn mapped_entry(trak: &[u8]) -> bool {
    find_box(trak, b"mdia")
        .and_then(|b| find_box(b, b"minf"))
        .and_then(|b| find_box(b, b"stbl"))
        .and_then(|b| find_box(b, b"stsd"))
        .is_some_and(|b| parse_stsd(b).is_some())
}

// Bytes a track's size table states, never more than the file holds.
fn declared_bytes(stbl: &[u8], file_len: u64) -> u64 {
    let sum = |sizes: Vec<u32>| sizes.into_iter().map(u64::from).sum::<u64>();
    let total = match (find_box(stbl, b"stsz"), find_box(stbl, b"stz2")) {
        (Some(b), _) if b.len() >= 12 => {
            let count = be32(b, 8);
            match be32(b, 4) {
                0 => b[12..]
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .take(count as usize)
                    .map(|c| u64::from(be32(c, 0)))
                    .sum::<u64>(),
                size => u64::from(size).saturating_mul(u64::from(count)),
            }
        }
        (None, Some(b)) => sum(parse_stz2(b, MAX_SAMPLE_COUNT)),
        _ => 0,
    };
    total.min(file_len)
}

impl<R: Read + Seek + Send> PesSource for Mp4Reader<R> {
    fn read(&mut self) -> io::Result<Option<PesFrame>> {
        let s = loop {
            match self.plan.pop(&self.tracks) {
                Some(s) if s.readable(self.file_len) => break s,
                // Counted at open.
                Some(_) => {}
                None if self.unread_fragments => {
                    return Err(crate::error::Error::Mp4Invalid.into());
                }
                None => return Ok(None),
            }
        };
        self.file.seek(SeekFrom::Start(s.offset))?;
        let mut data = vec![0u8; s.size as usize];
        self.file.read_exact(&mut data)?;
        Ok(Some(PesFrame {
            discard_padding_ns: 0,
            track: s.track,
            pts: s.pts_ns,
            keyframe: s.keyframe,
            data,
            duration_ns: None,
            source: None,
            coding: None,
        }))
    }

    fn info(&self) -> &DiscTitle {
        &self.title
    }

    fn errors(&self) -> u64 {
        self.damage.errors
    }

    fn lost_bytes(&self) -> u64 {
        self.damage.bytes
    }

    fn codec_private(&self, track: usize) -> Option<Vec<u8>> {
        self.title.codec_privates.get(track).and_then(|c| c.clone())
    }
}

// ── box tree navigation ──────────────────────────────────────────────────────

// A file that ends inside a box header is malformed; any other read error is reported as is.
fn header_err(e: io::Error) -> io::Error {
    if e.kind() == io::ErrorKind::UnexpectedEof {
        crate::error::Error::Mp4Invalid.into()
    } else {
        e
    }
}

/// Read top-level boxes until `moov`, returning its payload (after the header).
/// Skips over `ftyp`/`mdat`/etc. via seek; samples are read later by offset.
fn read_moov<R: Read + Seek>(file: &mut R) -> io::Result<Vec<u8>> {
    let file_end = file.seek(SeekFrom::End(0))?;
    file.seek(SeekFrom::Start(0))?;
    // Top-level boxes read while looking for `moov`; a real file has a handful.
    const MAX_TOP_BOXES: usize = 1 << 16;
    let mut pos = 0u64;
    for _ in 0..MAX_TOP_BOXES {
        let mut hdr = [0u8; 8];
        file.read_exact(&mut hdr).map_err(header_err)?;
        let size32 = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
        let btype = [hdr[4], hdr[5], hdr[6], hdr[7]];
        // Total box size INCLUDING the header. `size==1` → 64-bit largesize in the
        // next 8 bytes (16-byte header); `size==0` → the box runs to end of file.
        let box_size: u64 = match size32 {
            1 => {
                let mut ext = [0u8; 8];
                file.read_exact(&mut ext).map_err(header_err)?;
                u64::from_be_bytes(ext)
            }
            0 => file_end.saturating_sub(pos),
            n => n as u64,
        };
        let header_len: u64 = if size32 == 1 { 16 } else { 8 };
        // A box must contain at least its header and not run past EOF; this also
        // guarantees forward progress so a crafted size < 8 can't spin the loop.
        // checked_add stops a 64-bit largesize near u64::MAX from wrapping past the guard.
        if box_size < header_len || pos.checked_add(box_size).is_none_or(|end| end > file_end) {
            return Err(crate::error::Error::Mp4Invalid.into());
        }
        if &btype == b"moov" {
            let payload_len = box_size - header_len;
            // Absolute cap independent of the (sparse-file-inflatable) length.
            if payload_len > MAX_ALLOC_BYTES {
                return Err(crate::error::Error::Mp4Invalid.into());
            }
            let mut buf = vec![0u8; payload_len as usize];
            file.read_exact(&mut buf)?;
            return Ok(buf);
        }
        pos += box_size;
        file.seek(SeekFrom::Start(pos))?;
    }
    Err(crate::error::Error::Mp4Invalid.into())
}

/// The first child box of `payload` with the given type — returns its payload
/// (bytes after the 8-byte header). One level.
fn find_box<'a>(payload: &'a [u8], want: &[u8; 4]) -> Option<&'a [u8]> {
    // cap=1: a single lookup only needs the first match, so a crafted payload
    // packed with millions of tiny boxes can't force a huge transient match Vec
    // before `.next()` throws all but one entry away.
    find_boxes_capped(payload, want, 1).into_iter().next()
}

// All child boxes of `payload` with the given type, stopping after `cap`
// matches so a crafted payload of minimum-size boxes can't force an
// oversized Vec. Pass `usize::MAX` for "all matches".
fn find_boxes_capped<'a>(payload: &'a [u8], want: &[u8; 4], cap: usize) -> Vec<&'a [u8]> {
    let mut out = Vec::new();
    let mut pos = 0;
    while out.len() < cap
        && let Some((kind, body, end)) = child_at(payload, pos)
    {
        if &kind == want {
            out.push(body);
        }
        pos = end;
    }
    out
}

// The child box at `pos`: its type, its payload and where it ends. `None` at the end, or when
// its size (ISO/IEC 14496-12 4.2: 1 = 64-bit, 0 = to the end) is below its header or past
// `payload`. Checked arithmetic: a 64-bit size near the maximum must not wrap.
fn child_at(payload: &[u8], pos: usize) -> Option<([u8; 4], &[u8], usize)> {
    let head = payload.get(pos..pos.checked_add(8)?)?;
    let (size, header) = match be32(head, 0) {
        1 => {
            let large = payload.get(pos + 8..pos + 16)?;
            let large = (u64::from(be32(large, 0)) << 32) | u64::from(be32(large, 4));
            (usize::try_from(large).ok()?, 16)
        }
        0 => (payload.len() - pos, 8),
        n => (n as usize, 8),
    };
    let end = pos.checked_add(size)?;
    if size < header || end > payload.len() {
        return None;
    }
    let kind = [head[4], head[5], head[6], head[7]];
    Some((kind, &payload[pos + header..end], end))
}

// What the walk of `payload` cannot reach: everything from the first child with an impossible
// size. Fewer than 8 trailing bytes are padding.
fn unread_tail(payload: &[u8]) -> &[u8] {
    let mut pos = 0;
    while let Some((_, _, end)) = child_at(payload, pos) {
        pos = end;
    }
    let tail = &payload[pos..];
    if tail.len() < 8 { &[] } else { tail }
}

// Whether the unreachable part of `payload` names one of `kinds`.
fn hides(payload: &[u8], kinds: &[&[u8; 4]]) -> bool {
    let tail = unread_tail(payload);
    (kinds.iter()).any(|k| memchr::memmem::find(tail, k.as_slice()).is_some())
}

fn be32(b: &[u8], o: usize) -> u32 {
    u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}
fn be16(b: &[u8], o: usize) -> u16 {
    u16::from_be_bytes([b[o], b[o + 1]])
}

/// mvhd (version 0/1) → movie timescale (ISO/IEC 14496-12 §8.2.2).
fn mvhd_timescale(b: &[u8]) -> Option<u32> {
    let version = b.first().copied()?;
    if version == 1 {
        // version(1)+flags(3) creation(8) modification(8) timescale(4) ...
        (b.len() >= 24).then(|| be32(b, 20))
    } else {
        // version(1)+flags(3) creation(4) modification(4) timescale(4) ...
        (b.len() >= 16).then(|| be32(b, 12))
    }
}

// Upper bound on parsed `elst` entries: only the leading empty edits and the
// FIRST non-empty edit matter, so a cap keeps a crafted `moov` from turning
// a box into a larger Vec than the box itself.
const MAX_ELST_ENTRIES: usize = 1024;

// One `elst` entry: `(segment_duration, media_time, media_rate_integer)`.
type EditListEntry = (u64, i64, i16);

// Parse an `elst` payload (ISO/IEC 14496-12 §8.6.6), clamped by the box's
// own bytes and by `MAX_ELST_ENTRIES`. Version 1 entries are 20 bytes
// (u64+i64+i16+i16); version 0 uses 32-bit duration/time (12 bytes).
fn parse_elst(b: &[u8]) -> Vec<EditListEntry> {
    // `<`↔`<=` here is equivalent, not a coverage gap: at `b.len() == 8` falling
    // through computes `available = (b.len() - 8) / entry_size = 0`, floors `n`
    // to 0, and returns `Vec::new()` either way (confirmed via mutation testing).
    if b.len() < 8 {
        return Vec::new();
    }
    let version = b[0];
    let entry_size = if version == 1 { 20 } else { 12 };
    let declared = be32(b, 4) as usize;
    let available = (b.len() - 8) / entry_size;
    let n = declared.min(available).min(MAX_ELST_ENTRIES);
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let o = 8 + i * entry_size;
        let (seg, media_time, rate_off) = if version == 1 {
            let seg = u64::from_be_bytes([
                b[o],
                b[o + 1],
                b[o + 2],
                b[o + 3],
                b[o + 4],
                b[o + 5],
                b[o + 6],
                b[o + 7],
            ]);
            let mt = i64::from_be_bytes([
                b[o + 8],
                b[o + 9],
                b[o + 10],
                b[o + 11],
                b[o + 12],
                b[o + 13],
                b[o + 14],
                b[o + 15],
            ]);
            (seg, mt, 16)
        } else {
            (be32(b, o) as u64, be32(b, o + 4) as i32 as i64, 8)
        };
        let rate = be16(b, o + rate_off) as i16;
        out.push((seg, media_time, rate));
    }
    out
}

// Presentation-time offset an edit list imposes on a track's samples, in MEDIA timescale ticks:
// (sum of leading empty segment_durations) minus the first non-empty edit's media_time.
fn elst_offset_ticks(
    entries: &[EditListEntry],
    movie_timescale: Option<u32>,
    media_timescale: u32,
    track_idx: usize,
) -> i64 {
    let mut empty_movie_ticks: u64 = 0;
    let mut trim_media_ticks: i64 = 0;
    let mut media_edits = 0usize;
    let mut odd_rate = false;

    for &(segment_duration, media_time, rate) in entries {
        if media_time < 0 {
            // Empty edit: blank presentation time. Only the ones BEFORE the first
            // media edit shift this track's start.
            if media_edits == 0 {
                empty_movie_ticks = empty_movie_ticks.saturating_add(segment_duration);
            }
            continue;
        }
        media_edits += 1;
        if media_edits == 1 {
            trim_media_ticks = media_time;
            odd_rate = rate != 1;
        }
    }

    // `media_edits`/`odd_rate` are read ONLY by this `if` to decide whether to log;
    // they don't feed the return value, so mutating this condition (expected to
    // survive mutation testing) only changes whether the warning fires — same shape below.
    if media_edits > 1 || odd_rate {
        tracing::warn!(
            target: "mux",
            track = track_idx,
            media_edits,
            odd_rate,
            "mp4: edit list describes a timeline richer than a constant shift \
             (several media edits, or a rate other than 1); only the leading edit \
             is applied and the remainder of the presentation timeline is not"
        );
    }

    // An empty edit's duration is in MOVIE ticks; convert to media ticks before
    // subtracting the media-timescale trim. i128 so neither product overflows.
    let delay_media_ticks = match movie_timescale {
        Some(mts) if empty_movie_ticks > 0 => {
            ((empty_movie_ticks as i128 * media_timescale as i128) / mts as i128)
                .clamp(0, i64::MAX as i128) as i64
        }
        Some(_) => 0,
        None => {
            // Same shape as the `media_edits > 1 || odd_rate` guard above: this arm
            // returns 0 no matter what, so mutating this comparison only changes
            // whether the warning below fires, never the return value.
            if empty_movie_ticks > 0 {
                tracing::warn!(
                    target: "mux",
                    track = track_idx,
                    "mp4: edit list has an empty edit but the movie timescale is \
                     absent or zero, so its delay cannot be converted to media \
                     ticks; the delay is not applied"
                );
            }
            0
        }
    };

    delay_media_ticks.saturating_sub(trim_media_ticks)
}

/// mdhd (version 0/1) → media timescale.
fn mdhd_timescale(b: &[u8]) -> Option<u32> {
    let version = b.first().copied()?;
    if version == 1 {
        // version(1)+flags(3) creation(8) modification(8) timescale(4) ...
        (b.len() >= 24).then(|| be32(b, 20))
    } else {
        // creation(4) modification(4) timescale(4) ...
        (b.len() >= 16).then(|| be32(b, 12))
    }
}

/// mdhd language (5-bit packed ISO 639-2) → lowercase 3-letter code.
fn mdhd_language(b: &[u8]) -> Option<String> {
    let version = b.first().copied()?;
    // v0: vflags(4)+creation(4)+modification(4)+timescale(4)+duration(4) = 20.
    // v1: creation/modification/duration are 64-bit → vflags(4)+8+8+4+8 = 32.
    let off = if version == 1 { 32 } else { 20 };
    if b.len() < off + 2 {
        return None;
    }
    let packed = be16(b, off);
    let c0 = ((packed >> 10) & 0x1F) as u8 + 0x60;
    let c1 = ((packed >> 5) & 0x1F) as u8 + 0x60;
    let c2 = (packed & 0x1F) as u8 + 0x60;
    let s: String = [c0, c1, c2].iter().map(|&c| c as char).collect();
    if s.chars().all(|c| c.is_ascii_lowercase()) {
        Some(s)
    } else {
        None
    }
}

/// hdlr → handler_type fourcc ('vide' / 'soun').
fn hdlr_type(b: &[u8]) -> Option<[u8; 4]> {
    // version+flags(4) pre_defined(4) handler_type(4) ...
    (b.len() >= 12).then(|| [b[8], b[9], b[10], b[11]])
}

// tkhd display size (16.16 fixed point), both non-zero.
fn tkhd_size(b: &[u8]) -> Option<(u32, u32)> {
    let at = if *b.first()? == 1 { 88 } else { 76 };
    if b.len() < at + 8 {
        return None;
    }
    let (w, h) = (be32(b, at) >> 16, be32(b, at + 4) >> 16);
    (w != 0 && h != 0).then_some((w, h))
}

// Display shape as a reduced `(w, h)` when it differs from the writer's pixel grid for
// `res`: from `pasp`, else `tkhd`, else the coded size.
fn display_aspect(
    (width, height): (u16, u16),
    pasp: Option<(u32, u32)>,
    tkhd: Option<(u32, u32)>,
    res: Resolution,
) -> Option<(u32, u32)> {
    let (w, h) = match (pasp, tkhd) {
        (Some((hs, vs)), _) => (
            u64::from(width) * u64::from(hs),
            u64::from(height) * u64::from(vs),
        ),
        (None, Some((w, h))) => (u64::from(w), u64::from(h)),
        (None, None) => (u64::from(width), u64::from(height)),
    };
    // No coded size means no shape to report.
    if width == 0 || height == 0 || w == 0 || h == 0 {
        return None;
    }
    let (bw, bh) = res.pixels()?;
    if u128::from(w) * u128::from(bh) == u128::from(bw) * u128::from(h) {
        return None;
    }
    let g = super::gcd(w, h);
    Some((u32::try_from(w / g).ok()?, u32::try_from(h / g).ok()?))
}

/// Decoded first sample entry of an `stsd` box.
struct StsdInfo {
    /// A configuration box was larger than MAX_CONFIG and is left out.
    config_over: bool,
    /// A damaged box hides colour, shape or Dolby Vision boxes behind it.
    hidden: bool,
    codec: Codec,
    width: u16,
    height: u16,
    /// Video `pasp` (hSpacing, vSpacing), both non-zero.
    pasp: Option<(u32, u32)>,
    config: Option<Vec<u8>>,
    /// Video `colr`/`nclx` or `nclc` colour tags, when present.
    cicp: Option<MeasuredCicp>,
    /// Video sample entry carries a Dolby Vision `dvcC`/`dvvC` config.
    dolby_vision: bool,
    channels: u16,
    /// Full-range and LFE channels, where the entry's configuration states them.
    layout: Option<(u16, u16)>,
    /// Integer sample rate (Hz) from the AudioSampleEntry 16.16 samplerate
    /// field (high 16 bits). `0` when absent/video — the caller then falls
    /// back to the mdhd media timescale.
    sample_rate: u32,
    /// DTS `ddts` DTSSamplingFrequency when present and non-zero.
    dts_max_rate: Option<u32>,
    /// `Some(dtsh|dtsl)` for a DTS entry; `None` otherwise.
    dts_hd: Option<bool>,
}

impl StsdInfo {
    // A sample entry this reader does not map: the track is still listed.
    fn unknown() -> Self {
        Self {
            config_over: false,
            hidden: false,
            codec: Codec::Unknown(0),
            width: 0,
            height: 0,
            pasp: None,
            config: None,
            cicp: None,
            dolby_vision: false,
            channels: 0,
            layout: None,
            sample_rate: 0,
            dts_max_rate: None,
            dts_hd: None,
        }
    }
}

/// stsd → codec + dimensions + codec_private + channel count (first entry).
fn parse_stsd(b: &[u8]) -> Option<StsdInfo> {
    // version+flags(4) entry_count(4) then the first sample entry box.
    // `< 8` vs `<= 8` is equivalent here: at `b.len() == 8` falling through makes
    // `entry` empty, and the next `entry.len() < 8` guard catches that too.
    if b.len() < 8 {
        return None;
    }
    let entry = &b[8..];
    if entry.len() < 8 {
        return None;
    }
    let size = be32(entry, 0) as usize;
    let fourcc = [entry[4], entry[5], entry[6], entry[7]];
    // `size` is untrusted: clamp to [8, entry.len()] so a declared size < 8 (or a
    // truncated entry) yields an empty body instead of panicking on `entry[8..<8]`.
    let body = &entry[8..size.clamp(8, entry.len())];

    let codec = match &fourcc {
        b"hvc1" | b"hev1" => Codec::Hevc,
        b"avc1" | b"avc3" => Codec::H264,
        b"ac-3" => Codec::Ac3,
        b"ec-3" => Codec::Ac3Plus,
        b"mp4a" => Codec::Aac,
        b"dtsc" | b"dtse" | b"dtsh" | b"dtsl" => Codec::Dts,
        _ => return None,
    };

    if matches!(codec, Codec::Hevc | Codec::H264) {
        // VisualSampleEntry: 6 reserved + 2 dri + 16 pre/reserved + width(2)
        // height(2) + 14 + 32 compressorname + 2 depth + 2 pre = 78 bytes, then
        // child boxes (hvcC/avcC, colr, …).
        if body.len() < 78 {
            return None;
        }
        let width = be16(body, 24);
        let height = be16(body, 26);
        let children = &body[78..];
        let found = find_box(children, b"hvcC").or_else(|| find_box(children, b"avcC"));
        let config = found.filter(|c| c.len() <= MAX_CONFIG).map(<[u8]>::to_vec);
        Some(StsdInfo {
            config_over: found.is_some_and(|c| c.len() > MAX_CONFIG),
            hidden: found.is_some() && hides(children, &[b"pasp", b"colr", b"dvcC", b"dvvC"]),
            codec,
            width,
            height,
            pasp: find_box(children, b"pasp")
                .filter(|p| p.len() >= 8)
                .map(|p| (be32(p, 0), be32(p, 4)))
                .filter(|&(h, v)| h != 0 && v != 0),
            config,
            // An ICC profile may sit beside the CICP codes, in either order.
            cicp: find_boxes_capped(children, b"colr", 16)
                .into_iter()
                .find_map(parse_colr),
            dolby_vision: find_box(children, b"dvcC").is_some()
                || find_box(children, b"dvvC").is_some(),
            channels: 0,
            layout: None,
            sample_rate: 0,
            dts_max_rate: None,
            dts_hd: None,
        })
    } else {
        // AudioSampleEntry (ISO/IEC 14496-12 §12.2.3): 28 bytes then children. Under
        // a v0 stsd, entry v1 is QuickTime (+16 bytes) and v2 has a float64 rate at
        // 32, u32 channels at 40, children at 64.
        let version = if b[0] == 0 && body.len() >= 28 {
            be16(body, 8)
        } else {
            0
        };
        let (channels, sample_rate, children) = match version {
            2 if body.len() >= 64 => {
                let rate = f64::from_bits(u64::from_be_bytes(body[32..40].try_into().ok()?));
                let rate = if rate.is_finite() && rate >= 1.0 && rate <= u32::MAX as f64 {
                    rate.round() as u32
                } else {
                    0
                };
                let ch = be32(body, 40).min(u16::MAX as u32) as u16;
                (ch, rate, 64)
            }
            // The 16.16 field's integer part; `audio_rate` falls back to mdhd.
            1 if body.len() >= 44 => (be16(body, 16), be16(body, 24) as u32, 44),
            _ if body.len() >= 28 => (be16(body, 16), be16(body, 24) as u32, 28),
            _ => (2, 0, body.len()),
        };
        // QuickTime puts the decoder settings, `esds` included, inside a `wave` box.
        let kids = &body[children..];
        let esds = (codec == Codec::Aac)
            .then(|| {
                find_box(kids, b"esds")
                    .or_else(|| find_box(kids, b"wave").and_then(|w| find_box(w, b"esds")))
                    .and_then(parse_esds)
            })
            .flatten();
        // objectTypeIndication per the MP4RA registry; 0x00/0xFF state nothing, so mp4a's
        // usual AAC.
        let (codec, config) = match esds {
            Some((0x69 | 0x6B, _)) => (Codec::Mp3, None),
            Some((0xA5, _)) => (Codec::Ac3, None),
            Some((0xA6, _)) => (Codec::Ac3Plus, None),
            Some((0xA9..=0xAC, _)) => (Codec::Dts, None),
            Some((0x40 | 0x66..=0x68 | 0x00 | 0xFF, asc)) => (codec, asc),
            Some(_) => (Codec::Unknown(0), None),
            None => (codec, None),
        };
        // ETSI TS 102 366 F.3/F.5: the entry's ChannelCount is ignored for AC-3/E-AC-3;
        // dac3/dec3 carry the real layout.
        let layout = match codec {
            Codec::Ac3 => find_box(&body[children..], b"dac3").and_then(ac3_channels),
            Codec::Ac3Plus => find_box(&body[children..], b"dec3").and_then(ec3_channels),
            // A mono ASC may be parametric stereo (14496-3 1.6.6), so the entry's count stands.
            Codec::Aac => config
                .as_deref()
                .filter(|c| c.first().is_some_and(|b| b >> 3 != 29))
                .and_then(super::audio::aac_config)
                .map(|(c, _)| c)
                .filter(|&c| c != 1)
                .map(|c| {
                    // Configurations of six channels and up hold one LFE.
                    let lfe = u16::from(c >= 6);
                    (c - lfe, lfe)
                }),
            _ => None,
        };
        let channels = layout.map_or(channels, |(full, lfe)| full + lfe);
        // ISO AudioSampleEntryV1 carries rates above 65535 in `srat`.
        let sample_rate = find_box(&body[children..], b"srat")
            .filter(|b| b.len() >= 8)
            .map_or(sample_rate, |b| be32(b, 4));
        // ETSI TS 102 114 E.2.2.3: DTSSamplingFrequency is the stream's maximum rate.
        // An unnameable rate stays Unknown; the entry holds only its family base.
        let dts_max_rate = match codec {
            Codec::Dts => find_box(&body[children..], b"ddts")
                .filter(|b| b.len() >= 4)
                .map(|b| be32(b, 0))
                .filter(|&hz| hz != 0),
            _ => None,
        };
        Some(StsdInfo {
            config_over: false,
            hidden: false,
            codec,
            width: 0,
            height: 0,
            pasp: None,
            config,
            cicp: None,
            dolby_vision: false,
            channels,
            layout,
            sample_rate,
            dts_max_rate,
            dts_hd: (codec == Codec::Dts && &fourcc != b"mp4a")
                .then_some(matches!(&fourcc, b"dtsh" | b"dtsl")),
        })
    }
}

// The track's layout: by name where the configuration states full-range and LFE channels,
// else by count.
fn audio_layout(channels: u16, layout: Option<(u16, u16)>) -> AudioChannels {
    // `channels` is an untrusted u16; saturate rather than wrap with `as u8`
    // (a crafted 256 would alias to 0/Mono).
    let total = AudioChannels::from_count(channels.min(u8::MAX as u16) as u8);
    layout
        .and_then(|(f, l)| {
            Some(AudioChannels::from_layout(
                f.try_into().ok()?,
                l.try_into().ok()?,
            ))
        })
        .filter(|c| *c != AudioChannels::Unknown)
        .unwrap_or(total)
}

// Sample rate from the entry rate and the mdhd timescale. The entry wins when
// it is known; a DTS-HD entry (`dts_hd`) holds the family base of a 2x/4x rate.
fn audio_rate(entry: u32, timescale: u32, dts_hd: Option<bool>) -> u32 {
    let known = |hz| SampleRate::from_hz(hz) != SampleRate::Unknown;
    if matches!(entry, 0 | 1 | 0xFFFF) {
        return timescale;
    }
    let is = |k: u32| entry.checked_mul(k) == Some(timescale) && known(timescale);
    let wider = match dts_hd {
        Some(hd) => hd && (is(2) || is(4)),
        None => {
            !known(entry)
                && timescale > 0xFFFF
                && known(timescale)
                && (timescale.is_multiple_of(entry) || entry == timescale & 0xFFFF)
        }
    };
    if wider { timescale } else { entry }
}

/// Read an MPEG-4 expandable descriptor length (ISO/IEC 14496-1), advancing `pos`.
/// Each byte contributes 7 bits, continued while the high bit is set (max 4 bytes).
fn read_descriptor_len(b: &[u8], pos: &mut usize) -> usize {
    let mut len = 0usize;
    for _ in 0..4 {
        let Some(&byte) = b.get(*pos) else { break };
        *pos += 1;
        // `|`↔`^` is equivalent here (same shape as `audio.rs`'s `BitReader::read`):
        // `len << 7` has zeros in its low 7 bits and `byte & 0x7F` is masked to
        // exactly those bits, so the operands never share a set bit.
        len = (len << 7) | (byte & 0x7F) as usize;
        if byte & 0x80 == 0 {
            break;
        }
    }
    len
}

/// esds → AAC AudioSpecificConfig (the A_AAC CodecPrivate), or `None`.
#[cfg(test)]
fn parse_esds_asc(b: &[u8]) -> Option<Vec<u8>> {
    parse_esds(b).and_then(|(_, asc)| asc)
}

/// esds → (objectTypeIndication, AudioSpecificConfig if present). Walks
/// ES_Descriptor(0x03) → DecoderConfigDescriptor(0x04) → DecoderSpecificInfo(0x05).
/// Fully bounds-checked: a malformed/truncated esds returns None, never panics.
fn parse_esds(b: &[u8]) -> Option<(u8, Option<Vec<u8>>)> {
    // esds is a FullBox: version+flags(4), then the ES_Descriptor.
    let mut pos = 4;
    if *b.get(pos)? != 0x03 {
        return None;
    }
    pos += 1;
    read_descriptor_len(b, &mut pos); // ES_Descriptor length (unused)
    pos += 2; // ES_ID
    let flags = *b.get(pos)?;
    pos += 1;
    if flags & 0x80 != 0 {
        pos += 2; // streamDependenceFlag → dependsOn_ES_ID
    }
    if flags & 0x40 != 0 {
        // URL_flag → URLlength(1) + URLstring
        pos += 1 + *b.get(pos)? as usize;
    }
    if flags & 0x20 != 0 {
        pos += 2; // OCRstreamFlag → OCR_ES_Id
    }
    if *b.get(pos)? != 0x04 {
        return None; // DecoderConfigDescriptor
    }
    pos += 1;
    read_descriptor_len(b, &mut pos);
    let oti = *b.get(pos)?;
    // objectTypeIndication(1) + streamType/bufferSizeDB(4) + maxBitrate(4) + avgBitrate(4)
    pos += 13;
    if b.get(pos) != Some(&0x05) {
        return Some((oti, None)); // no DecoderSpecificInfo
    }
    pos += 1;
    let asc_len = read_descriptor_len(b, &mut pos);
    let asc = pos
        .checked_add(asc_len)
        .filter(|&end| asc_len != 0 && end <= b.len())
        .map(|end| b[pos..end].to_vec());
    Some((oti, asc))
}

/// dac3 → (full-range, LFE) channels.
fn ac3_channels(b: &[u8]) -> Option<(u16, u16)> {
    // fscod(2) bsid(5) bsmod(3) acmod(3) lfeon(1) bit_rate_code(5) reserved(5)
    let b1 = *b.get(1)?;
    Some((
        u16::from(super::audio::ACMOD_CHANNELS[usize::from((b1 >> 3) & 7)]),
        u16::from((b1 >> 2) & 1),
    ))
}

/// dec3 → (full-range, LFE) channels of the first independent substream plus any dependent
/// substreams' `chan_loc` (each pair bit adds 2, each single 1, LFE2 one LFE).
fn ec3_channels(b: &[u8]) -> Option<(u16, u16)> {
    // data_rate(13) num_ind_sub(3), then fscod(2) bsid(5) res(1) asvc(1) bsmod(3)
    // acmod(3) lfeon(1) res(3) num_dep_sub(4) chan_loc-or-res(9 | 1).
    let b3 = *b.get(3)?;
    let mut full = u16::from(super::audio::ACMOD_CHANNELS[usize::from((b3 >> 1) & 7)]);
    let mut lfe = u16::from(b3 & 1);
    let b4 = *b.get(4)?;
    if (b4 >> 1) & 0x0F != 0 {
        let loc = ((b4 as u16 & 1) << 8) | *b.get(5)? as u16;
        let lfe2 = (loc >> 8) & 1;
        full += super::audio::chan_loc_channels(loc) - lfe2;
        lfe += lfe2;
    }
    Some((full, lfe))
}

/// colr → CICP triple for the colour type `nclx`, or QuickTime's `nclc`, which has no range
/// byte (read as limited).
fn parse_colr(b: &[u8]) -> Option<MeasuredCicp> {
    // type(4) primaries(2) transfer(2) matrix(2), then in `nclx` full_range(1 bit)
    let full_range = match b.get(..4)? {
        b"nclx" => b.get(10)? & 0x80 != 0,
        b"nclc" if b.len() >= 10 => false,
        _ => return None,
    };
    let code = |o| be16(b, o).min(u8::MAX as u16) as u8;
    Some(MeasuredCicp {
        primaries: code(4),
        transfer: code(6),
        matrix: code(8),
        range: if full_range { 2 } else { 1 },
    })
}

fn hdr_from_cicp(cicp: Option<MeasuredCicp>, dolby_vision: bool) -> HdrFormat {
    if dolby_vision {
        return HdrFormat::DolbyVision;
    }
    cicp.map_or(HdrFormat::Sdr, |c| hdr_from_transfer(c.transfer))
}

/// Codec from the layer bits of the MPEG audio frame header at `offset`: Layer II is
/// `Mp2`, Layer III `Mp3`; Layer I or no header gives `None` (caller keeps its label).
fn mpeg_audio_layer<R: Read + Seek>(
    file: &mut R,
    file_len: u64,
    offset: u64,
) -> io::Result<Option<Codec>> {
    if offset.checked_add(2).is_none_or(|end| end > file_len) {
        return Ok(None);
    }
    file.seek(SeekFrom::Start(offset))?;
    let mut h = [0u8; 2];
    file.read_exact(&mut h)?;
    if h[0] != 0xFF || h[1] & 0xE0 != 0xE0 {
        return Ok(None);
    }
    Ok(match (h[1] >> 1) & 3 {
        2 => Some(Codec::Mp2),
        1 => Some(Codec::Mp3),
        _ => None,
    })
}

// The DTS-HD variant of the sample at `offset`, from its first 64 KiB.
fn dts_hd_variant<R: Read + Seek>(
    file: &mut R,
    file_len: u64,
    offset: u64,
    size: u32,
) -> io::Result<Option<Codec>> {
    let len = size.min(64 << 10);
    if (offset.checked_add(u64::from(len))).is_none_or(|end| end > file_len) {
        return Ok(None);
    }
    file.seek(SeekFrom::Start(offset))?;
    let mut au = vec![0u8; len as usize];
    file.read_exact(&mut au)?;
    Ok(super::audio::dts_hd_codec(&au))
}

/// Nearest standard frame rate (the muxer's table) to the mean `stts` delta, else `Unknown`.
// Mean over deltas within 1 tick of the median: a 1 kHz timescale rounds 41.708 ms frames
// to a 41/42 ms pattern, while one long final sample must not skew the rate.
fn frame_rate_from_stts(timescale: u32, runs: &[(u32, u32)]) -> FrameRate {
    let mut hist: std::collections::BTreeMap<u64, u64> = std::collections::BTreeMap::new();
    for &(count, d) in runs.iter().filter(|&&(count, d)| count > 0 && d > 0) {
        *hist.entry(d.into()).or_default() += u64::from(count);
    }
    let total: u64 = hist.values().sum();
    if total == 0 {
        return FrameRate::Unknown;
    }
    let mut seen = 0;
    let mut median = 0;
    for (&d, &c) in &hist {
        seen += c;
        if seen * 2 > total {
            median = d;
            break;
        }
    }
    let (n, sum) = hist
        .iter()
        .filter(|&(&d, _)| d.abs_diff(median) <= 1)
        .fold((0u64, 0u64), |(n, s), (&d, &c)| (n + c, s + d * c));
    let fps = timescale as f64 * n as f64 / sum as f64;
    let rate_ok = |r: f64| (fps - r).abs() <= r * 0.001;
    match super::nearest_std_rate(fps).filter(|&(ts, dur)| rate_ok(ts as f64 / dur as f64)) {
        Some((24000, 1001)) => FrameRate::F23_976,
        Some((24, 1)) => FrameRate::F24,
        Some((25, 1)) => FrameRate::F25,
        Some((30000, 1001)) => FrameRate::F29_97,
        Some((30, 1)) => FrameRate::F30,
        Some((50, 1)) => FrameRate::F50,
        Some((60000, 1001)) => FrameRate::F59_94,
        Some((60, 1)) => FrameRate::F60,
        _ => FrameRate::Unknown,
    }
}

/// stsz → the sizes of a table that lists each sample's.
fn parse_stsz(b: &[u8], max: usize) -> Vec<u32> {
    if b.len() < 12 {
        return Vec::new();
    }
    // `count` is untrusted; clamp to the caller's remaining sample budget so neither
    // a single 0xFFFFFFFF nor many crafted tracks can over-allocate (see from_reader).
    let count = (be32(b, 8) as usize).min(max);
    // Each entry is 4 bytes; `count` also can't exceed what the box actually holds.
    let mut out = Vec::with_capacity(count.min((b.len() - 12) / 4));
    for i in 0..count {
        let o = 12 + i * 4;
        if o + 4 > b.len() {
            break;
        }
        out.push(be32(b, o));
    }
    out
}

/// stz2 (compact sample sizes, field size 4 / 8 / 16 bits) → per-sample sizes.
fn parse_stz2(b: &[u8], max: usize) -> Vec<u32> {
    if b.len() < 12 {
        return Vec::new();
    }
    let field_size = b[7] as usize;
    if !matches!(field_size, 4 | 8 | 16) {
        return Vec::new();
    }
    let count = (be32(b, 8) as usize).min(max);
    let body = &b[12..];
    // `count` entries of `field_size` bits can't exceed the box body.
    let mut out = Vec::with_capacity(count.min(body.len() * 8 / field_size));
    for i in 0..count {
        let size = match field_size {
            4 => body
                .get(i / 2)
                .map(|&v| u32::from(if i % 2 == 0 { v >> 4 } else { v & 0xF })),
            8 => body.get(i).map(|&v| u32::from(v)),
            _ => body
                .get(i * 2..i * 2 + 2)
                .map(|v| u32::from(u16::from_be_bytes([v[0], v[1]]))),
        };
        let Some(size) = size else { break };
        out.push(size);
    }
    out
}

// The `stsz`/`stz2` of a track, before anything is expanded.
struct SizeTable<'a> {
    body: &'a [u8],
    compact: bool,
    // One size for every sample: the count is not backed by a table.
    fixed: bool,
    // A whole `stsz`/`stz2` header was found.
    present: bool,
    declared: usize,
    held: usize,
}

impl<'a> SizeTable<'a> {
    fn of(stbl: &'a [u8]) -> Self {
        let (body, compact) = match find_box(stbl, b"stsz") {
            Some(b) => (b, false),
            None => find_box(stbl, b"stz2").map_or((&[][..], false), |b| (b, true)),
        };
        let (fixed, declared, held) = if body.len() < 12 {
            (false, 0, 0)
        } else {
            let declared = be32(body, 8) as usize;
            let entries = body.len() - 12;
            match (compact, body[7]) {
                (false, _) if be32(body, 4) != 0 => (true, declared, usize::MAX),
                (false, _) => (false, declared, entries / 4),
                (true, bits @ (4 | 8 | 16)) => (false, declared, entries * 8 / usize::from(bits)),
                (true, _) => (false, declared, 0),
            }
        };
        Self {
            body,
            compact,
            fixed,
            present: body.len() >= 12,
            declared,
            held,
        }
    }

    // The sizes of the first `n` samples; `n` is at most `declared` and `held`.
    fn sizes(&self, n: usize) -> Sizes {
        if self.compact {
            Sizes::Each(parse_stz2(self.body, n))
        } else if self.fixed {
            Sizes::One(be32(self.body, 4))
        } else {
            Sizes::Each(parse_stsz(self.body, n))
        }
    }
}

// The whole `stride`-byte entries a counted table holds, at most as many as it declares.
fn table_entries(b: &[u8], stride: usize) -> &[u8] {
    // `< 8` vs `<= 8` is equivalent: at `b.len() == 8` no entry is held either way.
    if b.len() < 8 {
        return &[];
    }
    let held = (be32(b, 4) as usize).min((b.len() - 8) / stride);
    &b[8..8 + held * stride]
}

// Chunk offsets, `stco` (32-bit) or `co64`, read in place.
struct ChunkOffsets<'a> {
    entries: &'a [u8],
    stride: usize,
}

impl<'a> ChunkOffsets<'a> {
    fn new(b: &'a [u8], is64: bool) -> Self {
        let stride = if is64 { 8 } else { 4 };
        Self {
            entries: table_entries(b, stride),
            stride,
        }
    }

    fn len(&self) -> usize {
        self.entries.len() / self.stride
    }

    fn at(&self, i: usize) -> u64 {
        let o = i * self.stride;
        let word = |o| u64::from(be32(self.entries, o));
        if self.stride == 8 {
            (word(o) << 32) | word(o + 4)
        } else {
            word(o)
        }
    }
}

// `stsc` → (first_chunk, samples_per_chunk) entries (1-based first_chunk), read in place.
fn stsc_entries(b: &[u8]) -> impl Iterator<Item = (u32, u32)> + '_ {
    table_entries(b, 12)
        .as_chunks::<12>()
        .0
        .iter()
        .map(|e| (be32(e, 0), be32(e, 4)))
}

// Chunk runs of `stsc` as (entry, start, end, per), never revisiting a chunk. Runs holding no
// sample are left out, and the walk stops once `n` samples are placed.
fn stsc_runs(
    entries: impl Iterator<Item = (u32, u32)>,
    n_chunks: usize,
    n: usize,
) -> Vec<(usize, usize, usize, u32)> {
    let mut runs = Vec::new();
    let mut done = 0;
    let mut placed = 0u64;
    let mut entries = entries.enumerate().peekable();
    while let Some((idx, (first, per))) = entries.next() {
        let start = (first.saturating_sub(1) as usize).max(done);
        let end = entries
            .peek()
            .map_or(n_chunks, |&(_, (nf, _))| nf.saturating_sub(1) as usize)
            .min(n_chunks);
        if start < end {
            done = end;
            if per > 0 {
                runs.push((idx, start, end, per));
                placed = placed.saturating_add(((end - start) as u64).saturating_mul(per.into()));
                if placed >= n as u64 {
                    break;
                }
            }
        }
    }
    runs
}

// Samples the runs can place.
fn runs_capacity(runs: &[(usize, usize, usize, u32)]) -> u64 {
    runs.iter()
        .map(|&(_, start, end, per)| ((end - start) as u64).saturating_mul(u64::from(per)))
        .fold(0, u64::saturating_add)
}

// The chunks the first `n` samples lie in, in order, and per run where its chunks end.
fn used_chunks(
    runs: &[(usize, usize, usize, u32)],
    n: usize,
    chunk_at: impl Fn(usize) -> u64,
) -> (Vec<(usize, u32)>, Vec<u64>) {
    let mut used = Vec::new();
    let mut chunks = Vec::new();
    let mut left = n as u64;
    for &(_, start, end, per) in runs {
        if left == 0 {
            break;
        }
        let need = left.div_ceil(u64::from(per.max(1)));
        let count = (end - start).min(need.min(usize::MAX as u64) as usize);
        chunks.extend((start..start + count).map(&chunk_at));
        used.push((chunks.len(), per));
        left = left.saturating_sub((count as u64).saturating_mul(u64::from(per)));
    }
    (used, chunks)
}

// Samples the `stts` runs cover, without expanding them.
fn stts_samples(b: &[u8]) -> u64 {
    if b.len() < 8 {
        return 0;
    }
    b[8..]
        .as_chunks::<8>()
        .0
        .iter()
        .take(be32(b, 4) as usize)
        .map(|e| u64::from(be32(e, 0)))
        .fold(0, u64::saturating_add)
}

// Whole sample-entry boxes of an `stsd`, at most 64.
fn stsd_entries(stsd: &[u8]) -> Vec<&[u8]> {
    let mut out = Vec::new();
    let mut pos = 8;
    while out.len() < 64 && pos + 8 <= stsd.len() {
        let size = be32(stsd, pos) as usize;
        if size < 8 || size > stsd.len() - pos {
            break;
        }
        out.push(&stsd[pos..pos + size]);
        pos += size;
    }
    out
}

// Samples whose `stsc` run names a sample description unlike the first one.
fn other_description_samples(
    stsd: &[u8],
    stsc_box: Option<&[u8]>,
    runs: &[(usize, usize, usize, u32)],
) -> u64 {
    let Some(stsc_box) = stsc_box else {
        return 0;
    };
    let entries = stsd_entries(stsd);
    // Compared once: a run per chunk must not mean a comparison per chunk.
    let other: Vec<bool> = entries.iter().map(|e| Some(e) != entries.first()).collect();
    runs.iter()
        .filter(|&&(entry, ..)| {
            // `stsc_entries` yields only whole 12-byte entries, so the index is in the box.
            let index = be32(stsc_box, 8 + 12 * entry + 8).max(1) as usize - 1;
            index != 0 && other.get(index).copied().unwrap_or(true)
        })
        .map(|&(_, start, end, per)| ((end - start) as u64).saturating_mul(u64::from(per)))
        .fold(0, u64::saturating_add)
}

// `stts`/`ctts` as (samples, value) runs covering at most `n` samples, past which entries are
// never read.
fn timing_runs<T>(b: Option<&[u8]>, n: usize, value: impl Fn(u32) -> T) -> Vec<(u32, T)> {
    let mut out = Vec::new();
    let mut left = n as u64;
    for e in table_entries(b.unwrap_or_default(), 8).as_chunks::<8>().0 {
        if left == 0 {
            break;
        }
        let count = u64::from(be32(e, 0)).min(left);
        if count > 0 {
            out.push((count as u32, value(be32(e, 4))));
            left -= count;
        }
    }
    out
}

// Samples the runs cover.
fn covered<T>(runs: &[(u32, T)]) -> u64 {
    runs.iter().map(|&(count, _)| u64::from(count)).sum()
}

/// stss → set of 1-based sync sample numbers, at most `max` of them (numbers rise, so a
/// track has no more than its samples).
fn parse_stss(b: &[u8], max: usize) -> std::collections::HashSet<u32> {
    let mut set = std::collections::HashSet::new();
    // `< 8` vs `<= 8`: equivalent, see `table_entries`.
    if b.len() < 8 {
        return set;
    }
    let count = (be32(b, 4) as usize).min(max);
    for i in 0..count {
        let o = 8 + i * 4;
        if o + 4 > b.len() {
            break;
        }
        let v = be32(b, o);
        // Samples are numbered from 1.
        if (1..=max).contains(&(v as usize)) {
            set.insert(v);
        }
    }
    set
}

#[cfg(test)]
#[path = "read_tests.rs"]
mod tests;
