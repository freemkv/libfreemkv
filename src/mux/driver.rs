//! High-level mux driver: runs the `construct → headers gate → open sink →
//! pump → finish` pipeline the consumers (CLI `pipe`/`pipe_disc`, autorip
//! `run_mux`) each used to hand-roll.
//!
//! [`mux_with_keys`] DRIVES the existing pipeline via the same ISO pipeline builders
//! and a write [`Pipeline`]; it does not replace either.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use crate::ctx::Ctx;
use crate::decrypt::DecryptKeys;
use crate::disc::DiscTitle;
use crate::error::Error;
use crate::event::Event;
use crate::halt::{Halt, WAIT_SLICE};
use crate::io::FlushProgress;
use crate::io::pipeline::{Flow, Pipeline, Sink, WRITE_PIPELINE_DEPTH};
use crate::pes::{CountingStream, PesFrame, PesSink, PesSource};
use crate::sector::{FileSectorSource, SectorSource};
use crate::session::DiscSession;

use super::pes_output::PesOutput;
use super::resolve::{InputOptions, StreamUrl, build_iso_pipeline, parse_url};
#[cfg(test)]
use super::source::ScannedTitle;
use super::source::{Origin, Source};
use super::videomap::{Medium, SourceInfo};

// The source medium a parsed input URL denotes, used only for provenance; a sink-only
// scheme never reaches here and takes the `File` default.
pub(crate) fn url_medium(parsed: &StreamUrl) -> Medium {
    parsed.info().medium
}

// Ceiling on bytes buffered while waiting for `headers_ready()`, so a damaged title whose
// `codec_private` never resolves fails fast instead of OOM-killing the process.
// Also the most bytes queued for the write side.
pub(crate) const HEADER_BUFFER_CAP_BYTES: usize = 512 * 1024 * 1024;

// Frames go to the write consumer in groups, one wake-up for several small ones: a group is
// sent at either limit, and before any read that may wait, so it delays no frame.
const GROUP_FRAMES: usize = 8;
const GROUP_BYTES: u64 = 64 * 1024;
// Groups that wait for the consumer.
const WRITE_GROUPS: usize = WRITE_PIPELINE_DEPTH / 2;

// A larger CodecDelay is damage and is not applied.
const MAX_CODEC_DELAY_NS: u64 = 1_000_000_000;

/// Tuning / behaviour knobs for a mux run.
///
/// `Default` = keep-everything, no-skip, decrypt — the archival default. Added
/// so callers set only the fields they care about (and so an additive field
/// doesn't churn every constructor).
#[derive(Default, Clone)]
pub struct MuxOptions {
    /// Skip past read errors (zero-fill + continue) on the live-drive path
    /// instead of aborting. Applied by the live drive's Read policy.
    pub skip_errors: bool,
    /// Read batch size in logical (2048-byte) sectors for a drive session,
    /// [`Source::from_image`] and [`Source::from_reader`]; `iso://`, `dir://` and container
    /// inputs use their own. 0 picks one: the drive's limit for a session, else a default.
    pub batch_sectors: u16,
    /// Ciphertext passthrough — skip decryption / CSS self-crack.
    pub raw: bool,
    /// Which audio/subtitle streams to keep in the muxed title. Default keeps
    /// every stream (video is always kept). Applied to the title before the
    /// demux pipeline is built, so track headers, `codec_privates`, and frame
    /// routing all follow the pruned list. See [`crate::StreamSelection`].
    ///
    /// Applies to every [`Source`].
    pub selection: crate::StreamSelection,
    /// 0-based index of the title to mux in the source's layout; [`Source::from_image`]
    /// and [`Source::from_reader`] carry their own title and ignore it. Out of range on a
    /// disc or image is [`Error::DiscTitleRange`]. A container or stream has one title,
    /// which is opened whatever the index, with a warning.
    pub title_index: usize,
    /// Optional ISO 639 language code (`"deu"`, `"de"`, `"ger"`, etc.) to mark as the
    /// default output audio track (`FlagDefault=1` in MKV). `None`, or a language no track
    /// has, takes the first track an `mkv://` source flags as default; for a disc, its first
    /// primary audio track; if that is a commentary, descriptive or other track beside the
    /// main programme, the first normal primary track instead.
    pub default_audio_language: Option<String>,
}

/// The result of a [`mux_with_keys`] run.
#[derive(Debug, Clone)]
pub struct MuxOutcome {
    /// The mux drained to a natural EOF, finalised cleanly, and produced real
    /// output. `false` on interrupt (halt), or a wedged/failed finalise.
    pub completed: bool,
    /// The run's halt stopped it: during the open or the pump alike (`completed` is
    /// `false`). A wedged finalise with no Stop is `completed = false, halted = false`.
    pub halted: bool,
    /// The output sink was created (`output()` succeeded). `false` if the mux
    /// bailed before opening the sink (header gate, halt during header read).
    pub output_opened: bool,
    /// Total PES frame-payload bytes written to the sink (matches the CLI's
    /// `CountingStream::bytes_written`).
    pub bytes_written: u64,
    /// Cumulative damage events: read errors skipped, blanked units, and frames or units left
    /// out by the source (`PesSource::errors`) or, where they cannot be framed, by the output.
    pub errors: u64,
    /// Cumulative bytes zero-filled past read errors (`PesSource::lost_bytes`).
    pub lost_bytes: u64,
    /// Number of streams in the muxed title.
    pub streams: usize,
    /// `title.streams` indices the output planned to carry but could not, or wrote unplayable
    /// (`PesSink::undelivered_streams`), a late LPCM track whose layout did not match its header,
    /// a track whose decoder configuration came too late or changed mid-track,
    /// a track its reader lists but does not read. What the plan leaves out beforehand is in
    /// [`crate::fit_report`].
    ///
    /// Non-empty means the file does NOT match the pre-mux plan even with `completed = true`, and
    /// a caller reporting a successful export must report these too: a loss is never silent.
    pub undelivered_streams: Vec<usize>,
}

impl MuxOutcome {
    // A run that `ctx.halt` stopped before any frame reached a sink.
    fn stopped_before_output(errors: u64, lost_bytes: u64) -> Self {
        MuxOutcome {
            completed: false,
            halted: true,
            output_opened: false,
            bytes_written: 0,
            errors,
            lost_bytes,
            streams: 0,
            undelivered_streams: Vec::new(),
        }
    }
}

/// Mux `source` with the rip's up-front key set (KU §3.1): AACS reads go through the set's
/// map and on-arrival proof, with no key lookup. With no AACS set CSS and clear content
/// decrypt as before and a BD-TS disc refuses its first flagged unit (E7022). With `opts.raw`
/// nothing is decrypted or refused: the output carries the disc's ciphertext. E7013 when the
/// set is not for the disc or title; E7026 for Pending forensic keys. Unresolved codec headers
/// are [`Error::MkvInvalid`], a zero-output drain [`Error::NoStreams`]. A Stop of `ctx.halt`,
/// during the open or the pump, yields `completed = false, halted = true`, not an error.
pub fn mux_with_keys(
    source: Source,
    keys: Option<&crate::keys::KeyRing>,
    dest_url: &str,
    opts: &MuxOptions,
    ctx: &Ctx,
) -> std::io::Result<MuxOutcome> {
    match mux_routed(source, keys, dest_url, opts, ctx) {
        Err(e) if crate::error::is_halt(&e) && ctx.halt.is_cancelled() => {
            Ok(MuxOutcome::stopped_before_output(0, 0))
        }
        r => r,
    }
}

/// [`open_source`](super::source::open_source) then [`mux_with_keys`]: mux title
/// `opts.title_index` of the input `url`. A Stop during the open is a stopped outcome, as
/// during the pump.
pub fn mux_url(
    url: &str,
    keys: Option<&crate::keys::KeyRing>,
    dest_url: &str,
    opts: &MuxOptions,
    ctx: &Ctx,
) -> std::io::Result<MuxOutcome> {
    let source = match super::source::open_source(url, crate::disc::ScanOptions::default(), ctx) {
        Ok(s) => s,
        Err(e) => return open_failed(e, ctx),
    };
    mux_with_keys(source, keys, dest_url, opts, ctx)
}

// A failed open: the stopped outcome when it is a Stop, the error otherwise.
fn open_failed(e: Error, ctx: &Ctx) -> std::io::Result<MuxOutcome> {
    match e {
        Error::Halted if ctx.halt.is_cancelled() => Ok(MuxOutcome::stopped_before_output(0, 0)),
        e => Err(e.into()),
    }
}

// `mux_with_keys` before its one halt rule.
fn mux_routed(
    source: Source,
    keys: Option<&crate::keys::KeyRing>,
    dest_url: &str,
    opts: &MuxOptions,
    ctx: &Ctx,
) -> std::io::Result<MuxOutcome> {
    let name = source.title_name();
    let mut info = source.provenance(opts.title_index);
    let from_stream = matches!(source.origin, Origin::Stream { .. });
    let stream = open_pes(source, keys, opts, ctx)?;
    if from_stream {
        info.playlist = stream.info().playlist.clone();
    }
    if let Some(n) = &name {
        info.playlist = n.clone();
    }
    drive_mux_with(
        stream,
        dest_url,
        ctx,
        name.as_deref(),
        Some(&info),
        opts.default_audio_language.as_deref(),
    )
}

// The PES stream of `opts.title_index` read from `source`: the one place that turns any
// opened input into frames (decrypting with `keys` unless `opts.raw`).
pub(crate) fn open_pes(
    source: Source,
    keys: Option<&crate::keys::KeyRing>,
    opts: &MuxOptions,
    ctx: &Ctx,
) -> std::io::Result<Box<dyn PesSource>> {
    // 0 = pick one: an image reads in the image batch, a bare live reader in the optical
    // default.
    let default_batch = match &source.origin {
        Origin::Prescanned { .. } => super::resolve::ISO_MUX_BATCH_SECTORS,
        Origin::Live { .. } => crate::disc::DEFAULT_BATCH_SECTORS_OPTICAL,
        _ => 0, // a session asks its device; the others take no batch
    };
    let filled = MuxOptions {
        batch_sectors: match opts.batch_sectors {
            0 => default_batch,
            n => n,
        },
        ..opts.clone()
    };
    let opts = &filled;
    let set = keys.filter(|s| s.is_aacs() && !opts.raw);
    let idx = opts.title_index;
    let input_opts = || InputOptions {
        title_index: Some(idx),
        raw: opts.raw,
        selection: opts.selection.clone(),
        keys: keys.cloned(),
    };
    match source.origin {
        Origin::Stream { url } => super::resolve::open_stream_url(&url, &input_opts(), ctx),
        Origin::Image { reader, disc, .. } => Ok(Box::new(super::resolve::image_input_scanned(
            reader,
            disc,
            &input_opts(),
            ctx,
        )?)),
        Origin::Prescanned { path, title: t } => {
            let (title, format) = (t.title, t.format);
            let keyless = keyless_ring(&title, format, set, opts);
            let mut title = title;
            opts.selection
                .apply(&mut title)
                .map_err(std::io::Error::from)?;
            let mut reader = FileSectorSource::open(&path)?;
            let keyless = match keyless {
                Some(k) => Some(k.on_file_grid(&title, &mut reader, &ctx.halt)?),
                None => None,
            };
            match set.or(keyless.as_ref()) {
                Some(set) => Ok(Box::new(super::resolve::build_iso_pipeline_keyed(
                    reader,
                    title,
                    set,
                    opts.batch_sectors,
                    ctx,
                )?)),
                None => Ok(Box::new(build_iso_pipeline(
                    reader,
                    title,
                    DecryptKeys::None,
                    opts.batch_sectors,
                    format,
                    opts.raw,
                    ctx,
                )?)),
            }
        }
        Origin::Live {
            mut reader,
            title: t,
        } => {
            let (title, format) = (t.title, t.format);
            let keyless = match keyless_ring(&title, format, set, opts) {
                Some(k) => Some(k.on_file_grid(&title, &mut *reader, &ctx.halt)?),
                None => None,
            };
            match set.or(keyless.as_ref()) {
                Some(set) => {
                    let title = live_keyed_title(&*reader, title, set, opts)?;
                    live_keyed(reader, title, set, opts, ctx)
                }
                None => {
                    let mut title = title;
                    opts.selection
                        .apply(&mut title)
                        .map_err(std::io::Error::from)?;
                    live_unkeyed(reader, title, format, DecryptKeys::None, opts, ctx)
                }
            }
        }
        Origin::Session(session) => session_pes(session, set, opts, ctx),
        Origin::Drive(mut session) => session_pes(&mut session, set, opts, ctx),
    }
}

// Title `idx` of a scanned layout, and the layout's container format.
fn title_of(
    disc: &crate::disc::Disc,
    idx: usize,
) -> std::io::Result<(DiscTitle, crate::disc::ContentFormat)> {
    let title = disc.titles.get(idx).cloned().ok_or(Error::DiscTitleRange {
        index: idx,
        count: disc.titles.len(),
    })?;
    Ok((title, disc.content_format))
}

// KU §3.1: "`keys` must be `Some` for AACS". A keyless BD-TS set makes the first AACS-flagged
// unit E7022. A program stream has no such set: `prepare_title` refuses scrambled HD DVD
// packs, and a DVD cracks its CSS key.
fn keyless_ring(
    title: &DiscTitle,
    format: crate::disc::ContentFormat,
    set: Option<&crate::keys::KeyRing>,
    opts: &MuxOptions,
) -> Option<crate::keys::KeyRing> {
    (set.is_none() && !opts.raw && format == crate::disc::ContentFormat::BdTs)
        .then(|| crate::keys::KeyRing::keyless_for(title, format))
}

// A live mux off a drive session: the set's readers when keyed; else the session's own CSS/clear
// keys, and a keyless set for an AACS disc, its key file read or not. An HD DVD refuses up front,
// or at its first encrypted pack when its key file was not read.
fn session_pes(
    session: &mut DiscSession,
    set: Option<&crate::keys::KeyRing>,
    opts: &MuxOptions,
    ctx: &Ctx,
) -> std::io::Result<Box<dyn PesSource>> {
    let idx = opts.title_index;
    let path = session.device_path().to_string();
    let not_ready = || Error::DeviceNotReady { path: path.clone() };
    let disc = session.disc().ok_or_else(not_ready)?;
    let (title, format) = title_of(disc, idx)?;
    let keyless = match set {
        None if !opts.raw && crate::keys::title_needs_keyless(disc) => {
            if disc.content_format != crate::disc::ContentFormat::BdTs {
                return Err(Error::NoDiscKey {
                    disc_hash: disc.aacs_disc_hash(),
                }
                .into());
            }
            crate::keys::KeyRing::keyless_for_disc(disc, idx)
        }
        _ => None,
    };
    let keys = session_mux_keys(disc);
    let given = set;
    if let Some(set) = given.or(keyless.as_ref()) {
        let scope = crate::keys::KeyScope::Titles(vec![idx]);
        if !set.is_for(&disc.media_id()) || !set.covers(&scope) {
            tracing::error!(target: "freemkv::keys", "key set is not for this session's title");
            return Err(Error::DecryptFailed.into());
        }
    }
    let batch = match opts.batch_sectors {
        0 => crate::disc::detect_max_batch_sectors(&path),
        n => n,
    };
    let opts = &MuxOptions {
        batch_sectors: batch,
        ..opts.clone()
    };
    if session.staged_reader().is_none() {
        session.stage_drive_as_reader();
    }
    // Read before the mux takes the reader, so a Stop here leaves the session retryable.
    let keyless = match keyless {
        Some(k) => {
            let reader = session.source_mut().ok_or_else(not_ready)?;
            Some(k.on_file_grid(&title, reader, &ctx.halt)?)
        }
        None => None,
    };
    let set = given.or(keyless.as_ref());
    match set {
        Some(set) => {
            // Refuse the selection / the set's gate BEFORE taking the reader, so a refused
            // mux leaves the session retryable.
            let staged = session.staged_reader().ok_or_else(not_ready)?;
            let title = live_keyed_title(staged, title, set, opts)?;
            let reader = session.take_reader().ok_or_else(not_ready)?;
            live_keyed(reader, title, set, opts, ctx)
        }
        None => {
            let mut title = title;
            opts.selection
                .apply(&mut title)
                .map_err(std::io::Error::from)?;
            let reader = session.take_reader().ok_or_else(not_ready)?;
            live_unkeyed(reader, title, format, keys, opts, ctx)
        }
    }
}

// A live drive's title with no AACS set: `keys` (CSS cracks per title when `None` on a
// DVD), or ciphertext under `opts.raw`, read under the drive's Read policy.
fn live_unkeyed(
    reader: Box<dyn SectorSource>,
    title: DiscTitle,
    format: crate::disc::ContentFormat,
    keys: DecryptKeys,
    opts: &MuxOptions,
    ctx: &Ctx,
) -> std::io::Result<Box<dyn PesSource>> {
    let keys = if opts.raw { DecryptKeys::None } else { keys };
    Ok(Box::new(super::resolve::build_sector_pipeline(
        reader,
        title,
        keys,
        live_policy(opts),
        format,
        opts.raw,
        ctx,
    )?))
}

// A live drive's Read policy: adaptive batches from `opts.batch_sectors`, then skip or fail.
fn live_policy(opts: &MuxOptions) -> crate::sector::read_stage::ReadPolicy {
    crate::sector::read_stage::ReadPolicy::Live {
        batch: opts.batch_sectors,
        skip_errors: opts.skip_errors,
    }
}

// The live title after the selection, once the set's gate admits it over `reader`.
fn live_keyed_title(
    reader: &dyn SectorSource,
    mut title: DiscTitle,
    set: &crate::keys::KeyRing,
    opts: &MuxOptions,
) -> std::io::Result<DiscTitle> {
    opts.selection
        .apply(&mut title)
        .map_err(std::io::Error::from)?;
    let ranges: Vec<(u32, u32)> = title
        .extents
        .iter()
        .map(|e| (e.start_lba, e.start_lba.saturating_add(e.sector_count)))
        .collect();
    set.gate(reader.random_access(), Some(&ranges), false)?;
    Ok(title)
}

// A live drive's title over the set (`title` from `live_keyed_title`): its keys, map and
// on-arrival proof, read under the drive's Read policy.
fn live_keyed(
    reader: Box<dyn SectorSource>,
    title: DiscTitle,
    set: &crate::keys::KeyRing,
    opts: &MuxOptions,
    ctx: &Ctx,
) -> std::io::Result<Box<dyn PesSource>> {
    Ok(Box::new(super::resolve::build_keyed_pipeline(
        reader,
        title,
        set,
        live_policy(opts),
        ctx,
    )?))
}

// Decrypt keys for the live `Session` mux of `disc`. A DVD is handed `DecryptKeys::None` so
// the title's pipeline cracks the CORRECT per-title CSS key rather than the whole-disc
// (largest-title) VTS key.
fn session_mux_keys(disc: &crate::disc::Disc) -> DecryptKeys {
    if matches!(disc.format, crate::disc::DiscFormat::Dvd) {
        DecryptKeys::None
    } else {
        disc.decrypt_keys()
    }
}

// Join the write consumer after the pump. One that died mid-title (its thread unwound) gets only
// the short grace, not JOIN_TIMEOUT.
// While it waits, each increase of the output's durable bytes is forwarded (§4.5, LP20).
fn finish_pumped<I: Send + 'static, R: Send + 'static>(
    pipe: Pipeline<I, R>,
    halt: &Halt,
    consumer_died: bool,
    flush: &FlushProgress,
    ctx: &Ctx,
) -> Result<R, Error> {
    let mut fwd = FlushForwarder {
        flush,
        ctx,
        last: flush.bytes_durable(),
        last_call: None,
    };
    let timing = crate::io::pipeline::JoinTiming::default();
    let wedged = Halt::new();
    let halt = if consumer_died {
        wedged.cancel();
        &wedged
    } else {
        halt
    };
    let joined = pipe.finish_with_halt_observed(Some(halt), timing, &mut || fwd.poll(false));
    fwd.poll(true);
    joined
}

// At most one `BytesDurable` per this long (4 Hz, §4.5).
const FLUSH_PROGRESS_EVERY: Duration = Duration::from_millis(250);

// Forwards increases of the output's durable bytes as `Event::BytesDurable`:
// one event per increase, rate-limited, none while nothing moves.
struct FlushForwarder<'a> {
    flush: &'a FlushProgress,
    ctx: &'a Ctx,
    last: u64,
    last_call: Option<std::time::Instant>,
}

impl FlushForwarder<'_> {
    // `last_word`: the wait is over, so a pending increase goes out now.
    fn poll(&mut self, last_word: bool) {
        let done = self.flush.bytes_durable();
        let due = self
            .last_call
            .is_none_or(|t| t.elapsed() >= FLUSH_PROGRESS_EVERY);
        if done > self.last && (due || last_word) {
            self.ctx.emit(Event::BytesDurable {
                bytes: done,
                total: self.flush.bytes_total(),
            });
            self.last = done;
            self.last_call = Some(std::time::Instant::now());
        }
    }
}

// `BytesWritten` for the frame pump: at most one per `FLUSH_PROGRESS_EVERY`, the first at
// once, and a last one when the pump ends and again when the consumer is done, if the
// count moved.
struct WriteProgress<'a> {
    ctx: &'a Ctx,
    bytes: &'a AtomicU64,
    total: u64,
    last_call: Option<std::time::Instant>,
    // The count the last event carried.
    sent: Option<u64>,
}

impl WriteProgress<'_> {
    // A frame went to the sink.
    fn tick(&mut self) {
        let now = std::time::Instant::now();
        let due = self
            .last_call
            .is_none_or(|t| now.duration_since(t) >= FLUSH_PROGRESS_EVERY);
        if due {
            self.last_call = Some(now);
            self.emit();
        }
    }

    // The pump or the consumer is done: a count not yet reported goes out.
    fn last_word(&mut self) {
        let bytes = self.bytes.load(Ordering::Relaxed);
        if self.sent.is_some_and(|s| s != bytes) {
            self.emit();
        }
    }

    fn emit(&mut self) {
        let bytes = self.bytes.load(Ordering::Relaxed);
        self.sent = Some(bytes);
        self.ctx.emit(Event::BytesWritten {
            bytes,
            total: self.total,
        });
    }
}

// LPCM tracks whose codec_private was unknown when the header was written (as 24-bit).
#[derive(Default)]
struct LateLpcm {
    waiting: Vec<usize>,
    widen: Vec<usize>,
    refused: Vec<usize>,
}

impl LateLpcm {
    // False drops the frame: its layout is not the one the track header declares.
    fn admit(&mut self, stream: &dyn PesSource, title: &DiscTitle, frame: &mut PesFrame) -> bool {
        use super::codec::lpcm;
        let track = frame.track;
        if let Some(pos) = self.waiting.iter().position(|&t| t == track)
            && let Some(cp) = stream.codec_private(track)
        {
            self.waiting.swap_remove(pos);
            let declared = match title.streams.get(track) {
                Some(crate::disc::Stream::Audio(a)) => Some(a),
                _ => None,
            };
            if declared.is_some_and(|a| !lpcm::matches_track(&cp, a)) {
                tracing::warn!(
                    target: "mux",
                    track,
                    "late LPCM layout differs from the track header; track left out"
                );
                self.refused.push(track);
            } else if lpcm::output_depth(Some(&cp)) == 16 {
                self.widen.push(track);
            }
        }
        if self.refused.contains(&track) {
            return false;
        }
        if self.widen.contains(&track) {
            frame.data = lpcm::widen_16(&frame.data);
        }
        true
    }
}

// Whether a finished mux counts as COMPLETED: interrupted, finalize_failed, or halt_cancelled
// each force `false`. Pure fn so this mapping is unit-tested directly.
fn mux_run_completed(interrupted: bool, finalize_failed: bool, halt_cancelled: bool) -> bool {
    !(interrupted || finalize_failed || halt_cancelled)
}

// `drive_mux_with` with no source default audio language.
#[cfg(test)]
fn drive_mux(
    stream: Box<dyn PesSource>,
    dest_url: &str,
    ctx: &Ctx,
    playlist_name: Option<&str>,
    source: Option<&SourceInfo>,
) -> std::io::Result<MuxOutcome> {
    drive_mux_with(stream, dest_url, ctx, playlist_name, source, None)
}

// The reader-agnostic driver body: headers → gate → sink → pump → finish.
// Split out so it can be unit-tested against a synthetic Stream (the
// injection seam), independent of which constructor built `stream`.
fn drive_mux_with(
    mut stream: Box<dyn PesSource>,
    dest_url: &str,
    ctx: &Ctx,
    playlist_name: Option<&str>,
    source: Option<&SourceInfo>,
    default_audio_language: Option<&str>,
) -> std::io::Result<MuxOutcome> {
    let halt = &ctx.halt;
    // Title assembled from the scanned metadata; the playlist name (disc name)
    // overrides `info().playlist` where the consumer supplied one.
    let mut out_title = stream.info().clone();
    if let Some(name) = playlist_name {
        out_title.playlist = name.to_string();
    }

    let parsed_dest = parse_url(dest_url);
    let dest = PesOutput::of(&parsed_dest);
    let caps = dest
        .as_ref()
        .map_or(super::pes_output::FULL, PesOutput::caps);
    let mut buffered: Vec<PesFrame> = Vec::new();

    // ── Metadata sinks (`needs_frames = false`) — BEFORE the header pump/gate ──
    // They write their whole file at `output()` and take no frames, so the header gate
    // could false-fail them; the title's TrueHD labels are still completed first.
    if !caps.needs_frames {
        // The labels are a refinement here: an unreadable stream does not stop the export.
        let done = complete_truehd(&mut *stream, &mut buffered, &mut out_title.streams, halt)
            .or_else(|e| {
                let typed = e.get_ref().and_then(|i| i.downcast_ref::<Error>());
                if typed.is_some_and(crate::whole_disc::fatal) {
                    return Err(e);
                }
                tracing::warn!(
                    target: "mux",
                    error = %e,
                    "TrueHD labels could not be checked against the stream; the scanned ones stand"
                );
                Ok(true)
            })?;
        if !done {
            return Ok(MuxOutcome::stopped_before_output(
                stream.errors(),
                stream.lost_bytes(),
            ));
        }
        let flush = FlushProgress::new(crate::halt::Liveness::new());
        let out_flush = super::resolve::OutputFlush {
            progress: &flush,
            halt,
        };
        let (sink, file) = match dest?.open(&out_title, source, Some(&out_flush)) {
            Err(e) if crate::error::is_halt(&e) && halt.is_cancelled() => {
                return Ok(MuxOutcome::stopped_before_output(
                    stream.errors(),
                    stream.lost_bytes(),
                ));
            }
            r => r?,
        };
        let mut sink = CountingStream::new(sink);
        ctx.emit(Event::OutputOpened {
            title: &out_title,
            file,
        });
        let stopped = match sink.finish() {
            Err(e) if crate::error::is_halt(&e) && halt.is_cancelled() => true,
            r => r.map(|()| false)?,
        };
        return Ok(MuxOutcome {
            completed: !stopped,
            halted: stopped,
            output_opened: true,
            bytes_written: sink.bytes_written(),
            errors: stream.errors().saturating_add(flush.lost()),
            lost_bytes: stream.lost_bytes(),
            streams: out_title.streams.len(),
            undelivered_streams: sink.undelivered_streams(),
        });
    }

    // ── Header pump ── Buffer frames until every video, AAC and LPCM track's codec_private
    // has resolved (`headers_ready`, which bounds the audio waits); MKV can't write a track
    // header without it. The loop breaks on EOF/None too, so the gate below re-checks.
    let mut buffered_bytes: usize = 0;
    while !stream.headers_ready() {
        if halt.is_cancelled() {
            return Ok(MuxOutcome::stopped_before_output(
                stream.errors(),
                stream.lost_bytes(),
            ));
        }
        let read = match stream.read() {
            Ok(r) => r,
            // A halt landing DURING a blocking read surfaces as `Error::Halted`
            // (reads dominate wall-clock, so a stop usually lands here). Not a
            // failure — yield `completed = false` so stop-preserves-staging runs.
            Err(e) if crate::error::is_halt(&e) => {
                return Ok(MuxOutcome::stopped_before_output(
                    stream.errors(),
                    stream.lost_bytes(),
                ));
            }
            Err(e) => return Err(e),
        };
        match read {
            Some(frame) => {
                buffered_bytes = buffered_bytes.saturating_add(buffered_cost(&frame));
                buffered.push(frame);
                // Bounded header buffer: a title whose codec_private never resolves
                // would otherwise buffer the whole stream into RAM until OOM. NOT
                // `Error::MkvInvalid` — that's skippable-stub, and this must not be.
                if buffered_bytes > HEADER_BUFFER_CAP_BYTES {
                    tracing::error!(
                        target: "mux",
                        buffered_bytes,
                        cap = HEADER_BUFFER_CAP_BYTES,
                        "header buffer cap exceeded: the title keeps yielding frames but a \
                         required codec_private (video, AAC or LPCM) never resolved; refusing \
                         rather than buffering the whole stream into RAM"
                    );
                    return Err(Error::MuxHeaderBufferExceeded {
                        bytes: buffered_bytes as u64,
                    }
                    .into());
                }
            }
            None => break,
        }
    }

    // ── Header gate ── Halt first, whatever headers_ready() says: on the
    // highway path a halt can end the stream as `Ok(None)`, and that EOF also
    // releases the in-band config wait, so a ready gate does not mean the pump finished.
    if halt.is_cancelled() {
        return Ok(MuxOutcome::stopped_before_output(
            stream.errors(),
            stream.lost_bytes(),
        ));
    }
    // The pump can break on EOF without headers resolving. Finalising then would
    // write a track header with no CODEC_PRIVATE — a structurally-invalid MKV the
    // zero-output guard does not catch. Refuse.
    if !stream.headers_ready() {
        return Err(Error::MkvInvalid.into());
    }

    // Assemble the output title now that codec_privates have resolved, its TrueHD
    // labels completed from the stream (BUG-6).
    let info = stream.info().clone();
    out_title.streams = info.streams.clone();
    let done = complete_truehd(&mut *stream, &mut buffered, &mut out_title.streams, halt)?;
    if !done {
        return Ok(MuxOutcome::stopped_before_output(
            stream.errors(),
            stream.lost_bytes(),
        ));
    }
    out_title.size_bytes = info.size_bytes;
    out_title.codec_privates = (0..info.streams.len())
        .map(|i| stream.codec_private(i))
        .collect();
    crate::mux::codec::lpcm::correct_title_layout(&mut out_title);
    // The tracks this output carries; `null://` and `fvi://` keep no track at all.
    let carried: Vec<usize> = match &dest {
        Ok(PesOutput::Null | PesOutput::Fvi(_)) | Err(_) => Vec::new(),
        Ok(d) => d.fit(&out_title).included,
    };
    // VC-1 elementary and transport streams hold their config in-band.
    let in_band_vc1 = matches!(
        &dest,
        Ok(PesOutput::M2ts(_) | PesOutput::Demux(_) | PesOutput::Tracks { .. })
    );
    // Tracks whose config was unknown at header time: handed to the sink when it resolves (a
    // seekable MKV backpatches AAC).
    let waiting = carried
        .iter()
        .copied()
        .filter(|&track| {
            use crate::disc::{Codec, Stream};
            let late_kind = match info.streams.get(track) {
                Some(Stream::Audio(a)) => matches!(a.codec, Codec::Aac),
                Some(Stream::Video(v)) if v.secondary && !v.is_mvc_dependent() => match v.codec {
                    Codec::H264 | Codec::Hevc => true,
                    Codec::Vc1 => !in_band_vc1,
                    _ => false,
                },
                _ => false,
            };
            late_kind
                && out_title
                    .codec_privates
                    .get(track)
                    .is_none_or(Option::is_none)
        })
        .collect();
    // Carried tracks their reader never reads. The text outputs hold no frames anyway.
    let unread: Vec<usize> = match &dest {
        Ok(PesOutput::Chapters(_) | PesOutput::Json(_)) => Vec::new(),
        _ => (carried.iter().copied())
            .filter(|&i| {
                let declared = &info.selection_evidence.declared;
                info.streams.get(i).is_some_and(|s| {
                    let pid = super::m2ts::stream_pid(s);
                    declared.iter().any(|d| d.unread && d.pid == pid)
                })
            })
            .collect(),
    };
    let mut late = LateTracks {
        waiting,
        bare: Vec::new(),
    };
    let late_configs: LateConfigs = Arc::default();
    // `demux://` and `audio://` write headerless PCM at the source depth, so they are left be.
    let raw_pcm = matches!(&dest, Ok(PesOutput::Demux(_) | PesOutput::Tracks { .. }));
    // These have no field for a codec delay.
    let shifts = matches!(
        &dest,
        Ok(PesOutput::Mp4(_)
            | PesOutput::Mpg(_)
            | PesOutput::M2ts(_)
            | PesOutput::Demux(_)
            | PesOutput::Tracks { .. })
    );
    let mut late_lpcm = LateLpcm::default();
    if !raw_pcm {
        late_lpcm.waiting = info
            .streams
            .iter()
            .enumerate()
            .filter(|(track, s)| {
                matches!(s, crate::disc::Stream::Audio(a) if matches!(a.codec, crate::disc::Codec::Lpcm))
                    && out_title
                        .codec_privates
                        .get(*track)
                        .is_none_or(Option::is_none)
            })
            .map(|(track, _)| track)
            .collect();
    }
    let total_bytes = info.size_bytes;
    let num_streams = info.streams.len();

    // ── Open the sink, wrap in a byte counter, hand it to the write pipeline ──
    // The output file's flush counters share the consumer's progress (§2.10 item 3).
    let flush = FlushProgress::new(crate::halt::Liveness::new());
    let out_flush = super::resolve::OutputFlush {
        progress: &flush,
        halt,
    };
    let opened = open_output(dest, &out_title, source, out_flush, default_audio_language);
    let (mut output_stream, file) = match opened {
        Err(e) if crate::error::is_halt(&e) && halt.is_cancelled() => {
            return Ok(MuxOutcome::stopped_before_output(
                stream.errors(),
                stream.lost_bytes(),
            ));
        }
        r => r?,
    };
    for track in 0..num_streams {
        output_stream.set_track_timing(track, stream.track_timing(track))?;
    }
    let delays: Vec<i64> = (0..num_streams)
        .map(|track| {
            let delay = stream.track_timing(track).codec_delay_ns;
            if shifts && delay <= MAX_CODEC_DELAY_NS {
                delay as i64
            } else {
                0
            }
        })
        .collect();
    // A sink may refuse a stream at open (m2ts: LPCM BD LPCM can't carry), and a sink with no
    // mapping never writes an MPEG-2 extension track (reported lost only once its packets
    // arrive); the opened title lists only what will be written.
    let mut refused = output_stream.undelivered_streams();
    if !caps.carries_mp2_extensions {
        refused.extend((out_title.streams.iter().enumerate()).filter_map(|(i, s)| {
            matches!(s, crate::disc::Stream::Audio(a) if a.is_mp2_extension()).then_some(i)
        }));
    }
    if refused.is_empty() {
        ctx.emit(Event::OutputOpened {
            title: &out_title,
            file,
        });
    } else {
        let mut opened = out_title.clone();
        let keep = |i: &usize| !refused.contains(i);
        opened.streams = (0..opened.streams.len())
            .filter(keep)
            .map(|i| out_title.streams[i].clone())
            .collect();
        opened.codec_privates = (0..out_title.codec_privates.len())
            .filter(keep)
            .map(|i| out_title.codec_privates[i].clone())
            .collect();
        ctx.emit(Event::OutputOpened {
            title: &opened,
            file,
        });
    }
    let output_stream = CountingStream::new(output_stream);

    // The write consumer runs on its own thread so the latency-bound sink write
    // overlaps the next `stream.read()`. `bytes` mirrors the consumer's running
    // written-byte count out to the driving thread for `BytesWritten`.
    let bytes = Arc::new(AtomicU64::new(0));
    let complete = Arc::new(AtomicBool::new(false));
    let abandoned = Arc::new(AtomicBool::new(false));
    let sink = WriteSink {
        output: output_stream,
        bytes: bytes.clone(),
        late_configs: late_configs.clone(),
        complete: complete.clone(),
        abandoned: abandoned.clone(),
        flush: flush.clone(),
    };
    let consumer_progress = flush.progress().clone();
    let pipe = Pipeline::spawn_named_with_progress(
        "freemkv-mux-consumer",
        WRITE_GROUPS,
        sink,
        consumer_progress,
    )
    .map_err(std::io::Error::from)?;
    // The op's token, not the cancelled one `finish_pumped` may pass (§2.5 `.partial` rule).
    pipe.set_op_token(halt);

    // ── Frame pump ── No per-frame deadline (T27): a slow-but-alive sink blocks and
    // Stop is the bound; `send_with_halt` re-checks halt every `WAIT_SLICE`.
    let deadline = Duration::MAX;
    let mut interrupted = false;
    // A send refused with no Stop and no failed write: the consumer's thread is gone.
    let mut consumer_died = false;

    let mut progress = WriteProgress {
        ctx,
        bytes: &bytes,
        total: total_bytes,
        last_call: None,
        sent: None,
    };
    // Frames are counted by their bytes from here until the consumer drops them.
    let queued = Arc::new(AtomicU64::new(0));
    let pack = |group: &mut FrameGroup| {
        let FrameGroup { frames, cost, .. } = std::mem::take(group);
        queued.fetch_add(cost, Ordering::AcqRel);
        let queued = queued.clone();
        Queued {
            frames,
            _held: HeldBytes { queued, cost },
        }
    };
    // Send the group, first waiting for its bytes to fit (`fit`); false when no more can be sent.
    let send = |group: &mut FrameGroup, fit: bool| {
        (!fit || wait_for_bytes(&pipe, &queued, group.cost, halt))
            && pipe.send_with_halt(pack(group), halt, deadline).is_ok()
    };
    // These outputs have no field for a codec delay: it comes off the timestamps.
    let shifted = |mut frame: PesFrame| {
        if let Some(&delay) = delays.get(frame.track) {
            frame.pts = frame.pts.saturating_sub(delay);
        }
        frame
    };
    let mut group = FrameGroup::default();

    // Buffered header frames first, in order. They are in memory already: no wait for room.
    for frame in buffered {
        late.sent(frame.track);
        group.push(shifted(frame));
        if !send(&mut group, false) {
            interrupted = true;
            consumer_died = !halt.is_cancelled() && !pipe.consumer_failed();
            break;
        }
        // Feed write-side progress during the drain exactly as the steady-state
        // loop below does — the watchdog is fed only from `BytesWritten`,
        // and no `stream.read()` runs here to do it for us.
        progress.tick();
    }

    // Then the remainder of the stream.
    if !interrupted {
        loop {
            if halt.is_cancelled() {
                interrupted = true;
                break;
            }
            match stream.read() {
                Ok(Some(mut frame)) => {
                    if late_lpcm.admit(&*stream, &out_title, &mut frame) {
                        // Queued before the frame is sent, so the sink applies it first.
                        if !late.waiting.is_empty() {
                            collect_late_configs(&*stream, &mut late.waiting, &late_configs);
                        }
                        late.sent(frame.track);
                        group.push(shifted(frame));
                    }
                    let due = group.is_full() || (group.len > 0 && !stream.has_buffered());
                    if due && !send(&mut group, true) {
                        interrupted = true;
                        consumer_died = !halt.is_cancelled() && !pipe.consumer_failed();
                        break;
                    }
                    progress.tick();
                }
                Ok(None) => {
                    complete.store(true, Ordering::Relaxed);
                    break;
                }
                // A halt landing mid-read is a clean operator stop, not a read
                // failure: fall through to the `completed = false` interrupt path,
                // matching the header pump, finish stage, and highway.
                Err(e) if crate::error::is_halt(&e) => {
                    interrupted = true;
                    break;
                }
                Err(e) => {
                    // Drain + join the consumer, then report the ROOT cause: a
                    // write failure (e.g. volume full) precedes and explains the
                    // read error, so prefer it — except Halt/join-timeout, not root causes.
                    match pipe.finish_with_halt(Some(halt)) {
                        Err(w @ (Error::Halted | Error::PipelineJoinTimeout)) => {
                            abandoned.store(true, Ordering::Relaxed);
                            tracing::debug!(
                                target: "mux",
                                write_side = %w,
                                read_side = %e,
                                "read failed; consumer stopped for a non-root-cause reason — reporting the read error"
                            );
                            return Err(e);
                        }
                        Err(w) => {
                            tracing::error!(
                                target: "mux",
                                write_side = %w,
                                read_side = %e,
                                "read failed, but the write side had already failed — reporting the write failure as the root cause"
                            );
                            return Err(w.into());
                        }
                        Ok(_) => return Err(e),
                    }
                }
            }
        }
    }

    // Frames held back when a Stop came are queued like those before them.
    if group.len > 0 {
        let _ = pipe.try_send(pack(&mut group));
    }

    progress.last_word();

    if !late.waiting.is_empty() {
        collect_late_configs(&*stream, &mut late.waiting, &late_configs);
    }
    // Frames went out, and their config never came.
    late.bare.retain(|t| late.waiting.contains(t));

    // ── Finish ── Drop the producer, join the consumer; `close()` finalises
    // the container. On halt/wedge this returns an error variant, translated
    // to `completed = false` rather than a hard failure.
    let (bytes_written, mut undelivered_streams, finalize_failed) =
        match finish_pumped(pipe, halt, consumer_died, &flush, ctx) {
            Ok(c) => (c.bytes, c.undelivered, false),
            Err(Error::Halted | Error::PipelineJoinTimeout) => {
                abandoned.store(true, Ordering::Relaxed);
                (bytes.load(Ordering::Relaxed), Vec::new(), true)
            }
            Err(e) => return Err(e.into()),
        };
    // The consumer has written on since the pump's last report.
    progress.last_word();
    undelivered_streams.extend(
        late_lpcm
            .refused
            .into_iter()
            .filter(|t| carried.contains(t)),
    );
    for &track in &late.bare {
        tracing::warn!(target: "mux", track, "a track's decoder configuration never arrived; the track cannot be decoded");
    }
    undelivered_streams.extend(&late.bare);
    undelivered_streams.extend(unread);
    undelivered_streams.extend(
        late_configs
            .lost
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter(),
    );
    for (track, frames) in stream.config_changes() {
        tracing::warn!(
            target: "mux",
            track,
            frames,
            "in-band codec config changed mid-track; those frames do not match the track header (LPCM drops them, other tracks keep the first config)"
        );
        if carried.contains(&track) {
            undelivered_streams.push(track);
        }
    }
    undelivered_streams.sort_unstable();
    undelivered_streams.dedup();
    if !undelivered_streams.is_empty() {
        tracing::warn!(
            target: "mux",
            streams = ?undelivered_streams,
            "output sink could not deliver every planned stream; the file does not match \
             the pre-mux plan (surfaced as MuxOutcome::undelivered_streams)"
        );
    }

    if !mux_run_completed(interrupted, finalize_failed, halt.is_cancelled()) {
        return Ok(MuxOutcome {
            completed: false,
            halted: halt.is_cancelled(),
            output_opened: true,
            bytes_written,
            errors: stream.errors().saturating_add(flush.lost()),
            lost_bytes: stream.lost_bytes(),
            streams: num_streams,
            undelivered_streams,
        });
    }

    // ── Zero-output / NoStreams gate ── A natural drain that wrote no streams
    // or not a single payload byte is the empty/undecryptable-input silent
    // failure — refuse to report it complete.
    if num_streams == 0 || bytes_written == 0 {
        return Err(Error::NoStreams.into());
    }

    Ok(MuxOutcome {
        completed: true,
        halted: false,
        output_opened: true,
        bytes_written,
        errors: stream.errors().saturating_add(flush.lost()),
        lost_bytes: stream.lost_bytes(),
        streams: num_streams,
        undelivered_streams,
    })
}

// Late `(track, codec_private)` pairs from the reader, drained by the sink. `queued` lets
// the sink skip the lock on every frame that finds nothing queued, which is almost all.
#[derive(Default)]
struct LateQueue {
    queued: AtomicBool,
    configs: std::sync::Mutex<Vec<(usize, Vec<u8>)>>,
    // Tracks whose late config the sink could not take.
    lost: std::sync::Mutex<Vec<usize>>,
}

// Tracks whose config is still to come, and those of them with frames already sent.
#[derive(Default)]
struct LateTracks {
    waiting: Vec<usize>,
    bare: Vec<usize>,
}

impl LateTracks {
    fn sent(&mut self, track: usize) {
        if self.waiting.contains(&track) && !self.bare.contains(&track) {
            self.bare.push(track);
        }
    }
}

type LateConfigs = Arc<LateQueue>;

fn lock_late(q: &LateQueue) -> std::sync::MutexGuard<'_, Vec<(usize, Vec<u8>)>> {
    q.configs
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

// Move tracks whose codec_private has now resolved from `pending` to the queue.
fn collect_late_configs(stream: &dyn PesSource, pending: &mut Vec<usize>, out: &LateConfigs) {
    pending.retain(|&track| match stream.codec_private(track) {
        Some(cp) => {
            lock_late(out).push((track, cp));
            out.queued.store(true, Ordering::Release);
            false
        }
        None => true,
    });
}

// Bytes of frames read past the header gate while looking for TrueHD major syncs: about
// the 8 MiB of title start the playlist-era probe read.
const TRUEHD_PROBE_BYTES: usize = 8 * 1024 * 1024;
// Bytes of one TrueHD track kept for the major-sync parse.
const TRUEHD_PROBE_TRACK_BYTES: usize = 1024 * 1024;

// What a buffered frame costs: the memory its payload holds, and never less than its record,
// so empty frames cannot queue without bound.
pub(crate) fn buffered_cost(f: &PesFrame) -> usize {
    f.data.capacity().max(std::mem::size_of::<PesFrame>())
}

/// Header completion (BUG-6): a playlist labels a 7.1/Atmos TrueHD track 5.1, so read on into
/// `buffered` until each TrueHD track shows a major sync (at most `TRUEHD_PROBE_BYTES`) and
/// label it from that. `Ok(false)` when a Stop ended the read. A title that opens with a
/// bumper gets the bumper's layout here; the MKV writer corrects it when it finishes.
fn complete_truehd(
    stream: &mut dyn PesSource,
    buffered: &mut Vec<PesFrame>,
    streams: &mut [crate::disc::Stream],
    halt: &Halt,
) -> std::io::Result<bool> {
    use crate::disc::{Codec, Stream as Track};
    let mut pending: Vec<usize> = (0..streams.len())
        .filter(|&i| matches!(&streams[i], Track::Audio(a) if matches!(a.codec, Codec::TrueHd)))
        .collect();
    let mut payload: std::collections::HashMap<usize, Vec<u8>> = Default::default();
    // Title bytes read here, by payload: the budget is how far to look, not memory.
    let mut probed = 0usize;
    let mut seen = 0;
    while !pending.is_empty() {
        while seen < buffered.len() && !pending.is_empty() {
            let f = &buffered[seen];
            seen += 1;
            let Some(pos) = pending.iter().position(|&t| t == f.track) else {
                continue;
            };
            let buf = payload.entry(f.track).or_default();
            if buf.len() >= TRUEHD_PROBE_TRACK_BYTES {
                continue;
            }
            buf.extend_from_slice(&f.data);
            let has_sync =
                memchr::memmem::find(&f.data, &super::codec::truehd::MAJOR_SYNC).is_some();
            if let (true, Track::Audio(a)) = (has_sync, &mut streams[f.track])
                && crate::disc::correct_truehd_stream(a, buf)
            {
                pending.remove(pos);
            }
        }
        if pending.is_empty() || probed > TRUEHD_PROBE_BYTES {
            break;
        }
        if halt.is_cancelled() {
            return Ok(false);
        }
        match stream.read() {
            Ok(Some(f)) => {
                probed = probed.saturating_add(f.data.len().max(std::mem::size_of::<PesFrame>()));
                buffered.push(f);
            }
            Ok(None) => break,
            Err(e) if crate::error::is_halt(&e) => return Ok(false),
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

// The sink for `dest_url`; a test may substitute its own (thread-local seam).
fn open_output(
    dest: Result<PesOutput<'_>, Error>,
    title: &DiscTitle,
    source: Option<&SourceInfo>,
    flush: super::resolve::OutputFlush<'_>,
    default_audio_language: Option<&str>,
) -> std::io::Result<super::pes_output::Opened> {
    #[cfg(test)]
    if let Some(sink) = tests::TEST_SINK.with(|s| s.borrow_mut().take()) {
        return Ok((sink, None));
    }
    dest?.open_with_default_audio(title, source, Some(&flush), default_audio_language)
}

// The frames to send next, and what they cost.
#[derive(Default)]
struct FrameGroup {
    frames: [Option<PesFrame>; GROUP_FRAMES],
    len: usize,
    cost: u64,
}

impl FrameGroup {
    // Not on a full group.
    fn push(&mut self, frame: PesFrame) {
        self.cost += buffered_cost(&frame) as u64;
        self.frames[self.len] = Some(frame);
        self.len += 1;
    }

    fn is_full(&self) -> bool {
        self.len == GROUP_FRAMES || self.cost >= GROUP_BYTES
    }
}

// Frames on their way to the write consumer. Their bytes count as queued until they are dropped,
// whether they were written, or discarded by a consumer that failed.
struct Queued {
    frames: [Option<PesFrame>; GROUP_FRAMES],
    _held: HeldBytes,
}

struct HeldBytes {
    queued: Arc<AtomicU64>,
    cost: u64,
}

impl Drop for HeldBytes {
    fn drop(&mut self) {
        self.queued.fetch_sub(self.cost, Ordering::AcqRel);
    }
}

// Wait until `cost` more bytes fit the queue; a group always goes into an empty one.
// False on a Stop.
fn wait_for_bytes<R: Send + 'static>(
    pipe: &Pipeline<Queued, R>,
    queued: &AtomicU64,
    cost: u64,
    halt: &Halt,
) -> bool {
    loop {
        let now = queued.load(Ordering::Acquire);
        if now == 0
            || now.saturating_add(cost) <= HEADER_BUFFER_CAP_BYTES as u64
            || pipe.consumer_gone()
        {
            return true;
        }
        if halt.wait(WAIT_SLICE).is_err() {
            return false;
        }
    }
}

// What the write consumer hands back once the container is finalised.
struct SinkClose {
    bytes: u64,
    undelivered: Vec<usize>,
}

// Write-side `Sink`: applies each frame to the counting output stream and
// finalises the container on close. `close()` returns the payload-byte count
// plus any undelivered streams (see `MuxOutcome::undelivered_streams`).
struct WriteSink {
    output: CountingStream,
    bytes: Arc<AtomicU64>,
    late_configs: LateConfigs,
    // Set by the driver once the title was read to its end. Unset, the output is incomplete:
    // a failed or stopped read, or a panic that unwound past the driver.
    complete: Arc<AtomicBool>,
    // Set once the driver gave up on this consumer: the rest of a group is not written.
    abandoned: Arc<AtomicBool>,
    // The output's flush counters: told when a committed close begins.
    flush: FlushProgress,
}

impl WriteSink {
    fn end(mut self, complete: bool) -> Result<SinkClose, Error> {
        self.apply_late_configs()?;
        let ended = match complete {
            true => self.output.finish(),
            false => self.output.finish_incomplete(),
        };
        // A Stop that only ended a flush's wait left every byte written; one that refused a write
        // did not.
        match ended.map_err(Error::from) {
            Err(Error::Halted) if !complete => {
                if self.flush.write_stopped() {
                    tracing::warn!(target: "mux", "a Stop ended the output before its last writes; its index or end is missing");
                }
            }
            r => r?,
        }
        // Sample AFTER finish(): the mp4 sink decides its drops there.
        Ok(SinkClose {
            bytes: self.output.bytes_written(),
            undelivered: self.output.undelivered_streams(),
        })
    }

    // End an output that `cause` cut short. The cause is the title's verdict: ending the
    // output can fail (an mkv with no frames is `MkvInvalid`), which is logged, never returned.
    fn end_cut_short(self, cause: &str) -> Result<SinkClose, Error> {
        let bytes = self.bytes.clone();
        self.end(false).or_else(|e| {
            tracing::warn!(target: "mux", error = %e, "the output was cut short by {cause}, and ending it failed too");
            Ok(SinkClose {
                bytes: bytes.load(Ordering::Relaxed),
                undelivered: Vec::new(),
            })
        })
    }

    fn apply_late_configs(&mut self) -> Result<(), Error> {
        if !self.late_configs.queued.swap(false, Ordering::Acquire) {
            return Ok(());
        }
        let late = std::mem::take(&mut *lock_late(&self.late_configs));
        for (track, cp) in late {
            if !self
                .output
                .set_codec_private(track, &cp)
                .map_err(Error::from)?
            {
                tracing::warn!(target: "mux", track, "the output cannot take a decoder configuration that arrived late; the track cannot be decoded");
                self.late_configs
                    .lost
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(track);
            }
        }
        Ok(())
    }
}

impl Sink<Queued> for WriteSink {
    type Output = SinkClose;

    fn apply(&mut self, queued: Queued) -> Result<Flow, Error> {
        // `_held` keeps the bytes counted until the writes have returned.
        let Queued { frames, _held } = queued;
        self.apply_late_configs()?;
        for frame in frames.into_iter().flatten() {
            if self.abandoned.load(Ordering::Relaxed) {
                return Err(Error::Halted);
            }
            self.output.write_owned(frame).map_err(Error::from)?;
            self.bytes
                .store(self.output.bytes_written(), Ordering::Relaxed);
            self.flush.progress().bump();
        }
        Ok(Flow::Continue)
    }

    fn close(self) -> Result<SinkClose, Error> {
        match self.complete.load(Ordering::Relaxed) {
            false => self.end_cut_short("a failure before the title's end"),
            // Committed: its last writes and index go through even if a Stop lands now.
            true => {
                self.flush.begin_close();
                self.end(true)
            }
        }
    }

    // A stopped title is incomplete too: a wire sink must not end it cleanly.
    fn close_stopped(self) -> Result<SinkClose, Error> {
        self.end_cut_short("a stop")
    }
}

#[cfg(test)]
#[path = "driver_tests.rs"]
mod tests;
