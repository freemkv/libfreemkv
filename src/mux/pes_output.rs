//! The PES outputs: one closed enum per destination that answers what it carries ([`fit`]),
//! what it takes ([`caps`]) and opens its sink ([`open`]), so no caller matches on schemes.
//!
//! [`fit`]: PesOutput::fit
//! [`caps`]: PesOutput::caps
//! [`open`]: PesOutput::open

use super::demux_sink::{DemuxOptions, DemuxSink, TrackKind};
use super::fit::{FitReport, keep_fit};
use super::network::NetworkStream;
use super::null::NullStream;
use super::resolve::{
    IO_BUF_SIZE, OutputFlush, SinkCaps, StreamUrl, parse_url, validate_dir_path,
    validate_file_path, validate_network_addr,
};
use super::stdio::StdioStream;
use super::videomap::SourceInfo;
use super::{M2tsStream, MkvStream};
use crate::disc::DiscTitle;
use crate::error::Error;
use crate::pes::PesSink;
use std::io;
use std::path::{Path, PathBuf};

/// An opened sink and the identity of the file it writes (`None` for a non-file sink, or
/// when the handle's fstat failed).
pub(crate) type Opened = (Box<dyn PesSink>, Option<(u64, u64)>);

// Every caps flag set: what a sink with no restriction (or a non-PES URL) reports.
pub(crate) const FULL: SinkCaps = SinkCaps {
    needs_frames: true,
    carries_mp2_extensions: true,
};

// Tracks the plan leaves out are dropped without a trace by the sink: say so once.
fn warn_skipped(report: &FitReport, container: &str) {
    for (stream, reason) in &report.skipped {
        tracing::warn!(target: "mux", stream, reason = ?reason, "{container} cannot carry this track; left out");
    }
}

// Whether the plan leaves out every track the title has.
fn all_refused(plan: &FitReport) -> bool {
    plan.included.is_empty() && !plan.skipped.is_empty()
}

/// One PES output destination, parsed from its URL.
pub(crate) enum PesOutput<'u> {
    Mkv(&'u Path),
    Mp4(&'u Path),
    Mpg(&'u Path),
    M2ts(&'u Path),
    Network(&'u str),
    Stdio,
    Null,
    /// `demux://`: every track to its own file, with the chapters sidecar.
    Demux(&'u Path),
    /// `video://`, `audio://`, `sub://`: the tracks of one class, no sidecar.
    Tracks {
        dir: &'u Path,
        kind: TrackKind,
        scheme: &'static str,
    },
    Fvi(&'u Path),
    Chapters(&'u Path),
    Json(&'u Path),
}

impl<'u> PesOutput<'u> {
    /// The PES output `url` names: [`Error::StreamReadOnly`] for one that is not a PES sink
    /// (`disc://`, `iso://`, `dir://`), [`Error::StreamUrlInvalid`] for an unknown one.
    pub(crate) fn of(url: &'u StreamUrl) -> Result<Self, Error> {
        let tracks = |dir: &'u Path, kind| PesOutput::Tracks {
            dir,
            kind,
            scheme: url.info().name,
        };
        Ok(match url {
            StreamUrl::Mkv { path } => PesOutput::Mkv(path),
            StreamUrl::Mp4 { path } => PesOutput::Mp4(path),
            StreamUrl::Mpg { path } => PesOutput::Mpg(path),
            StreamUrl::M2ts { path } => PesOutput::M2ts(path),
            StreamUrl::Network { addr } => PesOutput::Network(addr),
            StreamUrl::Stdio => PesOutput::Stdio,
            StreamUrl::Null => PesOutput::Null,
            StreamUrl::Demux { dir } => PesOutput::Demux(dir),
            StreamUrl::Video { dir } => tracks(dir, TrackKind::Video),
            StreamUrl::Audio { dir } => tracks(dir, TrackKind::Audio),
            StreamUrl::Sub { dir } => tracks(dir, TrackKind::Subtitle),
            StreamUrl::Fvi { path } => PesOutput::Fvi(path),
            StreamUrl::Chapters { path } => PesOutput::Chapters(path),
            StreamUrl::Json { path } => PesOutput::Json(path),
            StreamUrl::Unknown { raw } => return Err(Error::StreamUrlInvalid { url: raw.clone() }),
            // `iso://`/`dir://` are written whole-disc (`crate::io::open_block_sink`,
            // `crate::io::open_tree_sink`); `disc://` is input only.
            StreamUrl::Disc { .. } | StreamUrl::Iso { .. } | StreamUrl::Dir { .. } => {
                return Err(Error::StreamReadOnly);
            }
        })
    }

    /// The caps of the output `url`; a non-PES URL reports every flag set.
    pub(crate) fn caps_of(url: &StreamUrl) -> SinkCaps {
        PesOutput::of(url).map_or(FULL, |out| out.caps())
    }

    /// What this sink takes (pipeline design §2.2 sink caps).
    pub(crate) fn caps(&self) -> SinkCaps {
        match self {
            PesOutput::Chapters(_) | PesOutput::Json(_) => SinkCaps {
                needs_frames: false,
                ..FULL
            },
            PesOutput::Mkv(_)
            | PesOutput::Mp4(_)
            | PesOutput::M2ts(_)
            | PesOutput::Demux(_)
            | PesOutput::Tracks {
                kind: TrackKind::Audio,
                ..
            } => SinkCaps {
                carries_mp2_extensions: false,
                ..FULL
            },
            PesOutput::Mpg(_)
            | PesOutput::Network(_)
            | PesOutput::Stdio
            | PesOutput::Null
            | PesOutput::Tracks { .. }
            | PesOutput::Fvi(_) => FULL,
        }
    }

    /// The pre-mux plan of `title` for this sink (see [`super::fit::fit_report`]).
    pub(crate) fn fit(&self, title: &DiscTitle) -> FitReport {
        match self {
            PesOutput::Mpg(_) => super::mpg::plan(title).report,
            PesOutput::Mp4(_) => super::mp4::fit_report(title),
            PesOutput::M2ts(_) => keep_fit(title, None, |i| super::m2ts::fit_refusal(title, i)),
            PesOutput::Mkv(_) => keep_fit(title, None, |i| {
                title.streams.get(i).and_then(super::mkv::fit_refusal)
            }),
            PesOutput::Tracks { kind, .. } => keep_fit(title, Some(*kind), |_| None),
            PesOutput::Network(_)
            | PesOutput::Stdio
            | PesOutput::Null
            | PesOutput::Demux(_)
            | PesOutput::Fvi(_)
            | PesOutput::Chapters(_)
            | PesOutput::Json(_) => keep_fit(title, None, |_| None),
        }
    }

    /// Open the sink for `title`; `source` is the input's provenance (`fvi://` records it,
    /// and no file output may overwrite it) and `flush` the counters a file output shares with the mux.
    pub(crate) fn open(
        self,
        title: &DiscTitle,
        source: Option<&SourceInfo>,
        flush: Option<&OutputFlush>,
    ) -> io::Result<Opened> {
        self.open_with_default_audio(title, source, flush, None)
    }

    pub(crate) fn open_with_default_audio(
        self,
        title: &DiscTitle,
        source: Option<&SourceInfo>,
        flush: Option<&OutputFlush>,
        default_audio_language: Option<&str>,
    ) -> io::Result<Opened> {
        let file = match &self {
            PesOutput::Mkv(p) => Some(("mkv", *p)),
            PesOutput::Mp4(p) => Some(("mp4", *p)),
            PesOutput::Mpg(p) => Some(("mpg", *p)),
            PesOutput::M2ts(p) => Some(("m2ts", *p)),
            PesOutput::Fvi(p) => Some(("fvi", *p)),
            PesOutput::Chapters(p) => Some(("chapters", *p)),
            PesOutput::Json(p) => Some(("json", *p)),
            _ => None,
        };
        if let (Some((scheme, out)), Some(src)) = (file, source)
            && writes_over_source(out, src)
        {
            tracing::error!(target: "mux", "the output would overwrite its own input; nothing was written");
            let url = format!("{scheme}://{}", out.display());
            return Err(Error::StreamUrlInvalid { url }.into());
        }
        let unfiled = |sink: io::Result<Box<dyn PesSink>>| sink.map(|sink| (sink, None));
        match self {
            PesOutput::Mkv(path) => {
                validate_file_path(path, "mkv")?;
                // A title whose every track is refused must not cost the file already there.
                if all_refused(&PesOutput::Mkv(path).fit(title)) {
                    return Err(Error::MkvInvalid.into());
                }
                // Wrap in `WritebackFile` (bounded-cache) so a UHD mux to slow/
                // network staging avoids dirty-page bursts. BufWriter coalesces
                // small EBML writes; Linux fallocate(KEEP_SIZE) cuts fragmentation.
                created(path, || {
                    let (file, id) = writeback_file(path, title.size_bytes, flush)?;
                    let writer: Box<dyn super::WriteSeek + Send> =
                        Box::new(std::io::BufWriter::with_capacity(IO_BUF_SIZE, file));
                    let mut sink = MkvStream::create_with_default_audio(
                        writer,
                        title,
                        Some(path),
                        default_audio_language,
                    )?;
                    if let Some(f) = flush {
                        sink.set_flush(f.progress.clone());
                    }
                    Ok((Box::new(sink), id))
                })
            }
            PesOutput::Mp4(path) => {
                validate_file_path(path, "mp4")?;
                // A title this container refuses must not cost the file already there.
                super::mp4::Mp4Sink::create(io::empty(), title)?;
                warn_skipped(&super::mp4::fit_report(title), "MP4");
                // Bounded-cache writeback (like mkv://); the mdat backpatch is an ordinary
                // seek WritebackFile handles. BufWriter coalesces moov writes.
                created(path, || {
                    let (file, id) = writeback_file(path, title.size_bytes, flush)?;
                    let writer = std::io::BufWriter::with_capacity(IO_BUF_SIZE, file);
                    let mut sink = super::mp4::Mp4Sink::create(writer, title)?;
                    if let Some(f) = flush {
                        sink.set_flush(f.progress.clone());
                    }
                    Ok((Box::new(sink), id))
                })
            }
            PesOutput::Mpg(path) => {
                validate_file_path(path, "mpg")?;
                // A title this container refuses must not cost the file already there.
                super::mpg::MpgSink::create(io::empty(), title)?;
                warn_skipped(&super::mpg::plan(title).report, "MPG");
                // Streaming pack writer, no seeks: the bounded-cache writeback as for mkv://.
                created(path, || {
                    let (file, id) = writeback_file(path, title.size_bytes, flush)?;
                    let writer = std::io::BufWriter::with_capacity(IO_BUF_SIZE, file);
                    let mut sink = super::mpg::MpgSink::create(writer, title)?;
                    if let Some(f) = flush {
                        sink.set_flush(f.progress.clone());
                    }
                    Ok((Box::new(sink), id))
                })
            }
            PesOutput::M2ts(path) => {
                validate_file_path(path, "m2ts")?;
                // A title whose every track is refused must not cost the file already there.
                if all_refused(&PesOutput::M2ts(path).fit(title)) {
                    return Err(Error::MuxEmpty.into());
                }
                created(path, || {
                    let (file, id) = writeback_file(path, title.size_bytes, flush)?;
                    let writer = std::io::BufWriter::with_capacity(IO_BUF_SIZE, file);
                    let mut sink = M2tsStream::create(writer, title)?;
                    if let Some(f) = flush {
                        sink.set_flush(f.progress.clone());
                    }
                    Ok((Box::new(sink), id))
                })
            }
            PesOutput::Network(addr) => {
                // `NetworkStream::connect` refuses only unspecified/multicast/
                // broadcast targets; LAN and loopback hosts are allowed.
                validate_network_addr(addr)?;
                let halt = flush.map(|f| f.halt);
                let stream = NetworkStream::connect_with_halt(addr, halt)?.meta(title);
                Ok((Box::new(stream), None))
            }
            PesOutput::Stdio => Ok((Box::new(StdioStream::output(title)), None)),
            PesOutput::Null => Ok((Box::new(NullStream::new(title)), None)),
            // The CLI's full `--demux/--naming/--delay/--container/--chapters` flags are not
            // here: this is the default option set, its base seeded from the playlist name.
            PesOutput::Demux(dir) => {
                validate_dir_path(dir, "demux")?;
                unfiled(demux_sink_output(
                    dir,
                    title,
                    DemuxOptions::default(),
                    flush,
                ))
            }
            PesOutput::Tracks { dir, kind, scheme } => {
                validate_dir_path(dir, scheme)?;
                let opts = DemuxOptions {
                    kind_filter: Some(kind),
                    export_chapters: false,
                    ..Default::default()
                };
                unfiled(demux_sink_output(dir, title, opts, flush))
            }
            // The header's `source` describes the INPUT, from caller-supplied `source`,
            // never `path`, which previously broke reproducibility.
            PesOutput::Fvi(path) => {
                validate_file_path(path, "fvi")?;
                created(path, || {
                    let (file, id) = open_file(path, flush)?;
                    let source = source.cloned().unwrap_or_default();
                    let sink = super::fvi_sink::FviSink::create(file, title, source);
                    Ok((Box::new(sink), id))
                })
            }
            // `chapters://`/`json://` write title metadata at construction and
            // ignore the PES stream (see `meta_sink`).
            PesOutput::Chapters(path) => {
                validate_file_path(path, "chapters")?;
                created(path, || {
                    let (file, id) = open_file(path, flush)?;
                    let sink = super::meta_sink::ChaptersSink::create(file, path, title)?;
                    Ok((Box::new(sink), id))
                })
            }
            PesOutput::Json(path) => {
                validate_file_path(path, "json")?;
                created(path, || {
                    let (file, id) = open_file(path, flush)?;
                    Ok((
                        Box::new(super::meta_sink::JsonSink::create(file, title)?),
                        id,
                    ))
                })
            }
        }
    }
}

// Folders of a disc tree that titles are read from.
const DISC_FOLDERS: [&str; 8] = [
    "BDMV",
    "CERTIFICATE",
    "AACS",
    "SCAA",
    "VIDEO_TS",
    "AUDIO_TS",
    "HVDVD_TS",
    "ADV_OBJ",
];

// Whether writing `out` would destroy the input. Only an existing regular file can: a device,
// a pipe and a new file never do.
fn writes_over_source(out: &Path, source: &SourceInfo) -> bool {
    let Ok(meta) = std::fs::metadata(out) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    let url = parse_url(&source.path);
    let src = match &url {
        StreamUrl::Unknown { raw } => Path::new(raw),
        url => match url.path() {
            Some(p) => p,
            None => return false,
        },
    };
    let canonical = out.canonicalize().ok();
    let same = |other: &Path| same_file(out, &meta, canonical.as_deref(), other);
    let over = |src: &Path| same(src) || (src.is_dir() && in_disc_tree(src, same));
    over(src) || read_names(src).iter().any(|p| over(p))
}

// The files `src` may also stand for: a byte that is not UTF-8 became U+FFFD in it, so such a
// part is looked up among the names of its folder. Empty when no part holds one.
fn read_names(src: &Path) -> Vec<PathBuf> {
    if !src.to_string_lossy().contains('\u{FFFD}') {
        return Vec::new();
    }
    let mut found = vec![PathBuf::new()];
    for part in src.components() {
        let name = part.as_os_str();
        let Some(want) = name.to_str().filter(|s| s.contains('\u{FFFD}')) else {
            found.iter_mut().for_each(|p| p.push(name));
            continue;
        };
        found = (found.iter())
            .map(|d| {
                if d.as_os_str().is_empty() {
                    Path::new(".")
                } else {
                    d.as_path()
                }
            })
            .filter_map(|d| std::fs::read_dir(d).ok())
            .flat_map(|dir| dir.flatten())
            .filter(|e| e.file_name().to_string_lossy() == want)
            .map(|e| e.path())
            .collect();
    }
    found
}

// One file under two names: a symlink, another letter case, a hard link. An id alone is not
// enough, as some volumes give every file the same one: the length must agree too.
fn same_file(out: &Path, meta: &std::fs::Metadata, canonical: Option<&Path>, other: &Path) -> bool {
    use crate::io::artifact_lock::file_identity;
    let Ok(m) = std::fs::metadata(other) else {
        return false;
    };
    if !m.is_file() {
        return false;
    }
    if let Some(a) = canonical
        && other.canonicalize().is_ok_and(|b| a == b)
    {
        return true;
    }
    m.len() == meta.len()
        && matches!((file_identity(out), file_identity(other)), (Ok(a), Ok(b)) if a == b)
}

// Whether `same` holds for a file in the disc folders of `root`. A symlinked folder is not
// entered, as the folder image does not.
fn in_disc_tree(root: &Path, same: impl Fn(&Path) -> bool) -> bool {
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let top = dir == root;
        for e in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let is_dir = e.file_type().is_ok_and(|t| t.is_dir());
            let name = e.file_name();
            let disc = || DISC_FOLDERS.iter().any(|d| name.eq_ignore_ascii_case(d));
            if is_dir && (!top || disc()) {
                dirs.push(e.path());
            } else if !is_dir && !top && same(&e.path()) {
                return true;
            }
        }
    }
    false
}

// Failed sink creation: best-effort unlink after regular-file and identity checks of the
// create_new file. Replacement between observation and unlink can be removed; another
// writer sharing our inode cannot be distinguished.
fn created(path: &Path, open: impl FnOnce() -> io::Result<Opened>) -> io::Result<Opened> {
    created_then(path, || {}, open)
}

// `created` with `made` run once the file is created (tests swap the path there).
fn created_then(
    path: &Path,
    made: impl FnOnce(),
    open: impl FnOnce() -> io::Result<Opened>,
) -> io::Result<Opened> {
    use crate::io::artifact_lock::file_identity_of;
    let ours = match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(file) => {
            made();
            Some(file_identity_of(&file))
        }
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => None,
        Err(e) => return Err(e),
    };
    let sink = open();
    match ours {
        Some(Ok(id)) if sink.is_err() && regular_identity(path) == Some(id) => {
            if let Err(e) = std::fs::remove_file(path) {
                tracing::warn!(target: "mux", error = %e, "a failed output's new file could not be removed");
            }
        }
        // Not provably ours without its identity: kept, never removed by name alone.
        Some(Err(e)) if sink.is_err() => {
            tracing::warn!(target: "mux", error = %e, "a failed output's new file is kept: its identity could not be read");
        }
        _ => {}
    }
    sink
}

// The identity of the regular file `path` names, read without following a symlink.
pub(super) fn regular_identity(path: &Path) -> Option<(u64, u64)> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) => {
            tracing::warn!(target: "mux", error = %e, "a failed output's new file is kept: its identity could not be read");
            return None;
        }
    };
    if !meta.file_type().is_file() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Some((meta.dev(), meta.ino()))
    }
    #[cfg(not(unix))]
    crate::io::artifact_lock::file_identity(path).ok()
}

// Free space a reservation leaves for everything else on the disk.
const RESERVE_HEADROOM: u64 = 1024 * 1024 * 1024;

// Whether reserving `size` leaves the headroom. `old` is what truncating the file there now
// gives back. Free space that cannot be read is no reason to skip.
fn reservation_fits(size: u64, free: Option<u64>, old: u64) -> bool {
    free.is_none_or(|f| size.saturating_add(RESERVE_HEADROOM) <= f.saturating_add(old))
}

// A file output's bounded-cache writer, sharing `flush` when given, and its identity.
fn writeback_file(
    path: &Path,
    size_hint: u64,
    flush: Option<&OutputFlush>,
) -> io::Result<(crate::io::WritebackFile, Option<(u64, u64)>)> {
    // The reservation only speeds the write up: skip it where it would fill the disk.
    let old = std::fs::metadata(path).map_or(0, |m| m.len());
    let free = crate::io::tree_sink::available_space(path);
    let mut w = if reservation_fits(size_hint, free, old) {
        crate::io::WritebackFile::create_with_size_hint(path, size_hint)?
    } else {
        tracing::debug!(target: "mux", bytes = size_hint, "too little free space to reserve the output; written without a reservation");
        crate::io::WritebackFile::create(path)?
    };
    if let Some(f) = flush {
        w.set_flush_progress(f.progress.clone());
        w.set_halt(f.halt.clone());
    }
    let id = w.identity().ok();
    Ok((w, id))
}

// A text output created (truncated) at `path`, sharing `flush`, and its identity.
fn open_file(
    path: &Path,
    flush: Option<&OutputFlush>,
) -> io::Result<(TextFile, Option<(u64, u64)>)> {
    let share = flush.map(|f| (f.progress.clone(), f.halt.clone()));
    TextFile::create(path, share)
}

/// A small text output: a file through the bounded flush, anything else (a device, a pipe),
/// which has neither a position nor a flush, as it is.
pub(crate) enum TextFile {
    Paced(Box<crate::io::WritebackFile>),
    Plain(std::fs::File),
}

impl TextFile {
    /// Create (truncate) `path`, sharing `flush` and `halt` when given.
    pub(super) fn create(
        path: &Path,
        share: Option<(crate::io::FlushProgress, crate::halt::Halt)>,
    ) -> io::Result<(Self, Option<(u64, u64)>)> {
        let file = std::fs::File::create(path)?;
        let id = crate::io::artifact_lock::file_identity_of(&file).ok();
        if !file.metadata().is_ok_and(|m| m.is_file()) {
            return Ok((TextFile::Plain(file), id));
        }
        let mut w = crate::io::WritebackFile::new(file)?;
        if let Some((progress, halt)) = share {
            w.set_flush_progress(progress);
            w.set_halt(halt);
        }
        Ok((TextFile::Paced(Box::new(w)), id))
    }
}

impl From<std::fs::File> for TextFile {
    fn from(file: std::fs::File) -> Self {
        TextFile::Plain(file)
    }
}

impl io::Write for TextFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            TextFile::Paced(w) => w.write(buf),
            TextFile::Plain(f) => f.write(buf),
        }
    }

    // Bounded, so a storage stall fails it; a Stop ends it unless the close is committed.
    fn flush(&mut self) -> io::Result<()> {
        let r = match self {
            TextFile::Paced(w) if w.flush_progress().is_closing() => w.flush(),
            TextFile::Paced(w) => w.flush_stoppable(),
            TextFile::Plain(f) => f.flush(),
        };
        match r {
            Err(e) if no_flush_here(&e) => {
                tracing::warn!(target: "mux", error = %e, "this volume cannot flush a file; written without");
                Ok(())
            }
            r => r,
        }
    }
}

// The volume has no flush call at all, as opposed to one that failed.
fn no_flush_here(e: &io::Error) -> bool {
    #[cfg(unix)]
    if matches!(
        e.raw_os_error(),
        Some(libc::ENOTSUP | libc::ENOSYS | libc::EINVAL)
    ) {
        return true;
    }
    e.kind() == io::ErrorKind::Unsupported
}

// A `DemuxSink` over `dir`, its base name seeded from the playlist name.
fn demux_sink_output(
    dir: &Path,
    title: &DiscTitle,
    mut opts: DemuxOptions,
    flush: Option<&OutputFlush>,
) -> io::Result<Box<dyn PesSink>> {
    if !title.playlist.is_empty() {
        opts.base = title.playlist.clone();
    }
    Ok(Box::new(DemuxSink::open(dir, title, &opts, flush)?))
}

#[cfg(test)]
#[path = "pes_output_tests.rs"]
mod tests;
