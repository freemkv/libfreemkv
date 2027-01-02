//! libfreemkv -- Open source optical drive library for 4K UHD / Blu-ray / DVD.
//!
//! Handles drive access, disc structure parsing, AACS decryption, and raw sector reading.
//!
//! # Quick Start
//!
//! ```no_run
//! use libfreemkv::{Drive, Disc, ScanOptions, find_drive};
//!
//! let mut drive = find_drive().expect("no optical drive found");
//! drive.wait_ready().unwrap();
//! drive.init().unwrap();
//! let disc = Disc::scan(&mut drive, &ScanOptions::default()).unwrap();
//!
//! for title in &disc.titles {
//!     println!("{} -- {} streams", title.duration_display(), title.streams.len());
//! }
//! ```
//!
//! [`mux_url`] muxes any input URL, a live `disc://` drive included, to any output URL:
//!
//! ```no_run
//! # fn run() -> std::io::Result<()> {
//! let opts = libfreemkv::MuxOptions::default();
//! // One run context: its halt stops every stage, its events hear the progress.
//! let ctx = libfreemkv::Ctx::default();
//! let done = libfreemkv::mux_url("iso://disc.iso", None, "mkv://Movie.mkv", &opts, &ctx)?;
//! // Streams the output could not carry are named, never dropped in silence.
//! assert!(done.completed && done.undelivered_streams.is_empty());
//! # Ok(())
//! # }
//! ```
//!
//! A caller that pumps [`input`] to [`output`] itself must hold the frames until
//! `headers_ready()`, then copy each `codec_private(i)` into `title.codec_privates`
//! before it opens the output.

#![allow(private_interfaces, private_bounds, unused_imports, clippy::all)]

/// Single source of truth for every freemkv version surface.
///
/// Built from two build-time values of `build.rs`: the package version, which the
/// `FREEMKV_BUILD_LABEL` env overrides, and the git short hash. The CLI's `--version`, the MKV
/// muxing/writing-application field and the FVI generator tag all derive from this constant, so
/// a binary reports the exact label it stamps into the files it produces.
pub const VERSION_LABEL: &str = concat!(env!("FREEMKV_VERSION"), env!("GIT_SUFFIX"));

/// The muxing/writing-application string written into MKV output
/// (`"freemkv <version> (g<hash>)"`). Only the ripping tree muxes, so this is
/// gated with it — a transport-only build has no MKV writer to stamp.
#[cfg(all(feature = "rip", any(test, not(feature = "test-util"))))]
pub(crate) const MUX_APP: &str = concat!("freemkv ", env!("FREEMKV_VERSION"), env!("GIT_SUFFIX"));

// ─── Always compiled ────────────────────────────────────────────────────────
// Transport-only surface (`--features scsi`, `default-features = false`): `error`
// = SCSI error variants, `scsi` = passthrough. Rip tree (heavy deps) gated below.
pub mod error;
// `halt` is std-only; ungated so the `loom` job (`--features scsi`) can model it.
pub mod halt;
pub mod scsi;
pub mod spec;

// ─── Ripping tree (feature = "rip") ─────────────────────────────────────────
// Drive lifecycle, disc/UDF/MPLS/CLPI parsing, AACS/CSS decrypt, PES/mux and the
// freemkv-unlock seam (plus heavy deps). Gated so `scsi`-only stays lean.
#[cfg(feature = "rip")]
pub mod aacs;
#[cfg(feature = "rip")]
pub(crate) mod bdnav;
#[cfg(feature = "rip")]
pub(crate) mod bytes;
#[cfg(feature = "rip")]
pub(crate) mod clpi;
#[cfg(feature = "rip")]
pub mod consts;
#[cfg(feature = "rip")]
pub mod css;
#[cfg(feature = "rip")]
pub mod ctx;
#[cfg(feature = "rip")]
pub mod decrypt;
#[cfg(feature = "rip")]
pub mod diag;
#[cfg(feature = "rip")]
pub mod dirimage;
#[cfg(feature = "rip")]
pub mod disc;
#[cfg(feature = "rip")]
pub mod drive;
#[cfg(feature = "rip")]
pub(crate) mod dvdnav;
#[cfg(feature = "rip")]
pub mod event;
#[cfg(all(test, feature = "rip"))]
mod harness;
#[cfg(feature = "rip")]
pub mod hex;
#[cfg(feature = "rip")]
pub(crate) mod identity;
#[cfg(feature = "rip")]
pub(crate) mod ifo;
#[cfg(feature = "rip")]
pub mod io;
#[cfg(feature = "rip")]
pub mod keys;
#[cfg(feature = "rip")]
pub mod keysource;
#[cfg(feature = "rip")]
pub mod labels;
#[cfg(feature = "rip")]
pub(crate) mod mpls;
#[cfg(feature = "rip")]
pub mod mux;
#[cfg(feature = "rip")]
pub mod pes;
#[cfg(feature = "rip")]
pub(crate) mod platform;
#[cfg(feature = "rip")]
pub mod progress;
#[cfg(feature = "rip")]
pub mod sector;
#[cfg(feature = "rip")]
pub mod session;
#[cfg(all(feature = "rip", any(test, feature = "test-util")))]
pub mod test_util;
#[cfg(all(test, feature = "rip"))]
pub(crate) mod testlog;
#[cfg(feature = "rip")]
pub(crate) mod udf;
#[cfg(feature = "rip")]
pub(crate) mod unlock_bridge;
#[cfg(feature = "rip")]
pub mod whole_disc;

// ─── Drive lifecycle ────────────────────────────────────────────────────────
// `Drive::open(path)` → `wait_ready()` → `init()` → `Disc::scan()`. `Drive` owns
// the SCSI session.
#[cfg(feature = "rip")]
pub use drive::{Drive, DriveStatus, extract_scsi_context, find_drive};

// ─── Disc session (drive open + SCSI bring-up hoist) ─────────────────────────
// One entry point opens a drive, brings transport up, and forwards caller-built
// key material into `ScanOptions` (the library derives no certs; see `KeySpec`).
#[cfg(feature = "rip")]
pub use session::{DeviceTarget, DiscSession, Finish, KeySourceFactory, KeySpec, scan_dir, scan_iso};

// ─── Errors ─────────────────────────────────────────────────────────────────
// All fallible APIs return `Result<T, Error>`; `Error` is a typed enum with a
// numeric `code()` — no English text in the library; see `error.rs` for taxonomy.
pub use error::{Error, RemuxVerifyKind, Result, error_code, is_disc_level_no_key, is_halt, is_skippable_title_stub};

// ─── Cooperative cancellation ───────────────────────────────────────────────
// One-bit cancellation token shared by every long-running loop (mux, and the
// engine's sweep/patch passes); clone cheaply, poll `is_cancelled()` in loops.
#[cfg(feature = "rip")]
pub use halt::{Halt};

// Bounded producer/consumer primitive used by mux (and engine's sweep/patch) to
// overlap reads with writes via a consumer thread. `Sink::apply` defines
// per-item behavior; `Flow::Stop` ends the consumer cleanly, still calling `close()`.
#[cfg(feature = "rip")]
pub use io::pipeline::{DEFAULT_PIPELINE_DEPTH, Flow, Pipeline, Sink, WRITE_THROUGH_DEPTH};
#[allow(unused_imports)]
pub(crate) use io::pipeline::{WRITE_PIPELINE_DEPTH};

// ─── Bounded-cache buffered file writer ─────────────────────────────────────
// Drop-in `std::fs::File` replacement for large sequential output (mux, extract,
// sweep, patch); drains dirty pages continuously. `pub` for freemkv-engine reuse.
#[cfg(feature = "rip")]
pub use io::{WritebackFile};
/// Write an image-level source out as a sector image — what an `iso://`
/// DESTINATION means for any source that is not a physical drive. Drive sources
/// go through `freemkv_engine::copy`, which is the recovery path; see
/// [`io::image_writer`] for why the two are deliberately separate.
#[cfg(feature = "rip")]
pub(crate) use io::image_writer::write_image;

// ─── Run context: halt, events, loss counters (pipeline design §2.5) ────────
#[cfg(feature = "rip")]
pub use ctx::{Ctx, Diag};
#[allow(unused_imports)]
pub(crate) use ctx::{LossReport, Stats};
#[cfg(feature = "rip")]
pub use event::{BatchSizeReason, Event};
#[allow(unused_imports)]
pub(crate) use event::{Events, NoEvents};
#[cfg(feature = "rip")]
pub use identity::{DriveId};

// ─── Unlock seam: drive/disc unlocking (firmware, AACS cert, CSS bus-auth) lives entirely in `freemkv-unlock`; consumed via `unlock_bridge`, exposes nothing. ───

// ─── Decryption (AACS/CSS): AACS keys come only from `keys::KeyRing` (KU §2.2); `decrypt_sectors()` is for raw sector buffers (ISO patching). ───
#[cfg(feature = "rip")]
pub use decrypt::{decrypt_threads, set_decrypt_threads};
#[allow(unused_imports)]
pub(crate) use decrypt::{decrypt_sectors};

// ─── Disc structure ─────────────────────────────────────────────────────────
// `Disc::scan()` fully populates `Disc`; `Disc::identify()` is a UDF-only fast path
// for name/format display. Codec enums are canonical; never compare display strings.
#[cfg(feature = "rip")]
pub use aacs::trace::{KeyOrigin};
#[cfg(feature = "rip")]
pub use dirimage::{DirImage};
#[cfg(feature = "rip")]
pub use disc::{AacsState, AudioChannels, AudioStream, BusRoute, Clip, Codec, ColorSpace, ContentFormat, Disc, DiscFormat, DiscTitle, DriveCredentials, Extent, ExtractOptions, ExtractResult, FileResult, FrameRate, HdrFormat, LabelPurpose, LabelQualifier, Lang, LayerMap, ProtectionLabel, Resolution, SampleRate, ScanOptions, Stream, SubtitleStream, TrackPath, VideoStream, imgburn_dvd_descriptor};
#[allow(unused_imports)]
pub(crate) use disc::{ClipId, DiscId};
#[cfg(feature = "rip")]
pub use keysource::{DiscInputs, KeySource, read_encrypted_units};

// ─── Streams ────────────────────────────────────────────────────────────────
// Inputs implement `PesSource`, outputs `PesSink`. Prefer `input()`/`output()` URL
// resolvers over direct construction.
#[cfg(feature = "rip")]
pub use pes::{PesFrame};
#[cfg(feature = "rip")]
#[allow(unused_imports)]
pub(crate) use pes::{PesSink, PesSource};

#[cfg(feature = "rip")]
#[allow(unused_imports)]
pub(crate) use mux::{M2tsStream};
#[cfg(feature = "rip")]
#[allow(unused_imports)]
pub(crate) use mux::{MkvStream};
#[cfg(feature = "rip")]
#[allow(unused_imports)]
pub(crate) use mux::{NetworkStream};
#[cfg(feature = "rip")]
#[allow(unused_imports)]
pub(crate) use mux::{NullStream};
#[cfg(feature = "rip")]
#[allow(unused_imports)]
pub(crate) use mux::{StdioStream};
#[cfg(feature = "rip")]
#[allow(unused_imports)]
pub(crate) use mux::{WriteSeek};
#[cfg(feature = "rip")]
pub use mux::{SkipReason, fit_report};
#[allow(unused_imports)]
pub(crate) use mux::{FitReport};
#[cfg(feature = "rip")]
pub use mux::{InputOptions, SinkCaps, StreamUrl, disc_root_of, input, output, parse_url};
#[cfg(feature = "rip")]
pub use mux::{Medium};
#[allow(unused_imports)]
pub(crate) use mux::{SourceInfo};
#[cfg(feature = "rip")]
pub use mux::{MkvProbe, MkvProbeTrack, MkvTrackKind, parse_freemkv_version, probe_mkv, probe_mkv_with_cues};
/// Why a stream was excluded from an `mp4://` mux: the container-neutral [`SkipReason`].
#[cfg(feature = "rip")]
#[deprecated(note = "use SkipReason")]
pub(crate) type Mp4SkipReason = mux::SkipReason;
/// The plan for an `mp4://` mux: the container-neutral [`FitReport`]. A pre-mux plan is a
/// prediction; [`Mp4Sink::final_report`] says what the file holds after `finish()`.
#[cfg(feature = "rip")]
#[deprecated(note = "use FitReport")]
pub(crate) type Mp4FitReport = mux::FitReport;
#[cfg(feature = "rip")]
#[allow(unused_imports)]
pub(crate) use mux::{Mp4Sink, mp4_fit_report};
#[cfg(feature = "rip")]
pub use mux::{SchemeInfo, SourceKind, UrlTarget};
#[allow(unused_imports)]
pub(crate) use mux::{SinkKind};

// ─── Lower-level surfaces ───────────────────────────────────────────────────
// `ScsiTransport` is the platform trait Drive uses, exposed for out-of-tree
// backends. `DecryptingSectorSource` wraps any `SectorSource` to decrypt (AACS/CSS).
#[cfg(feature = "rip")]
pub use mux::select::{PidFilter, StreamSelection};
#[cfg(feature = "rip")]
pub use mux::{MuxOptions, MuxOutcome, ScannedTitle, Source, mux_url, mux_with_keys};
#[allow(unused_imports)]
pub(crate) use mux::{open_source};
pub use scsi::{DiscPresence, DriveInfo, ScsiSense, ScsiTransport, SenseFamily, disc_presence, disc_presence_probe, drive_has_disc, drive_info, list_drives};
#[allow(unused_imports)]
pub(crate) use scsi::{PresenceProbe};
#[cfg(feature = "rip")]
pub use sector::{DecryptingSectorSource, FileSectorSource, SectorSource};
#[allow(unused_imports)]
pub(crate) use sector::{PrefetchedSectorSource};
#[cfg(feature = "rip")]
pub use udf::{UdfFs, read_filesystem};
