//! Disc session — one place that opens an optical drive and brings the SCSI
//! transport up, so the consumers (CLI, autorip) stop hand-rolling the
//! `open → wait_ready → init → probe_disc → identify → scan` preamble.
//!
//! The session owns the [`Drive`] by value (tray unlock stays guaranteed via
//! `Drive::drop`) and, after [`DiscSession::scan`], the resulting [`Disc`].
//! libfreemkv resolves no keys and reads no keydb: the consumer supplies its
//! own key material via [`KeySpec`], forwarded to [`ScanOptions`] at scan time.

use crate::disc::{Disc, DiscId, DriveCredentials, ScanOptions};
use crate::drive::Drive;
use crate::error::{Error, Result};
use crate::halt::{Halt, Liveness};
use crate::keysource::KeySource;
use crate::sector::SectorSource;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// A consumer-supplied factory for the ordered AACS key-source layer.
///
/// libfreemkv builds no key sources itself (the `freemkv_keysources` crate that
/// implements [`KeySource`] depends on libfreemkv, not the other way round), so
/// the consumer hands in a way to build its sources.
/// [`KeyRing::acquire`](crate::keys::KeyRing::acquire) calls it once and keeps
/// nothing; it stays `Send + Sync` without requiring `KeySource: Send`.
pub type KeySourceFactory = Arc<dyn Fn() -> Vec<Box<dyn KeySource>> + Send + Sync>;

/// Which optical device a [`DiscSession`] should open.
pub enum DeviceTarget {
    /// Open this exact device path (e.g. `/dev/sg0`).
    Path(PathBuf),
    /// Enumerate drives and pick one that currently has media
    /// (see [`find_drive`](crate::find_drive)).
    Autodetect,
}

/// How [`DiscSession::finish`] ends a session on the handle it already holds (stop
/// design §2.5), instead of re-opening the drive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Finish {
    /// Close the handle; a tray this session locked is unlocked on the way out.
    Release,
    /// Unlock the tray (PREVENT ALLOW, Prevent 0), then close the handle.
    Unlock,
    /// Unlock the tray, then eject it (START STOP UNIT, LoEj 1). Allowed after a Stop.
    Eject,
}

/// Consumer-supplied key material for the live-drive AACS handshake.
///
/// libfreemkv does NOT read `keydb.cfg`, build a `KeydbSource`, or extract host
/// certs — that layer lives in the application (`freemkv_keysources`), which
/// depends on libfreemkv, not the other way round. The consumer builds the
/// credentials / key-source layer and passes them in here; [`DiscSession::scan`]
/// forwards them into [`ScanOptions`]. The `keydb_path` / `key_url` / `key_auth`
/// fields are carried purely for the CONSUMER's own bookkeeping — the library
/// ignores them.
#[derive(Default)]
pub struct KeySpec {
    /// Consumer bookkeeping only — the library does not read it.
    pub keydb_path: Option<PathBuf>,
    /// Consumer bookkeeping only — the library does not read it.
    pub key_url: Option<String>,
    /// Consumer bookkeeping only — the library does not read it.
    pub key_auth: Option<String>,
    /// Host cert(s) for the live-drive handshake, pre-built by the consumer.
    /// Forwarded to [`ScanOptions::credentials`] at scan time.
    pub credentials: Option<DriveCredentials>,
    /// Consumer-built key-source layer; the handshake collects host certs
    /// across these. Lent to [`ScanOptions::key_sources`] for each scan and handed back after it.
    pub key_sources: Vec<Box<dyn KeySource>>,
}

/// An opened optical drive plus the disc scanned off it.
///
/// Owns the [`Drive`] by value. Consumers that still need the raw drive (e.g.
/// to sample ciphertext for key validation, or to move it into a
/// live mux) reach it via [`Self::into_drive`]; the
/// scanned [`Disc`] comes out via [`Self::disc`] / [`Self::take_disc`].
pub struct DiscSession {
    /// The opened drive. `Some` from [`Self::open`] until [`Self::take_reader`]
    /// (live-drive mux) or [`Self::into_drive`] moves it out. The cached
    /// [`Self::device_path`] survives that move so the mux driver can still name
    /// the device in an error without the drive.
    drive: Option<Drive>,
    /// The drive is staged as the mux's reader ([`Self::stage_drive_as_reader`]): it is still
    /// held here, for [`Self::finish`], until [`Self::take_reader`] hands it out.
    staged: bool,
    /// The drive's device path, cached at [`Self::open`] so it outlives the
    /// drive's move into the mux.
    device: String,
    spec: KeySpec,
    disc: Option<Disc>,
    /// A sector source put in place of the drive, which it wins over. Only tests set it
    /// (`from_parts_for_test`); a live drive is staged in place instead (see `staged`).
    reader: Option<Box<dyn SectorSource>>,
    /// The op token from [`Self::open_with`] (stop design §2.2): every CDB, the scan and
    /// the key resolution observe it. `None` for [`Self::open`].
    halt: Option<Halt>,
    /// The op's progress from [`Self::attach_progress`] (T29): the drive's CDBs and each
    /// key-source call report to it.
    progress: Option<Liveness>,
}

// Overlay the session's key material onto `opts` without clobbering what the
// caller already set. `credentials` is cloned; `key_sources` is moved out of
// `spec` (trait objects aren't `Clone`), leaving the spec's vec empty.
fn forward_key_material(spec: &mut KeySpec, mut opts: ScanOptions) -> ScanOptions {
    if opts.credentials.is_none() {
        opts.credentials = spec.credentials.clone();
    }
    if opts.key_sources.is_empty() {
        opts.key_sources = std::mem::take(&mut spec.key_sources);
    }
    opts
}

// Hands back the sources `forward_key_material` moved, so the next scan on the same session
// still has them.
fn restore_key_sources(spec: &mut KeySpec, opts: &mut ScanOptions, took: bool) {
    if took {
        spec.key_sources = std::mem::take(&mut opts.key_sources);
    }
}

impl DiscSession {
    /// Open a drive and bring the SCSI transport up.
    ///
    /// Resolves the device (`Autodetect` → [`find_drive`](crate::find_drive)), opens it (FATAL —
    /// the only hard failure here), then runs `wait_ready` → `init` →
    /// `probe_disc`. Those three are ADVISORY: a failure is logged and discarded, and
    /// the later [`Self::scan`] is the authoritative gate. A `wait_ready` that ends on
    /// a transport fault skips `init` and `probe_disc`, so a faulted drive is sent
    /// nothing more here. No scan, no identify, no key resolution runs here.
    pub fn open(target: DeviceTarget, spec: KeySpec) -> Result<DiscSession> {
        let drive = match target {
            DeviceTarget::Path(ref path) => Drive::open(path)?,
            DeviceTarget::Autodetect => crate::drive::autodetect(None)?,
        };
        Self::bring_up(drive, spec, None)
    }

    /// [`Self::open`] under the caller's op token (stop design §2.2): the drive checks
    /// `halt` on every CDB, a Stop during the bring-up ends it `Halted` (the handle is
    /// closed), and the session keeps the token for [`Self::scan_with`] and
    /// [`Self::acquire_keys`].
    pub fn open_with(target: DeviceTarget, spec: KeySpec, halt: &Halt) -> Result<DiscSession> {
        let drive = match target {
            DeviceTarget::Path(ref path) => Drive::open_with(path, halt)?,
            DeviceTarget::Autodetect => crate::drive::autodetect(Some(halt))?,
        };
        Self::bring_up(drive, spec, Some(halt.clone()))
    }

    /// A session over a drive the caller already opened, with no bring-up and no scan:
    /// for a follow-up such as an on-demand eject that must end through [`Self::finish`]
    /// on this one handle rather than a second open (stop design §2.5).
    pub fn from_drive(drive: Drive) -> DiscSession {
        let device = drive.device_path().to_string();
        DiscSession {
            drive: Some(drive),
            staged: false,
            device,
            spec: KeySpec::default(),
            disc: None,
            reader: None,
            halt: None,
            progress: None,
        }
    }

    // Test-only: give a `from_parts_for_test` session the op token `open_with` would.
    #[cfg(test)]
    pub(crate) fn set_halt_for_test(&mut self, halt: &Halt) {
        self.halt = Some(halt.clone());
    }

    // `wait_ready` → `init` → `probe_disc`, advisory. Under an op token (`open_with`) a
    // Stop is the one failure that is not advisory. #75: a `wait_ready` that ends on a
    // transport fault skips the rest, since commanding a just-faulted USB drive can wedge it.
    pub(crate) fn bring_up(
        mut drive: Drive,
        spec: KeySpec,
        halt: Option<Halt>,
    ) -> Result<DiscSession> {
        // Advisory bring-up — non-fatal in every consumer today. Preserve that: log
        // and continue, never propagate (CLI discarded these, autorip warned) — the
        // advisory semantics are preserved identically; only the sink moved here.
        type Step = fn(&mut Drive) -> Result<()>;
        let steps: [(&str, Step); 3] = [
            ("wait_ready", Drive::wait_ready),
            ("init", Drive::init),
            ("probe_disc", Drive::probe_disc),
        ];
        for (step, run) in steps {
            match run(&mut drive) {
                // Stop is always honoured: dropping `drive` closes the handle.
                Err(Error::Halted) if halt.is_some() => return Err(Error::Halted),
                Err(e) if step == "wait_ready" && e.is_scsi_transport_failure() => {
                    tracing::warn!(
                        target: "freemkv::drive",
                        phase = "bring_up",
                        error = %e,
                        skipped = "init, probe_disc",
                        "wait_ready ended on a transport fault: sending the drive nothing more during bring-up"
                    );
                    break;
                }
                Err(e) => {
                    tracing::warn!(target: "freemkv::session", step, error = %e, "advisory bring-up step failed (continuing)")
                }
                Ok(()) => {}
            }
        }
        // The final check (§6 ST-L3): a Stop after the last CDB still ends the open.
        if let Some(h) = &halt {
            h.check()?;
        }

        let device = drive.device_path().to_string();
        Ok(DiscSession {
            drive: Some(drive),
            staged: false,
            device,
            spec,
            disc: None,
            reader: None,
            halt,
            progress: None,
        })
    }

    /// The op token from [`Self::open_with`]; `None` for [`Self::open`].
    pub fn token(&self) -> Option<&Halt> {
        self.halt.as_ref()
    }

    /// Report the op's forward progress to `p` (T29): every drive CDB (as
    /// [`Drive::attach_progress`]) and every key-source call in [`Self::acquire_keys`].
    pub fn attach_progress(&mut self, p: &Liveness) {
        if let Some(drive) = self.drive.as_mut() {
            drive.attach_progress(p);
        }
        self.progress = Some(p.clone());
    }

    /// Fast disc identification — name/format only, no playlist parse. Wraps
    /// [`Disc::identify`].
    pub fn identify(&mut self) -> Result<DiscId> {
        // As for `scan`: after `stage_drive_as_reader` or `take_reader` no drive is left to
        // identify with (`acquire_keys` still reads through a staged one). A library must not
        // panic from public API, so return typed `DeviceNotReady`.
        let staged = self.staged;
        let drive = self.drive.as_mut().filter(|_| !staged);
        let drive = drive.ok_or_else(|| Error::DeviceNotReady {
            path: self.device.clone(),
        })?;
        Disc::identify(drive)
    }

    /// Full structure scan. Forwards the session's [`KeySpec`] credentials /
    /// key-sources into `opts` (without clobbering anything the caller already
    /// set), runs [`Disc::scan`], stores the result, and returns a borrow. A failed
    /// scan leaves the session's key sources in place for a retry, and no [`Disc`]; one refused
    /// with [`Error::DeviceNotReady`] for want of a drive keeps the last one.
    pub fn scan(&mut self, opts: ScanOptions) -> Result<&Disc> {
        self.scan_checked(opts, None)
    }

    /// [`Self::scan`] under the session's op token (stop design §2.2, §6 ST-L3): the
    /// `ScanOptions.halt` alias rule applies (a token attached by [`Self::open_with`]
    /// wins), and a Stop after the scan's last CDB still ends it `Halted`, storing no
    /// [`Disc`].
    pub fn scan_with(&mut self, opts: ScanOptions) -> Result<&Disc> {
        // `Disc::scan` applies the alias rule and checks the drive's token last (LS6).
        let last = self.halt.clone();
        self.scan_checked(opts, last)
    }

    // `scan`, then a last check of `last`: a Stop after the final CDB stores no `Disc`.
    fn scan_checked(&mut self, opts: ScanOptions, last: Option<Halt>) -> Result<&Disc> {
        let took = opts.key_sources.is_empty() && !self.spec.key_sources.is_empty();
        let mut opts = forward_key_material(&mut self.spec, opts);
        let staged = self.staged;
        // `stage_drive_as_reader` and `take_reader` are public: no usable drive is an error.
        let scanned = match self.drive.as_mut().filter(|_| !staged) {
            Some(drive) => {
                // Whatever is in the drive now, it is not proven to be the disc scanned before.
                self.disc = None;
                Disc::scan(drive, &opts)
            }
            None => Err(Error::DeviceNotReady {
                path: self.device.clone(),
            }),
        };
        let scanned = scanned.and_then(|d| match &last {
            Some(h) => h.check().map(|()| d),
            None => Ok(d),
        });
        restore_key_sources(&mut self.spec, &mut opts, took);
        scanned.map(|d| &*self.disc.insert(d))
    }

    /// End the session on the handle it holds (stop design §2.5), never re-opening the
    /// drive: see [`Finish`]. The handle is closed on return. [`Finish::Eject`] runs even
    /// after a Stop: the tray's ALLOW (if this session locked it), then the eject.
    ///
    /// # Errors
    ///
    /// [`Error::DeviceNotReady`] for `Unlock`/`Eject` when the drive has left the session (a
    /// live mux takes it, and dropping the mux unlocks its tray); the eject's own error.
    /// An unlock the drive refuses is logged, not returned.
    pub fn finish(mut self, how: Finish) -> Result<()> {
        let Some(mut drive) = self.drive.take() else {
            return match how {
                Finish::Release => Ok(()),
                Finish::Unlock | Finish::Eject => Err(Error::DeviceNotReady {
                    path: self.device.clone(),
                }),
            };
        };
        match how {
            // `Drive::drop` sends the ALLOW for a tray this Drive locked.
            Finish::Release => Ok(()),
            Finish::Unlock => {
                drive.unlock_tray();
                Ok(())
            }
            Finish::Eject => drive.finish_eject(),
        }
    }

    /// Acquire the rip's key ring for `scope` up front (KU §3.1): one
    /// [`KeyRing::acquire_for_disc`](crate::keys::KeyRing::acquire_for_disc) through the
    /// session's staged reader, else its drive. The session keeps nothing: the ring is the
    /// caller's, and no source is retained. Requires [`Self::scan`] to have run.
    pub fn acquire_keys(
        &mut self,
        scope: crate::keys::KeyScope,
        sources: &KeySourceFactory,
        opts: crate::keys::AcquireOptions,
        ctx: &crate::ctx::Ctx,
    ) -> Result<crate::keys::KeyResolution> {
        // Under `open_with` the session's op token governs the acquire too (§2.12).
        let (op, progress) = (self.halt.clone(), self.progress.clone());
        let ctx = match op {
            Some(h) => {
                h.check()?;
                if !Arc::ptr_eq(ctx.halt.as_arc(), h.as_arc()) {
                    // As `Drive::alias` (§2.2): the session's op token wins over the caller's.
                    tracing::warn!(
                        target: "freemkv::session",
                        phase = "halt_alias",
                        "the run context's halt differs from the session's op token; the session token wins"
                    );
                }
                crate::ctx::Ctx {
                    halt: h,
                    ..ctx.clone()
                }
            }
            None => ctx.clone(),
        };
        let Some(disc) = self.disc.as_ref() else {
            return Err(Error::DeviceNotReady {
                path: self.device.clone(),
            });
        };
        let reader: &mut dyn SectorSource = match (self.reader.as_mut(), self.drive.as_mut()) {
            (Some(r), _) => r.as_mut(),
            (None, Some(d)) => d,
            (None, None) => {
                return Err(Error::DeviceNotReady {
                    path: self.device.clone(),
                });
            }
        };
        let mut opts = opts;
        opts.liveness = opts.liveness.or(progress.as_ref());
        crate::keys::KeyRing::acquire_for_disc(disc, reader, scope, sources, opts, &ctx)
    }

    /// The scanned disc, if [`Self::scan`] has run.
    pub fn disc(&self) -> Option<&Disc> {
        self.disc.as_ref()
    }

    /// Mutable access to the scanned disc, if [`Self::scan`] has run.
    pub fn disc_mut(&mut self) -> Option<&mut Disc> {
        self.disc.as_mut()
    }

    /// Take ownership of the scanned disc out of the session, leaving `None`.
    /// A consumer that needs the owned `Disc` and the drive takes the disc first, then borrows
    /// the source with [`Self::source_mut`], or moves the drive out with [`Self::into_drive`],
    /// which ends the session.
    pub fn take_disc(&mut self) -> Option<Disc> {
        self.disc.take()
    }

    /// The opened drive's device path. Cached at [`Self::open`], so it remains
    /// available after a live mux has taken the drive (the mux driver names the
    /// device here without it).
    pub fn device_path(&self) -> &str {
        &self.device
    }

    /// Lock the tray so the disc cannot eject mid-rip. Unlock is guaranteed by
    /// `Drive::drop`. A no-op if the drive is no longer held by the session.
    pub fn lock_tray(&mut self) {
        if let Some(drive) = self.drive.as_mut() {
            drive.lock_tray();
        }
    }

    /// Consume the session, returning the owned drive (e.g. to move into
    /// the Read stage for a live-drive mux).
    ///
    /// # Errors
    ///
    /// [`Error::DeviceNotReady`] when the drive is no longer held — reachable through ordinary
    /// use, not just caller error.
    pub fn into_drive(self) -> Result<Drive> {
        match self.drive {
            Some(drive) if !self.staged => Ok(drive),
            _ => Err(Error::DeviceNotReady { path: self.device }),
        }
    }

    /// Stage the owned drive as the session's sector source, so a live single-pass
    /// mux can take it through
    /// [`Source::from_session`](crate::mux::Source::from_session). The drive stays
    /// in the session, for [`Self::finish`], until [`Self::take_reader`]. A no-op
    /// if the drive has left the session.
    pub fn stage_drive_as_reader(&mut self) {
        if self.drive.is_some() {
            self.staged = true;
        }
    }

    /// Borrow the session's sector source (the staged reader, else the drive) for a
    /// read that must leave the handle in the session, so it can still [`Self::finish`].
    pub fn source_mut(&mut self) -> Option<&mut dyn SectorSource> {
        match (self.reader.as_mut(), self.drive.as_mut()) {
            (Some(r), _) => Some(r.as_mut()),
            (None, Some(d)) => Some(d),
            (None, None) => None,
        }
    }

    /// Consume the session, returning the sector source staged for a later mux.
    /// `None` until that path populates it.
    pub fn into_reader(mut self) -> Option<Box<dyn SectorSource>> {
        self.take_reader()
    }

    /// Take the staged sector source out of the session by mutable borrow,
    /// leaving `None` behind. Used by [`crate::mux::mux_with_keys`]'s
    /// [`Source::from_session`](crate::mux::Source::from_session) arm, which drives
    /// the mux from `&mut DiscSession` and so cannot consume the whole session.
    /// A second call (or a call before the reader is staged) returns `None`, and
    /// the driver maps that to a clean error rather than a panic.
    pub fn take_reader(&mut self) -> Option<Box<dyn SectorSource>> {
        if let Some(r) = self.reader.take() {
            return Some(r);
        }
        if !std::mem::take(&mut self.staged) {
            return None;
        }
        self.drive
            .take()
            .map(|d| Box::new(d) as Box<dyn SectorSource>)
    }

    // The staged sector source, still in place (checks that must not consume it).
    pub(crate) fn staged_reader(&self) -> Option<&dyn SectorSource> {
        match (&self.reader, &self.drive) {
            (Some(r), _) => Some(r.as_ref()),
            (None, Some(d)) if self.staged => Some(d),
            _ => None,
        }
    }

    // Test-only: build a session over an injected reader + already-scanned disc without opening
    // a live Drive, to exercise the mux test paths.
    #[cfg(test)]
    pub(crate) fn from_parts_for_test(
        disc: Option<Disc>,
        reader: Option<Box<dyn SectorSource>>,
    ) -> DiscSession {
        DiscSession {
            drive: None,
            staged: false,
            device: "test://session".to_string(),
            spec: KeySpec::default(),
            disc,
            reader,
            halt: None,
            progress: None,
        }
    }

    // Test-only: build a session that OWNS a (mock-backed) `Drive` so the
    // stage/into_reader/into_drive lifecycle can be exercised (unreachable via
    // `from_parts_for_test`, which holds no drive).
    #[cfg(test)]
    pub(crate) fn from_drive_for_test(drive: Drive) -> DiscSession {
        let device = drive.device_path().to_string();
        DiscSession {
            drive: Some(drive),
            staged: false,
            device,
            spec: KeySpec::default(),
            disc: None,
            reader: None,
            halt: None,
            progress: None,
        }
    }
}

/// Scan an ISO image's structure from a file path, returning the scanned [`Disc`] together with
/// a reusable [`SectorSource`] over the same file: the file-backed [`DiscSession::scan`].
///
/// No SCSI, no handshake, no key resolution beyond what `opts` already carries. The returned
/// reader is a fresh handle at the start of the image, for sampling ciphertext or feeding a mux.
/// An encrypted verdict with no AACS state behind it is judged again from the content, as in
/// [`scan_dir`].
pub fn scan_iso(path: &Path, opts: ScanOptions) -> Result<(Disc, Box<dyn SectorSource>)> {
    crate::mux::source::probe_image(path, false, &opts)
}

// 6144-byte aligned units sampled at the title's head, where unit alignment is certain. A clear
// head is not the verdict: the rest of the title and every other title are sampled too.
const AACS_PROBE_UNITS: usize = 8;

// What a sampled stretch of content proved.
#[derive(Clone, Copy, PartialEq)]
enum Sample {
    Encrypted,
    Clear,
    Nothing,
}

// Units read at each point of a run, and points sampled in one.
const CHUNK_UNITS: u32 = 15;
const PROBES: u32 = 4;
// The longest runs sampled in the main title, and the titles sampled after it: they bound the
// reads on a crafted disc.
const MAX_RUNS: usize = 32;
const MAX_OTHER_RUNS: usize = 1024;

/// Scan an extracted disc FOLDER, returning the scanned [`Disc`] together with a
/// [`SectorSource`] over a synthesized image of it: the `dir://` counterpart to [`scan_iso`].
///
/// An `AACS/` directory can be left over in a decrypted folder, so every title's content is
/// sampled. A stretch is encrypted when most of its units still need a key; one is enough to
/// keep the AACS verdict. Clear content clears it (logged); a main title that cannot be read
/// or judged proves nothing, and the verdict stays.
pub fn scan_dir(path: &Path, opts: ScanOptions) -> Result<(Disc, Box<dyn SectorSource>)> {
    crate::mux::source::probe_image(path, true, &opts)
}

// Re-judge an AACS verdict that rests on tree shape alone: a folder, or an image made from one,
// that was decrypted and kept `AACS/`.
pub(crate) fn apply_folder_encryption_verdict(
    reader: &mut dyn SectorSource,
    disc: &mut Disc,
    halt: Option<&Halt>,
) -> Result<()> {
    // `css.is_some()` is the DVD path, and that verdict came from actually
    // cracking scrambled sectors — real evidence about content, not tree shape.
    // Only the AACS-by-tree-shape verdict is re-judged here.
    if disc.encrypted && disc.css.is_none() && disc.css_error.is_none() {
        match probe_folder_encryption(reader, disc, halt)? {
            // Encrypted content: the folder keeps its AACS verdict and is keyed and
            // decrypted like an image of the same disc (every input passes the one
            // decryption stage).
            true => {}
            false => {
                tracing::warn!(
                    target: "freemkv::scan",
                    phase = "folder_verdict",
                    "an AACS directory is present but the sampled content is in the clear; \
                     treating it as decrypted"
                );
                disc.encrypted = false;
                disc.aacs = None;
                disc.aacs_error = None;
            }
        }
    }
    Ok(())
}

// Runs of sectors the title's extents cover, longest first. Extents that touch are one run: the
// folder image splits a file at a length that is not a multiple of a unit. But a clip that would
// start inside a unit of the run begins its own: each clip has its own unit grid.
fn runs_of(title: &crate::disc::DiscTitle) -> Vec<(u32, u32)> {
    use crate::aacs::content::ALIGNED_UNIT_SECTORS;
    use crate::keys::evidence::{by_clip, clip_starts};
    let mut runs: Vec<(u32, u32)> = Vec::new();
    for clip in by_clip(&title.extents, &clip_starts(&title.clips)) {
        for (i, e) in clip.iter().enumerate() {
            match runs.last_mut() {
                Some((start, n))
                    if start.checked_add(*n) == Some(e.start_lba)
                        && (i > 0 || n.is_multiple_of(ALIGNED_UNIT_SECTORS)) =>
                {
                    *n = n.saturating_add(e.sector_count);
                }
                _ => runs.push((e.start_lba, e.sector_count)),
            }
        }
    }
    runs.sort_by_key(|&(start, n)| (std::cmp::Reverse(n), start));
    runs.dedup();
    runs
}

// Judge whole units. A stretch is encrypted only when most of its units say so, so one read off
// the unit grid proves nothing; it is clear only when none does and some unit holds content.
fn judge(units: &[u8], format: crate::disc::ContentFormat) -> Sample {
    use crate::aacs::content::{
        ALIGNED_UNIT_LEN, aacs_unit_needs_decrypt, aacs_unit_on_grid, is_clean,
    };
    let units = units.as_chunks::<ALIGNED_UNIT_LEN>().0;
    let (mut encrypted, mut clear) = (0usize, false);
    for unit in units {
        if aacs_unit_needs_decrypt(unit, format) {
            encrypted += usize::from(aacs_unit_on_grid(unit, format));
        } else if unit.iter().any(|&b| b != 0) && is_clean(unit, format) {
            clear = true;
        }
    }
    if encrypted * 2 > units.len() {
        Sample::Encrypted
    } else if encrypted == 0 && clear {
        Sample::Clear
    } else {
        Sample::Nothing
    }
}

// The whole units of the `n` at `lba` that the read delivered; None when it failed without
// ending the scan.
fn read_units(
    reader: &mut dyn SectorSource,
    lba: u32,
    n: u32,
    halt: Option<&Halt>,
) -> Result<Option<Vec<u8>>> {
    use crate::aacs::content::{ALIGNED_UNIT_LEN, ALIGNED_UNIT_SECTORS};
    if let Some(h) = halt {
        h.check()?;
    }
    let mut buf = vec![0u8; n as usize * ALIGNED_UNIT_LEN];
    let count = (n * ALIGNED_UNIT_SECTORS) as u16;
    match reader.read_sectors(lba, count, &mut buf, false) {
        Ok(got) => {
            buf.truncate((got / ALIGNED_UNIT_LEN).min(n as usize) * ALIGNED_UNIT_LEN);
            Ok(Some(buf))
        }
        Err(e) if crate::keys::evidence::fatal_read_of(reader, &e) => Err(e),
        Err(e) => {
            tracing::warn!(target: "freemkv::scan", phase = "content_sample", lba,
                error = %e, "content cannot be read here; not sampled");
            Ok(None)
        }
    }
}

// Sample points across one run. `all` looks at every point for an encrypted stretch; without it
// the first clear point ends the run. An unreadable point is passed over.
fn sample_run(
    reader: &mut dyn SectorSource,
    (start, sectors): (u32, u32),
    format: crate::disc::ContentFormat,
    all: bool,
    halt: Option<&Halt>,
) -> Result<Sample> {
    use crate::aacs::content::ALIGNED_UNIT_SECTORS;
    let units = sectors / ALIGNED_UNIT_SECTORS;
    let mut next = 0u32;
    let mut seen = Sample::Nothing;
    for p in 1..=PROBES {
        let at = (u64::from(units) * u64::from(p) / u64::from(PROBES + 1)) as u32;
        let at = at.max(next);
        if at >= units {
            break;
        }
        let n = CHUNK_UNITS.min(units - at);
        next = at + n;
        let Some(lba) = start.checked_add(at * ALIGNED_UNIT_SECTORS) else {
            break;
        };
        let Some(buf) = read_units(reader, lba, n, halt)? else {
            continue;
        };
        match judge(&buf, format) {
            Sample::Encrypted => return Ok(Sample::Encrypted),
            Sample::Clear => {
                seen = Sample::Clear;
                if !all {
                    break;
                }
            }
            Sample::Nothing => {}
        }
    }
    Ok(seen)
}

// What the content of the run `(start sector, sectors)`, on its file's unit grid, shows:
// ciphertext, clear content, or nothing.
pub(crate) fn judge_run(
    reader: &mut dyn SectorSource,
    run: (u32, u32),
    format: crate::disc::ContentFormat,
    halt: Option<&Halt>,
) -> Result<Option<bool>> {
    Ok(match sample_run(reader, run, format, true, halt)? {
        Sample::Encrypted => Some(true),
        Sample::Clear => Some(false),
        Sample::Nothing => None,
    })
}

// `true` unless the content is shown to be clear: the head of the main title's first extent,
// then points across that title, then one run of every other title.
fn probe_folder_encryption(
    reader: &mut dyn SectorSource,
    disc: &Disc,
    halt: Option<&Halt>,
) -> Result<bool> {
    use crate::aacs::content::{ALIGNED_UNIT_SECTORS, aacs_unit_needs_decrypt, is_unit_aligned};

    // Anchor on the largest TITLE's FIRST extent (video preferred, skipping an
    // obfuscated decoy), never the largest extent anywhere: AACS units are 3 sectors,
    // aligned only at a clip's START — misalignment risks a false clean/encrypted verdict.
    let Some(main) = disc.main_title() else {
        return Ok(true);
    };
    let Some(extent) = main.extents.first() else {
        // No content to judge. A folder with an AACS directory and no titles
        // has nothing to rip either way; leave the structural verdict alone.
        return Ok(true);
    };
    let base = extent.start_lba;
    let format = disc.content_format;
    let mut sampled = 0u32;
    for i in 0..AACS_PROBE_UNITS as u32 {
        // Saturating: `start_lba` and `sector_count` come off the medium, and a
        // crafted or corrupt extent must not wrap this bound into a read past
        // the end of the content.
        let Some(lba) = base.checked_add(i.saturating_mul(ALIGNED_UNIT_SECTORS)) else {
            break;
        };
        let end = base.saturating_add(extent.sector_count);
        if lba.saturating_add(ALIGNED_UNIT_SECTORS) > end {
            break;
        }
        debug_assert!(is_unit_aligned(lba, base));
        // A failed or short read leaves nothing to judge.
        let Some(unit) = read_units(reader, lba, 1, halt)?.filter(|u| !u.is_empty()) else {
            continue;
        };
        sampled += 1;
        if aacs_unit_needs_decrypt(&unit, format) {
            return Ok(true);
        }
    }
    // Nothing was sampled (title shorter than one aligned unit) — no evidence either
    // way. "Not encrypted" is the dangerous default: it would clear an `AACS`-directory
    // verdict and rip ciphertext as video at exit 0. Keep the structural verdict instead.
    if sampled == 0 {
        return Ok(true);
    }

    // A clear head proves only the head: a clear leader clip can precede encrypted ones.
    let mut seen = std::collections::HashSet::new();
    let mut judged = false;
    let runs = runs_of(main);
    let unsampled = runs.len().saturating_sub(MAX_RUNS);
    let mut unjudged = 0usize;
    for run in runs.into_iter().take(MAX_RUNS) {
        seen.insert(run);
        match sample_run(reader, run, format, true, halt)? {
            Sample::Encrypted => return Ok(true),
            Sample::Clear => judged = true,
            // A run shorter than a unit holds nothing to judge.
            Sample::Nothing => unjudged += usize::from(run.1 >= ALIGNED_UNIT_SECTORS),
        }
    }
    if !judged {
        tracing::warn!(target: "freemkv::scan", phase = "folder_verdict",
            "no sampled content of the main title could be judged; the disc is taken as encrypted");
        return Ok(true);
    }
    if unjudged > 0 || unsampled > 0 {
        tracing::warn!(target: "freemkv::scan", phase = "folder_verdict", unjudged, unsampled,
            "part of the main title could not be judged");
    }

    let mut others = 0usize;
    for title in &disc.titles {
        let Some(&run) = runs_of(title).first() else {
            continue;
        };
        if !seen.insert(run) {
            continue;
        }
        if others >= MAX_OTHER_RUNS {
            tracing::warn!(target: "freemkv::scan", phase = "folder_verdict",
                sampled = others, "too many titles to sample; the verdict rests on those sampled");
            break;
        }
        others += 1;
        match sample_run(reader, run, format, false, halt)? {
            Sample::Encrypted => {
                tracing::info!(target: "freemkv::scan", phase = "folder_verdict",
                    playlist = ?title.playlist, "this title is still encrypted");
                return Ok(true);
            }
            Sample::Clear => {}
            Sample::Nothing => {
                tracing::warn!(target: "freemkv::scan", phase = "folder_verdict",
                    playlist = ?title.playlist,
                    "this title could not be judged; the verdict rests on the others");
            }
        }
    }
    Ok(false)
}

#[cfg(test)]
mod stop_tests;

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;
