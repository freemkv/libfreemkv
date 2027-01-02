//! The tree sink (pipeline design §2.2, slice 7): where a whole-disc copy to `dir://` goes.
//! A block sink takes sectors; a tree sink takes the disc's files, one at a time, and lays
//! them out as the decrypted folder: host-safe names, no two disc paths on one host file,
//! each file written `<name>.partial` and published by rename once whole. The disc's
//! original directories and metadata are preserved. [`open_tree_sink`] opens one from a URL.

use crate::error::{Error, Result};
use crate::halt::Halt;
use std::collections::{HashMap, HashSet};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::io::artifact_lock::{ArtifactLock, file_identity};

/// Attempts to delete the case-probe marker before giving up.
const PROBE_REMOVE_ATTEMPTS: u32 = 3;

// A copy's hold on its folder until it has written something: `.fmkv_claim.lock` in it. The OS
// lock ends with its process, so a file left by a killed copy keeps nobody out.
const CLAIM_NAME: &str = ".fmkv_claim";

struct FolderClaim(Mutex<Option<ArtifactLock>>);

impl FolderClaim {
    // A folder that cannot be locked is not claimed: the first write reports what is wrong.
    fn take(dest: &Path) -> Result<Self> {
        match ArtifactLock::try_acquire(&dest.join(CLAIM_NAME)) {
            Ok(Some(lock)) => Ok(Self(Mutex::new(Some(lock)))),
            Ok(None) => Err(Error::DirNotEmpty),
            Err(e) => {
                tracing::warn!(target: "freemkv::io", error = %e, "the output folder could not be claimed");
                Ok(Self(Mutex::new(None)))
            }
        }
    }

    fn take_lock(&self) -> Option<ArtifactLock> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).take()
    }

    // The folder holds files of this copy now: they keep a second one out.
    fn release(&self) {
        if let Some(lock) = self.take_lock() {
            remove_claim(lock);
        }
    }
}

impl Drop for FolderClaim {
    // After a Stop the folder may not answer: wait only briefly.
    fn drop(&mut self) {
        if let Some(lock) = self.take_lock() {
            crate::io::bounded::close_aside(move || remove_claim(lock));
        }
    }
}

fn remove_claim(lock: ArtifactLock) {
    if let Err(e) = lock.delete() {
        tracing::warn!(target: "freemkv::io", error = %e, "the folder's claim file was not removed");
    }
}

/// A decrypted file-tree output (`dir://`).
pub struct TreeSink {
    dest: PathBuf,
    // Whether the target volume folds case (APFS/NTFS): two names differing only by case
    // are one host file there.
    case_insensitive: bool,
    // Host paths handed out so far (case-folded where the volume folds) → their disc path,
    // which the log names when two collide.
    seen: HashMap<String, String>,
    // Identities of the files this run published: a rename onto one of them is a collision.
    published: Arc<Mutex<HashSet<(u64, u64)>>>,
    halt: Option<Halt>,
    // The folder of the last published file, its new names not flushed yet.
    unsynced: Arc<Mutex<Option<PathBuf>>>,
    // The directory flush (a seam so tests can count it).
    sync_dir: fn(&Path),
    // Free space of the folder (a seam for tests).
    free_space: fn(&Path) -> Option<u64>,
    // A file's identity (a seam for tests).
    identity: fn(&Path) -> io::Result<(u64, u64)>,
    // Keeps a second copy out until this one has written something.
    claim: FolderClaim,
}

impl TreeSink {
    /// Create (or reuse) the folder at `dest`. A non-empty folder is refused
    /// ([`Error::DirNotEmpty`]) unless `force`: two discs' trees must not mix.
    pub fn create(dest: &Path, force: bool) -> Result<TreeSink> {
        std::fs::create_dir_all(dest).map_err(write_failed)?;
        let claim = if force {
            // Never refused; held only so that a claim file left behind is removed.
            let lock = ArtifactLock::try_acquire(&dest.join(CLAIM_NAME))
                .ok()
                .flatten();
            FolderClaim(Mutex::new(lock))
        } else {
            // An unlistable folder is not known to be empty: refuse rather than mix trees.
            if dir_is_non_empty(dest).map_err(write_failed)? {
                return Err(Error::DirNotEmpty);
            }
            let claim = FolderClaim::take(dest)?;
            // Again under the claim: another copy may have begun since the first look.
            if dir_is_non_empty(dest).map_err(write_failed)? {
                return Err(Error::DirNotEmpty);
            }
            claim
        };
        Ok(TreeSink {
            dest: dest.to_path_buf(),
            case_insensitive: false,
            seen: HashMap::new(),
            published: Arc::default(),
            halt: None,
            unsynced: Arc::default(),
            sync_dir: crate::io::fsync::dir,
            free_space: available_space,
            identity: file_identity,
            claim,
        })
    }

    /// The folder the tree is written into.
    pub fn dest(&self) -> &Path {
        &self.dest
    }

    /// The token that ends a wait on the folder's storage.
    pub(crate) fn set_halt(&mut self, halt: &Halt) {
        self.halt = Some(halt.clone());
    }

    // Probe the target volume's case rule; called once the structure is about to be planned.
    pub(crate) fn probe_case(&mut self) {
        self.case_insensitive = dir_is_case_insensitive(&self.dest);
    }

    #[cfg(test)]
    pub(crate) fn with_case_insensitive(mut self, yes: bool) -> Self {
        self.case_insensitive = yes;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_dir_sync(mut self, f: fn(&Path)) -> Self {
        self.sync_dir = f;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_free_space(mut self, f: fn(&Path) -> Option<u64>) -> Self {
        self.free_space = f;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_identity(mut self, f: fn(&Path) -> io::Result<(u64, u64)>) -> Self {
        self.identity = f;
        self
    }

    /// Claim the host path for disc entry `disc_path` (named `name`) under `parent`: the
    /// sanitized component, refused ([`Error::DirNameCollision`]) when another disc path
    /// already maps to it. A file also claims its `.partial` name.
    pub(crate) fn claim(
        &mut self,
        parent: &Path,
        name: &str,
        disc_path: &str,
        is_dir: bool,
    ) -> Result<PathBuf> {
        // Ask the volume before cutting: some take more than 255 bytes. A file is probed
        // as its `.partial`, under `dest`, since the subfolders may not exist yet.
        let name = fit_component(sanitize_component(name), host_len, |n| {
            let probe = match is_dir {
                true => n.to_string(),
                false => format!("{n}.partial"),
            };
            std::fs::symlink_metadata(self.dest.join(probe))
                .is_err_and(|e| e.kind() == io::ErrorKind::InvalidFilename)
        });
        // The root holds this copy's own claim file while the tree is made.
        let own = crate::io::artifact_lock::lock_path(Path::new(CLAIM_NAME));
        let taken =
            parent.as_os_str().is_empty() && own.as_os_str().eq_ignore_ascii_case(name.as_str());
        let name = if taken { format!("_{name}") } else { name };
        let rel = parent.join(name);
        self.register(&rel, disc_path)?;
        if !is_dir {
            self.register(&with_partial_suffix(&rel), disc_path)?;
        }
        Ok(rel)
    }

    // `rel` as `seen` holds it: folded where the volume folds case.
    fn seen_key(&self, rel: &Path) -> String {
        let name = rel.to_string_lossy();
        match self.case_insensitive {
            true => name.to_lowercase(),
            false => name.into_owned(),
        }
    }

    // Collision: two distinct disc paths → one host FILE. Case-insensitive folds
    // `Movie`/`movie`; case-sensitive collides only on EXACT match (else names coexist).
    // `.partial` shares the final-name namespace, so `X`/`X.partial` collide.
    fn register(&mut self, key: &Path, disc_path: &str) -> Result<()> {
        let folded = self.seen_key(key);
        if let Some(first) = self.seen.insert(folded, disc_path.to_string()) {
            tracing::warn!(target: "freemkv::io", %first, second = %disc_path, "two disc paths map to one host name");
            return Err(Error::DirNameCollision {
                host: key.to_string_lossy().into_owned(),
            });
        }
        Ok(())
    }

    /// Refuse up front when `files` (host path, bytes), written in this order, will not fit
    /// (best-effort: only where the platform reports free space). What a forced run gives back
    /// counts: a leftover `.partial` before its file is written, an old file once replaced.
    pub(crate) fn reserve(&self, files: &[(&Path, u64)]) -> Result<()> {
        let required = files.iter().fold(0u64, |sum, f| sum.saturating_add(f.1));
        let Some(available) = (self.free_space)(&self.dest) else {
            return Ok(());
        };
        if required <= available {
            return Ok(());
        }
        let mut free = available;
        for &(rel, size) in files {
            let path = self.dest.join(rel);
            free = free.saturating_add(held_bytes(&with_partial_suffix(&path)));
            if free < size {
                return Err(Error::DirInsufficientSpace {
                    required,
                    available,
                });
            }
            free = (free - size).saturating_add(held_bytes(&path));
        }
        Ok(())
    }

    /// Create the host directories `dirs` (relative), parents first.
    pub(crate) fn make_dirs(&self, dirs: &[PathBuf]) -> Result<()> {
        for d in dirs {
            std::fs::create_dir_all(self.dest.join(d)).map_err(write_failed)?;
        }
        if !dirs.is_empty() {
            self.claim.release();
        }
        Ok(())
    }

    /// Start the file at host path `rel` (declared `size` bytes): written as `.partial`.
    pub(crate) fn begin(&self, rel: &Path, size: u64) -> Result<TreeFile> {
        let final_path = self.dest.join(rel);
        let partial = self.partial_for(&final_path)?;
        // A new file, not the old one emptied: an earlier run may still be trimming that one
        // (`release_late`). One that cannot be removed is emptied instead.
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if may_hold_a_reservation(&partial) {
            let _ = std::fs::remove_file(&partial);
        }
        let mut writer = crate::io::WritebackFile::create_with_size_hint(&partial, size)
            .map_err(write_failed)?;
        writer.release_late();
        self.claim.release();
        if let Some(h) = &self.halt {
            writer.set_halt(h.clone());
        }
        Ok(TreeFile {
            writer,
            partial,
            final_path,
            size,
            published: self.published.clone(),
            unsynced: self.unsynced.clone(),
            sync_dir: self.sync_dir,
            halt: self.halt.clone(),
            identity: self.identity,
        })
    }

    // Where the file for `final_path` is written. The volume may read `<name>.partial` as a file
    // already published (Unicode spelling): never empty that one, use a name no disc file has.
    fn partial_for(&self, final_path: &Path) -> Result<PathBuf> {
        let partial = with_partial_suffix(final_path);
        let published = (self.identity)(&partial).ok().filter(|id| {
            let done = self.published.lock().unwrap_or_else(|e| e.into_inner());
            done.contains(id)
        });
        let Some(id) = published else {
            return Ok(partial);
        };
        let spare = spare_partial(final_path);
        // A disc may hold a file of that very name: never empty it.
        let rel = spare.strip_prefix(&self.dest).unwrap_or(&spare);
        if self.seen.contains_key(&self.seen_key(rel)) {
            return Err(Error::DirNameCollision {
                host: rel.to_string_lossy().into_owned(),
            });
        }
        std::fs::File::create(&spare).map_err(write_failed)?;
        // Some volumes give every file one id: one the new file shares says nothing.
        if (self.identity)(&spare).ok() == Some(id) {
            let _ = std::fs::remove_file(&spare);
            return Ok(partial);
        }
        Ok(spare)
    }

    /// Flush the folder of the last published file. Call once every file is published. `false`
    /// when a Stop ended the wait.
    pub(crate) fn sync_last_dir(&self) -> bool {
        self.take_unsynced()
            .is_none_or(|dir| flush_dir(self.sync_dir, dir, self.halt.as_ref()))
    }

    /// The same when a Stop or an error ended the run: its storage may not answer, so the
    /// flush is waited for only briefly.
    pub(crate) fn sync_last_dir_aside(&self) {
        if let Some(dir) = self.take_unsynced() {
            let sync_dir = self.sync_dir;
            crate::io::bounded::close_aside(move || sync_dir(&dir));
        }
    }

    fn take_unsynced(&self) -> Option<PathBuf> {
        self.unsynced
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }
}

/// One file of a [`TreeSink`], being written.
pub(crate) struct TreeFile {
    writer: crate::io::WritebackFile,
    partial: PathBuf,
    final_path: PathBuf,
    size: u64,
    published: Arc<Mutex<HashSet<(u64, u64)>>>,
    unsynced: Arc<Mutex<Option<PathBuf>>>,
    sync_dir: fn(&Path),
    halt: Option<Halt>,
    // The sink's `identity`.
    identity: fn(&Path) -> io::Result<(u64, u64)>,
}

impl TreeFile {
    /// Append `data`. A failed write removes the `.partial`, unless a Stop or storage that
    /// stopped answering ended it.
    pub(crate) fn write(&mut self, data: &[u8]) -> Result<()> {
        self.writer.write_all(data).map_err(|e| {
            let e = write_failed(e);
            discard_partial(&self.partial, &e);
            e
        })
    }

    /// Publish the file: flush, set its exact declared length, sync, rename `.partial` →
    /// final; the folder itself is flushed after its last file. A failure removes the
    /// `.partial`, as in [`write`](Self::write); a Stop keeps it.
    pub(crate) fn finish(self) -> Result<()> {
        let partial = self.partial.clone();
        self.publish().inspect_err(|e| discard_partial(&partial, e))
    }

    /// Give the file up after `e` ended its data: the `.partial` goes as for a failed write.
    pub(crate) fn abandon(self, e: Error) -> Error {
        let TreeFile {
            writer, partial, ..
        } = self;
        drop(writer);
        discard_partial(&partial, &e);
        e
    }

    // The steps of `finish`.
    fn publish(self) -> Result<()> {
        let TreeFile {
            mut writer,
            partial,
            final_path,
            size,
            published,
            unsynced,
            sync_dir,
            halt,
            identity,
        } = self;
        // Exact declared length (an over-read last sector, an under-covered tail). Flush
        // first: on NFS a size change writes back dirty data with no stall bound.
        writer.flush_stoppable().map_err(write_failed)?;
        writer.set_len(size).map_err(write_failed)?;
        writer.sync_all().map_err(write_failed)?;
        drop(writer);
        // Some volumes give every file one id: an id the `.partial` shares says nothing.
        let own = identity(&partial).ok();
        // The volume compares names its own way: ask it, by identity, before replacing.
        let mut done = published.lock().unwrap_or_else(|e| e.into_inner());
        let target = identity(&final_path).ok();
        if let Some(id) = target.filter(|id| Some(*id) != own && done.contains(id)) {
            if !empties_share_id(&final_path, id, identity) {
                return Err(Error::DirNameCollision {
                    host: final_path.to_string_lossy().into_owned(),
                });
            }
            tracing::warn!(target: "freemkv::io", path = %final_path.display(), "an empty file at the final name is replaced: this volume gives all empty files one id");
        }
        std::fs::rename(&partial, &final_path).map_err(write_failed)?;
        if let Ok(id) = identity(&final_path) {
            done.insert(id);
        }
        drop(done);
        // A crash after a rename can lose the new name, so its folder is flushed (best effort,
        // no-op on Windows): once per folder, when the next file is in another one.
        let dir = final_path.parent().map(Path::to_path_buf);
        let left = {
            let mut last = unsynced.lock().unwrap_or_else(|e| e.into_inner());
            match *last == dir {
                true => None,
                false => std::mem::replace(&mut *last, dir),
            }
        };
        if let Some(left) = left {
            let _ = flush_dir(sync_dir, left, halt.as_ref());
        }
        Ok(())
    }
}

// The `.partial` of a failed file is of no use and holds its blocks: remove it, unless a Stop
// or storage that stopped answering ended the write (removing could hang too).
fn discard_partial(partial: &Path, e: &Error) {
    match e {
        Error::Halted => {}
        Error::SyncTimeout | Error::SyncWorkerLost => {
            tracing::warn!(target: "freemkv::io", error = %e, "the folder stopped answering; the unfinished file is kept");
        }
        _ => {
            if let Err(kept) = std::fs::remove_file(partial)
                && kept.kind() != io::ErrorKind::NotFound
            {
                tracing::warn!(target: "freemkv::io", path = %partial.display(), error = %kept, "the unfinished file was not removed");
            }
        }
    }
}

// Whether `id`, of the file at `path`, says nothing: that file is empty and the volume gives a
// new empty file the same id (FAT on macOS). The probe has a name of its own, never a `.partial`.
fn empties_share_id(
    path: &Path,
    id: (u64, u64),
    identity: fn(&Path) -> io::Result<(u64, u64)>,
) -> bool {
    if !std::fs::symlink_metadata(path).is_ok_and(|m| m.is_file() && m.len() == 0) {
        return false;
    }
    let probe = path.with_file_name(format!(".fmkv_id_probe_{}", unique_probe_token()));
    let mut new = std::fs::OpenOptions::new();
    if new.write(true).create_new(true).open(&probe).is_err() {
        return false;
    }
    let shared = identity(&probe).is_ok_and(|p| p == id);
    let _ = std::fs::remove_file(&probe);
    shared
}

// The spare for a file whose `.partial` name is taken: the same in every run of one build, so a
// later run replaces what a stopped one left (a build by another toolchain may pick another name).
// Hashed: the name itself may already be as long as allowed.
fn spare_partial(final_path: &Path) -> PathBuf {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut hash = DefaultHasher::new();
    final_path.file_name().hash(&mut hash);
    final_path.with_file_name(format!(".fmkv_{:016x}.partial", hash.finish()))
}

// What removing the regular file at `path` gives back. A `.partial` can hold more blocks than
// its length says (a reservation), a network folder may not count blocks at all.
fn held_bytes(path: &Path) -> u64 {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return 0;
    };
    if !meta.is_file() {
        return 0;
    }
    #[cfg(unix)]
    let on_disk: u64 = std::os::unix::fs::MetadataExt::blocks(&meta).saturating_mul(512);
    #[cfg(not(unix))]
    let on_disk: u64 = 0;
    meta.len().max(on_disk)
}

// Whether the leftover at `path` is on a drive. A network folder gets no reservation to trim, and
// there a removed file that is still open can block its name.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn may_hold_a_reservation(path: &Path) -> bool {
    if !std::fs::symlink_metadata(path).is_ok_and(|m| m.is_file()) {
        return false;
    }
    let Ok(file) = std::fs::File::open(path) else {
        return false;
    };
    #[cfg(target_os = "linux")]
    return !crate::platform::fs_type::is_network_fd(std::os::fd::AsRawFd::as_raw_fd(&file));
    #[cfg(target_os = "macos")]
    return crate::io::flush::is_local(&file);
}

// Flushes folder `dir` off this thread, so that a Stop ends the wait for storage that hangs.
// `false` when a Stop ended it: the folder may not answer. Best effort.
fn flush_dir(sync_dir: fn(&Path), dir: PathBuf, halt: Option<&Halt>) -> bool {
    use crate::io::bounded::{BoundedError, bounded_syscall, close_aside};
    if halt.is_some_and(Halt::is_cancelled) {
        close_aside(move || sync_dir(&dir));
        return false;
    }
    let again = dir.clone();
    match bounded_syscall(halt, std::time::Duration::MAX, move || sync_dir(&dir)) {
        Ok(()) => true,
        Err(BoundedError::WorkerLost) => {
            sync_dir(&again);
            true
        }
        Err(BoundedError::Halted | BoundedError::Timeout) => false,
    }
}

// A failed write to the tree: a typed error (a stalled flush) stays itself.
fn write_failed(e: io::Error) -> Error {
    match Error::from(e) {
        Error::IoError { source } => Error::DirWriteFailed {
            errno: source.raw_os_error(),
        },
        typed => typed,
    }
}

/// Open the tree output `url` (`dir://<path>`); `force` writes into a non-empty folder.
/// Any other scheme is [`Error::StreamUrlInvalid`].
pub(crate) fn open_tree_sink(url: &str, force: bool) -> Result<TreeSink> {
    match crate::mux::parse_url(url) {
        crate::mux::StreamUrl::Dir { path } => TreeSink::create(&path, force),
        _ => Err(Error::StreamUrlInvalid {
            url: url.to_string(),
        }),
    }
}

/// Whether the filesystem holding `dir` folds case: create a lowercase marker, test for its
/// uppercase spelling. Two disc names differing only in case are distinct on a
/// case-sensitive volume, so folding them together would wrongly abort a legitimate
/// extract. If the probe can't run (e.g. a read-only dir), assume case-insensitive — the
/// conservative choice that never MISSES a real overwrite collision.
pub(crate) fn dir_is_case_insensitive(dir: &Path) -> bool {
    probe_case_insensitive(dir, |p| std::fs::remove_file(p))
}

// `dir_is_case_insensitive` with the marker removal injectable (tests fail it).
pub(crate) fn probe_case_insensitive(
    dir: &Path,
    mut remove: impl FnMut(&Path) -> std::io::Result<()>,
) -> bool {
    // Unique per attempt: a FIXED name let concurrent extracts race — one's
    // `remove_file` could delete another's marker between create and `exists()`
    // (a TOCTOU flip). A per-call token keeps each probe's pair on private paths.
    let token = unique_probe_token();
    let lower_name = format!(".fmkv_case_probe_{token}");
    let lower = dir.join(&lower_name);
    if std::fs::File::create(&lower).is_err() {
        return true;
    }
    // The upper spelling is the SAME name uppercased end-to-end (hex token
    // letters `a-f` fold to `A-F`), so on a case-insensitive volume it resolves
    // to the file just created and on a case-sensitive one it does not exist.
    let upper = dir.join(lower_name.to_ascii_uppercase());
    let insensitive = upper.exists();
    // Retry: a transient delete failure (Windows AV/indexer handle) would leave the
    // marker in the user's target, failing a re-run's non-empty check.
    for attempt in 0..PROBE_REMOVE_ATTEMPTS {
        match remove(&lower) {
            Ok(()) => break,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
            Err(_) if attempt + 1 < PROBE_REMOVE_ATTEMPTS => {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            // Still failing: best-effort by design; the probe's answer stands.
            Err(_) => {}
        }
    }
    insensitive
}

/// A process-unique, lowercase-hex token for the names of the probe files (case probe, same-folder
/// probe). No `rand` dependency: a monotonic counter (distinguishes concurrent same-process
/// probes) mixed with the pid and a nanosecond clock (distinguishes processes / runs). Hex digits
/// are case-foldable, which the case probe relies on.
pub(crate) fn unique_probe_token() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("{pid:x}_{nanos:x}_{n:x}")
}

/// Append `.partial` to a path's filename.
pub(crate) fn with_partial_suffix(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".partial");
    path.with_file_name(name)
}

// Longest host name component (Linux NAME_MAX: 255 bytes; APFS and NTFS: 255 UTF-16
// units), less the `.partial` suffix.
const MAX_COMPONENT: usize = 255 - ".partial".len();

fn host_len(c: char) -> usize {
    if cfg!(any(windows, target_os = "macos")) {
        c.len_utf16()
    } else {
        c.len_utf8()
    }
}

// Cut `name` to the limit, counted in `unit`, keeping a short extension.
fn bound_component(name: &str, unit: fn(char) -> usize) -> String {
    let len = |s: &str| s.chars().map(unit).sum::<usize>();
    if len(name) <= MAX_COMPONENT {
        return name.to_string();
    }
    let ext = name.rfind('.').map_or("", |i| &name[i..]);
    let ext = if len(ext) <= 16 { ext } else { "" };
    let mut room = MAX_COMPONENT - len(ext);
    let mut stem = String::new();
    for c in name[..name.len() - ext.len()].chars() {
        if unit(c) > room {
            break;
        }
        room -= unit(c);
        stem.push(c);
    }
    // The cut can leave no name, or a reserved one: the rules every name follows, again.
    sanitize_component(&format!("{}{ext}", stem.trim_end_matches([' ', '.'])))
}

// Cut `name` if the volume refuses it: by the host's own unit, then by bytes for a volume
// that counts those (an NFS or SMB folder). Two names cut to one spelling are caught by the
// collision check.
fn fit_component(name: String, unit: fn(char) -> usize, refused: impl Fn(&str) -> bool) -> String {
    if name.len() <= MAX_COMPONENT || !refused(&name) {
        return name;
    }
    let mut cut = bound_component(&name, unit);
    if refused(&cut) {
        cut = bound_component(&name, char::len_utf8);
    }
    if cut != name {
        tracing::warn!(target: "freemkv::io", from = %name, to = %cut, "disc file name too long for the folder; shortened");
    }
    cut
}

// Sanitizes ONE disc-path component: host-illegal chars and control bytes become `_`, trailing
// dot/space are stripped, a Windows reserved device name gets a `_` prefix. Names that
// collapse together are caught by the collision check.
pub(crate) fn sanitize_component(name: &str) -> String {
    let mapped: String = name
        .chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '<' | '>' | '"' | '|' | '?' | '*' => '_',
            c if (c as u32) < 0x20 => '_',
            c => c,
        })
        .collect();
    let trimmed = mapped.trim_end_matches([' ', '.']);
    if trimmed.is_empty() {
        return "_".to_string();
    }
    // The device name is the stem before any extension, ignoring trailing spaces.
    let base = trimmed.split('.').next().unwrap_or(trimmed);
    if is_windows_reserved(base.trim_end_matches(' ')) {
        return format!("_{trimmed}");
    }
    trimmed.to_string()
}

/// Whether `base` (the name component before any extension) matches a Windows
/// reserved device name. These are reserved by the OS regardless of extension
/// and silently alias a device (e.g. `NUL` discards writes). Case-insensitive.
pub(crate) fn is_windows_reserved(base: &str) -> bool {
    let up = base.trim_end_matches(' ').to_ascii_uppercase();
    if matches!(
        up.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$" | "CLOCK$"
    ) {
        return true;
    }
    ["COM", "LPT"].iter().any(|p| {
        up.strip_prefix(p).is_some_and(|d| {
            let mut c = d.chars();
            matches!(
                (c.next(), c.next()),
                (Some('0'..='9' | '\u{B9}' | '\u{B2}' | '\u{B3}'), None)
            )
        })
    })
}

// Free bytes from a volume's block counts. A volume of no blocks does not state its size (some
// FUSE mounts): unknown, not full.
#[cfg(unix)]
fn free_bytes(blocks: u64, available: u64, block_size: u64) -> Option<u64> {
    (blocks != 0).then(|| available.saturating_mul(block_size))
}

/// Available free bytes on the filesystem holding `dir`, or `None` when the
/// platform doesn't expose it (the free-space gate is then skipped).
#[cfg(all(unix, not(target_os = "macos")))]
pub(crate) fn available_space(dir: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let cpath = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
    // No safe std API for free space. SAFETY: `statvfs` is plain-old-data (all-zero is
    // valid); `cpath` is NUL-terminated and outlives the call; `st` is a valid out-pointer.
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(cpath.as_ptr(), &mut st) };
    if rc != 0 {
        return None;
    }
    // `statvfs` field widths differ by platform.
    #[allow(clippy::unnecessary_cast)]
    let (blocks, available, size) = (st.f_blocks as u64, st.f_bavail as u64, st.f_frsize as u64);
    free_bytes(blocks, available, size)
}

// macOS `statvfs` counts blocks in 32 bits, which wraps on a large volume; `statfs` uses 64.
#[cfg(target_os = "macos")]
pub(crate) fn available_space(dir: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let cpath = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
    // SAFETY: an all-zero `statfs` is a valid value for the call to fill in.
    let mut st: libc::statfs = unsafe { std::mem::zeroed() };
    // SAFETY: `cpath` is NUL-terminated and outlives the call; `st` is a live out-buffer.
    let rc = unsafe { libc::statfs(cpath.as_ptr(), &mut st) };
    if rc != 0 {
        return None;
    }
    free_bytes(st.f_blocks, st.f_bavail, u64::from(st.f_bsize))
}

// Windows has no `statvfs`; queries free space via `GetDiskFreeSpaceExW` (declared directly
// against kernel32, matching `scsi::windows`) so the free-space gate still runs.
#[cfg(windows)]
pub(crate) fn available_space(dir: &Path) -> Option<u64> {
    use std::os::windows::ffi::OsStrExt;

    unsafe extern "system" {
        fn GetDiskFreeSpaceExW(
            lpDirectoryName: *const u16,
            lpFreeBytesAvailableToCaller: *mut u64,
            lpTotalNumberOfBytes: *mut u64,
            lpTotalNumberOfFreeBytes: *mut u64,
        ) -> i32;
    }

    // Wide, NUL-terminated. An interior NUL cannot reach the API, so reject it
    // rather than silently truncating the path and measuring the wrong volume.
    let mut wide: Vec<u16> = dir.as_os_str().encode_wide().collect();
    if wide.contains(&0) {
        return None;
    }
    wide.push(0);

    let mut avail: u64 = 0;
    // FreeBytesAvailableToCaller honours per-user quotas (unix `f_bavail`).
    // SAFETY: `wide` is NUL-terminated and outlives the call; `avail` is a valid
    // out-pointer; the two NULL out-params are documented optional.
    let ok = unsafe {
        GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &mut avail,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    if ok == 0 { None } else { Some(avail) }
}

/// Neither unix nor Windows: no way to ask, so the gate is skipped.
#[cfg(not(any(unix, windows)))]
pub(crate) fn available_space(_dir: &Path) -> Option<u64> {
    None
}

/// Whether a directory contains any entry but a copy's claim file; an unlistable one is an error.
pub(crate) fn dir_is_non_empty(dir: &Path) -> io::Result<bool> {
    let claim = crate::io::artifact_lock::lock_path(Path::new(CLAIM_NAME));
    for entry in std::fs::read_dir(dir)? {
        if entry?.file_name() != claim.as_os_str() {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
#[path = "tree_sink_tests.rs"]
mod tests;
