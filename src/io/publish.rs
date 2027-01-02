//! Native/hard-link no-replace publication with a cooperative Unix claim fallback.
//!
//! Ladder: native no-replace rename; on a capability error, Unix tries
//! link()+unlink (atomic on Linux NFS/CIFS), then an O_EXCL claim that is
//! closed, re-checked through a fresh non-blocking O_NOFOLLOW open as our
//! zero-length file (its dev/ino), removed, and replaced by `rename` (smbfs,
//! FAT, FUSE). Windows stops at native.
//!
//! Residual window of the claim step: a file a foreign actor creates between
//! the re-check and the rename is deleted (macOS smbfs deletes the target by
//! name, then renames without replace) or overwritten (atomic replacing rename
//! elsewhere). On name-derived inode filesystems the re-check proves only "a
//! zero-length file at this name". A failed re-check removes the claim only if
//! lstat matches our id; a file swapped in between that lstat and the unlink is
//! deleted. Cooperating writers hold `<final>.lock` first. A crash mid-claim
//! leaves a zero-length final name; later publishes report AlreadyExists.
//! Callers journaling identities across this step must pin mtime before close
//! and rebind within the publishing call.
use std::{fmt, io, path::Path};

/// Native rename or hard link atomically publishes only if `target` is absent, symlinks included.
/// The Unix claim fallback requires cooperating writers to hold `<target>.lock`;
/// its documented residual windows can remove or overwrite a foreign replacement.
/// Network errors can be ambiguous: reconcile identities before retrying.
/// Directory durability is the caller's job. Hard-link success may retain the source
/// if unlink fails; tolerate that recoverable duplicate. Unix claim contention is
/// `ResourceBusy` carrying a [`Fault`]; [`Fault::ClaimLeft`] is `Other`, as retries
/// cannot succeed while its placeholder stays.
pub fn no_replace(source: &Path, target: &Path) -> io::Result<()> {
    publish_with(source, target, &System)
}

/// Why the Unix claim fallback refused to finish a publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum Fault {
    /// Our zero-length claim vanished or changed before it could be released.
    ClaimChanged,
    /// Another file took the target between releasing the claim and renaming.
    TargetRaced,
    /// The renamed target is not a regular file of the source's size, or could not be
    /// re-opened to check (the error's source is then the OS error).
    SizeMismatch,
    /// Our zero-length claim was not proven removed: the target name may hold an empty
    /// placeholder, not a published artifact. The error's kind is `Other` (not
    /// retryable until the placeholder is cleared); its source is the OS error that stopped
    /// the publish, or `EEXIST` when a successful re-check finds a different empty file
    /// at the name.
    ClaimLeft,
}

impl Fault {
    /// The fault carried by an error returned from [`no_replace`], if any.
    pub fn of(error: &io::Error) -> Option<Self> {
        let payload = error.get_ref()?;
        #[cfg(unix)]
        if let Some(faulted) = payload.downcast_ref::<Faulted>() {
            return Some(faulted.fault);
        }
        payload.downcast_ref::<Self>().copied()
    }
}

// A fault with the OS error behind it, kept as the error's source (errno included).
#[cfg(unix)]
#[derive(Debug)]
struct Faulted {
    fault: Fault,
    source: io::Error,
}

#[cfg(unix)]
impl fmt::Display for Faulted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fault.fmt(f)
    }
}

#[cfg(unix)]
impl std::error::Error for Faulted {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

#[cfg(unix)]
fn faulted(kind: io::ErrorKind, fault: Fault, source: io::Error) -> io::Error {
    io::Error::new(kind, Faulted { fault, source })
}

#[cfg(unix)]
fn claim_left(source: io::Error) -> io::Error {
    faulted(io::ErrorKind::Other, Fault::ClaimLeft, source)
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ClaimChanged => "publish_claim_changed",
            Self::TargetRaced => "publish_target_raced",
            Self::SizeMismatch => "publish_size_mismatch",
            Self::ClaimLeft => "publish_claim_left",
        })
    }
}

impl std::error::Error for Fault {}

// Filesystem steps, replaceable in tests to inject capability errors and races.
trait Steps {
    fn native(&self, source: &Path, target: &Path) -> io::Result<()>;
    #[cfg(unix)]
    fn link(&self, source: &Path, target: &Path) -> io::Result<()> {
        std::fs::hard_link(source, target)
    }
    // The fresh no-follow open and fstat that re-checks the claim. Non-blocking, so a
    // FIFO at the name opens at once; callers require a regular file.
    #[cfg(unix)]
    fn fresh(&self, path: &Path) -> io::Result<std::fs::Metadata> {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .and_then(|file| file.metadata())
    }
    #[cfg(unix)]
    fn remove(&self, path: &Path) -> io::Result<()> {
        std::fs::remove_file(path)
    }
    #[cfg(unix)]
    fn lstat(&self, path: &Path) -> io::Result<std::fs::Metadata> {
        std::fs::symlink_metadata(path)
    }
    // The (dev, ino) of the claim we created, from its open handle.
    #[cfg(unix)]
    fn claim_id(&self, handle: &std::fs::File) -> io::Result<(u64, u64)> {
        use std::os::unix::fs::MetadataExt;
        handle.metadata().map(|m| (m.dev(), m.ino()))
    }
    #[cfg(unix)]
    fn claimed(&self, _target: &Path) {}
    #[cfg(unix)]
    fn released(&self, _target: &Path) {}
    #[cfg(unix)]
    fn rename(&self, source: &Path, target: &Path) -> io::Result<()> {
        std::fs::rename(source, target)
    }
}

struct System;

impl Steps for System {
    fn native(&self, source: &Path, target: &Path) -> io::Result<()> {
        native(source, target)
    }
}

#[cfg(unix)]
fn publish_with(source: &Path, target: &Path, steps: &impl Steps) -> io::Result<()> {
    match steps.native(source, target).map_err(normalize) {
        Err(e) if e.kind() == io::ErrorKind::Unsupported => fallback(source, target, steps),
        other => other,
    }
}

// Without the Unix fallback an unsupported native rename is the caller's error.
#[cfg(not(unix))]
fn publish_with(source: &Path, target: &Path, steps: &impl Steps) -> io::Result<()> {
    steps.native(source, target).map_err(normalize)
}

// Native no-replace rename is unsupported: try an atomic hard link, then the claim.
#[cfg(unix)]
fn fallback(source: &Path, target: &Path, steps: &impl Steps) -> io::Result<()> {
    match steps.link(source, target) {
        Ok(()) => {
            // Published; an unlink failure leaves the documented duplicate.
            let _ = std::fs::remove_file(source);
            Ok(())
        }
        Err(e) if link_unsupported(&e) => claim_then_rename(source, target, steps),
        Err(e) => Err(normalize(e)),
    }
}

// Linux reports EPERM for filesystems without hard links; trusted only here,
// after native publication already reported a capability error.
#[cfg(unix)]
fn link_unsupported(e: &io::Error) -> bool {
    #[cfg(target_os = "linux")]
    if e.raw_os_error() == Some(libc::EPERM) {
        return true;
    }
    e.kind() == io::ErrorKind::Unsupported
        || e.raw_os_error().is_some_and(|code| {
            code == libc::ENOTSUP || code == libc::EOPNOTSUPP || code == libc::ENOSYS
        })
}

// Exclusive-create a claim, release it only after a fresh open proves it is
// still our zero-length file, then rename (module docs: residual window).
#[cfg(unix)]
fn claim_then_rename(source: &Path, target: &Path, steps: &impl Steps) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    let size = std::fs::File::open(source)?.metadata()?.len();
    let handle = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(target)
        .map_err(normalize)?;
    let ours = steps.claim_id(&handle);
    drop(handle);
    steps.claimed(target);
    let ours = match ours {
        Ok(id) => id,
        // Our claim can't be told from another empty file: never removed.
        Err(e) => return Err(left(e, "fstat", io::Error::other("unknown claim identity"))),
    };
    let is_ours = |m: &std::fs::Metadata| m.is_file() && m.len() == 0 && (m.dev(), m.ino()) == ours;
    // Every handle is closed before removal: an open file would be silly-renamed.
    match steps.fresh(target) {
        Ok(claim) if is_ours(&claim) => {}
        // An empty file of another id may be ours on unstable inode numbers: never removed.
        // The name is taken by a file we cannot release, hence EEXIST as the OS error.
        Ok(claim) if claim.is_file() && claim.len() == 0 => {
            let taken = io::Error::from_raw_os_error(libc::EEXIST);
            return Err(left(
                taken,
                "identity",
                io::Error::other("claim identity differs"),
            ));
        }
        Ok(_) => return Err(busy(Fault::ClaimChanged)),
        // Gone, or swapped for a symlink (O_NOFOLLOW refuses it): the claim changed.
        Err(e) if e.kind() == io::ErrorKind::NotFound || crate::io::is_symlink_refusal(&e) => {
            return Err(busy(Fault::ClaimChanged));
        }
        Err(e) => {
            // The re-check itself failed: not a claim change. Remove our placeholder only
            // if lstat proves it is the empty file we created; an empty file of another id
            // (or ours, on unstable inode numbers) is never removed and may be left.
            let gone = |e| faulted(io::ErrorKind::ResourceBusy, Fault::ClaimChanged, e);
            return Err(match steps.lstat(target) {
                Err(m) if m.kind() == io::ErrorKind::NotFound => gone(e),
                Ok(m) if !m.is_file() || m.len() != 0 => normalize(e),
                Ok(m) if is_ours(&m) => match steps.remove(target) {
                    Ok(()) => normalize(e),
                    Err(r) if r.kind() == io::ErrorKind::NotFound => gone(e),
                    Err(r) => left(e, "remove", r),
                },
                Ok(_) => left(e, "identity", io::Error::other("claim identity differs")),
                Err(m) => left(e, "lstat", m),
            });
        }
    }
    match steps.remove(target) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(busy(Fault::ClaimChanged)),
        Err(e) => return Err(claim_left(e)),
    }
    steps.released(target);
    match steps.rename(source, target) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            return Err(busy(Fault::TargetRaced));
        }
        Err(e) => return Err(normalize(e)),
    }
    // Published: a re-check that cannot open the target is a mismatch, not a failed publish.
    let published = steps
        .fresh(target)
        .map_err(|e| faulted(io::ErrorKind::InvalidData, Fault::SizeMismatch, e))?;
    if !published.is_file() || published.len() != size {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            Fault::SizeMismatch,
        ));
    }
    Ok(())
}

// The claim may be left at the target: `step` failed with `discarded` (logged).
#[cfg(unix)]
fn left(error: io::Error, step: &str, discarded: io::Error) -> io::Error {
    tracing::warn!(
        target: "freemkv::io",
        phase = "publish_claim",
        error = %error,
        step,
        step_error = %discarded,
        "the publish claim may be left at the target name"
    );
    claim_left(error)
}

#[cfg(unix)]
fn busy(fault: Fault) -> io::Error {
    io::Error::new(io::ErrorKind::ResourceBusy, fault)
}

fn normalize(error: io::Error) -> io::Error {
    #[cfg(windows)]
    {
        const ERROR_INVALID_FUNCTION: i32 = 1;
        const ERROR_NOT_SUPPORTED: i32 = 50;
        if matches!(
            error.raw_os_error(),
            Some(ERROR_INVALID_FUNCTION | ERROR_NOT_SUPPORTED)
        ) {
            return io::Error::new(io::ErrorKind::Unsupported, error);
        }
    }
    #[cfg(unix)]
    if error.raw_os_error().is_some_and(|code| {
        code == libc::ENOTSUP || code == libc::EOPNOTSUPP || code == libc::ENOSYS
    }) {
        return io::Error::new(io::ErrorKind::Unsupported, error);
    }
    error
}

// renameat2 reports EINVAL when the filesystem lacks RENAME_NOREPLACE.
#[cfg(any(target_os = "linux", all(test, unix)))]
fn renameat2_error(err: io::Error) -> io::Error {
    if err.raw_os_error() == Some(libc::EINVAL) {
        return io::Error::new(io::ErrorKind::Unsupported, err);
    }
    err
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn native(source: &Path, target: &Path) -> io::Result<()> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let source = CString::new(source.as_os_str().as_bytes())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let target = CString::new(target.as_os_str().as_bytes())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    // SAFETY: valid NUL-terminated paths, and the flags enforce no replacement.
    #[cfg(target_os = "macos")]
    let result = unsafe { libc::renamex_np(source.as_ptr(), target.as_ptr(), libc::RENAME_EXCL) };
    #[cfg(target_os = "linux")]
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            source.as_ptr(),
            libc::AT_FDCWD,
            target.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if result == 0 {
        Ok(())
    } else {
        #[cfg(target_os = "linux")]
        return Err(renameat2_error(io::Error::last_os_error()));
        #[cfg(not(target_os = "linux"))]
        Err(io::Error::last_os_error())
    }
}

// An absolute UTF-16 path as the Win32 file calls take it at any length: `\\?\C:\…` or
// `\\?\UNC\server\share\…` once it nears MAX_PATH (248 also covers directories).
#[cfg(any(windows, test))]
fn verbatim(abs: Vec<u16>) -> Vec<u16> {
    let w = |s: &str| s.encode_utf16().collect::<Vec<u16>>();
    let is = |p: &str| abs.starts_with(&w(p));
    if abs.len() < 248 || is(r"\\?\") || is(r"\\.\") {
        abs
    } else if is(r"\\") {
        [w(r"\\?\UNC\"), abs[2..].to_vec()].concat()
    } else if abs.get(1..3) == Some(&w(r":\")[..]) {
        [w(r"\\?\"), abs].concat()
    } else {
        abs
    }
}

#[cfg(windows)]
fn native(source: &Path, target: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn MoveFileExW(source: *const u16, target: *const u16, flags: u32) -> i32;
    }
    let wide = |path: &Path| -> io::Result<Vec<u16>> {
        let mut value: Vec<u16> = path.as_os_str().encode_wide().collect();
        if value.contains(&0) {
            return Err(io::Error::from(io::ErrorKind::InvalidInput));
        }
        let abs: Vec<u16> = std::path::absolute(path)?
            .as_os_str()
            .encode_wide()
            .collect();
        if abs.len() >= 248 {
            value = verbatim(abs);
        }
        value.push(0);
        Ok(value)
    };
    let source = wide(source)?;
    let target = wide(target)?;
    // SAFETY: live NUL-terminated UTF-16 paths. Zero flags forbid both replacing
    // an existing destination and implicit cross-volume copy/delete.
    if unsafe { MoveFileExW(source.as_ptr(), target.as_ptr(), 0) } != 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
fn native(source: &Path, target: &Path) -> io::Result<()> {
    std::fs::hard_link(source, target)?;
    // Publication already succeeded; an unlink failure must not invite a retry
    // that mistakes the published target for an unrelated collision.
    let _ = std::fs::remove_file(source);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg(windows)]
    fn windows_collision_codes_remain_already_exists() {
        for code in [80, 183] {
            let error = normalize(io::Error::from_raw_os_error(code));
            assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
            assert_eq!(error.raw_os_error(), Some(code));
        }
        assert_eq!(
            normalize(io::Error::from_raw_os_error(17)).kind(),
            io::ErrorKind::CrossesDevices
        );
    }

    #[test]
    fn existing_file_is_never_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        let dst = dir.path().join("dst");
        std::fs::write(&src, b"new").unwrap();
        std::fs::write(&dst, b"old").unwrap();
        assert_eq!(
            no_replace(&src, &dst).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(std::fs::read(src).unwrap(), b"new");
        assert_eq!(std::fs::read(dst).unwrap(), b"old");
    }

    #[test]
    fn long_windows_paths_get_the_verbatim_prefix() {
        let w = |s: &str| s.encode_utf16().collect::<Vec<u16>>();
        let long = "x".repeat(300);
        for (path, want) in [
            (r"C:\short".to_string(), r"C:\short".to_string()),
            (format!(r"C:\{long}"), format!(r"\\?\C:\{long}")),
            (
                format!(r"\\server\share\{long}"),
                format!(r"\\?\UNC\server\share\{long}"),
            ),
            (format!(r"\\?\C:\{long}"), format!(r"\\?\C:\{long}")),
        ] {
            assert_eq!(super::verbatim(w(&path)), w(&want), "{path}");
        }
    }

    // `MoveFileExW` needs the verbatim prefix past MAX_PATH; std adds it for its own calls.
    #[test]
    #[cfg(windows)]
    fn a_path_past_max_path_is_published() {
        let dir = tempfile::tempdir().unwrap();
        let mut deep = dir.path().to_path_buf();
        for _ in 0..3 {
            deep.push("x".repeat(90));
        }
        std::fs::create_dir_all(&deep).unwrap();
        let (src, dst) = (deep.join("src"), deep.join("dst"));
        std::fs::write(&src, b"bytes").unwrap();
        super::no_replace(&src, &dst).unwrap();
        assert_eq!(std::fs::read(&dst).unwrap(), b"bytes");
    }

    #[test]
    #[cfg(unix)]
    fn dangling_symlink_is_a_collision() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        let dst = dir.path().join("dst");
        std::fs::write(&src, b"new").unwrap();
        std::os::unix::fs::symlink("missing", &dst).unwrap();
        assert_eq!(
            no_replace(&src, &dst).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert!(src.exists());
        assert_eq!(std::fs::read_link(dst).unwrap(), Path::new("missing"));
    }

    #[test]
    fn concurrent_publishers_have_exactly_one_winner() {
        let dir = tempfile::tempdir().unwrap();
        let dst = dir.path().join("dst");
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let workers: Vec<_> = (0..2)
            .map(|n| {
                let src = dir.path().join(format!("src{n}"));
                std::fs::write(&src, [n]).unwrap();
                let dst = dst.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    let result = no_replace(&src, &dst);
                    if let Err(e) = &result {
                        assert_eq!(e.kind(), io::ErrorKind::AlreadyExists);
                        assert_eq!(std::fs::read(src).unwrap(), [n]);
                    }
                    (n, result.is_ok())
                })
            })
            .collect();
        let winners: Vec<_> = workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .filter(|(_, ok)| *ok)
            .collect();
        assert_eq!(winners.len(), 1);
        assert_eq!(std::fs::read(dst).unwrap(), [winners[0].0]);
    }

    #[test]
    #[cfg(unix)]
    fn only_capability_errors_are_normalized() {
        assert_eq!(
            normalize(io::Error::from_raw_os_error(libc::ENOTSUP)).kind(),
            io::ErrorKind::Unsupported
        );
        for code in [libc::EXDEV, libc::EIO, libc::EACCES] {
            assert_eq!(
                normalize(io::Error::from_raw_os_error(code)).raw_os_error(),
                Some(code)
            );
        }
    }

    #[test]
    #[cfg(unix)]
    fn renameat2_einval_means_unsupported() {
        let e = renameat2_error(io::Error::from_raw_os_error(libc::EINVAL));
        assert_eq!(e.kind(), io::ErrorKind::Unsupported);
        let e = renameat2_error(io::Error::from_raw_os_error(libc::EEXIST));
        assert_eq!(e.kind(), io::ErrorKind::AlreadyExists);
    }

    // The no-replace rename's EINVAL (NFS, FUSE without rename2) engages the fallbacks.
    #[test]
    #[cfg(unix)]
    fn a_renameat2_einval_falls_back_to_the_link_and_the_claim() {
        struct Einval(Fake);
        impl Steps for Einval {
            fn native(&self, _: &Path, _: &Path) -> io::Result<()> {
                Err(renameat2_error(io::Error::from_raw_os_error(libc::EINVAL)))
            }
            fn link(&self, source: &Path, target: &Path) -> io::Result<()> {
                self.0.link(source, target)
            }
        }
        for link in [None, Some(libc::ENOTSUP)] {
            let dir = tempfile::tempdir().unwrap();
            let (src, dst) = pair(dir.path());
            let steps = Einval(Fake {
                link,
                ..Fake::default()
            });
            publish_with(&src, &dst, &steps).unwrap();
            assert_eq!(std::fs::read(&dst).unwrap(), b"payload", "{link:?}");
            assert_eq!(names(dir.path()), ["dst"], "{link:?}");
        }
    }

    #[test]
    fn success_moves_bytes_and_leaves_no_stray() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        let dst = dir.path().join("dst");
        std::fs::write(&src, b"payload").unwrap();
        no_replace(&src, &dst).unwrap();
        assert_eq!(std::fs::read(&dst).unwrap(), b"payload");
        assert!(!src.exists());
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, ["dst"]);
    }

    #[test]
    fn failed_publication_retains_source() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        std::fs::write(&src, b"source").unwrap();
        assert!(no_replace(&src, &dir.path().join("missing/target")).is_err());
        assert_eq!(std::fs::read(src).unwrap(), b"source");
    }

    #[test]
    #[cfg(unix)]
    fn cross_device_and_io_errors_never_fall_back_or_remove_source() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src");
        let dst = dir.path().join("dst");
        std::fs::write(&src, b"source").unwrap();
        std::fs::write(&dst, b"winner").unwrap();
        for code in [libc::EXDEV, libc::EIO, libc::EACCES, libc::ENOTSUP] {
            let steps = Fake::native(code);
            let error = publish_with(&src, &dst, &steps).unwrap_err();
            if code == libc::ENOTSUP {
                // Capability errors fall back, and the fallback never replaces.
                assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
            } else {
                assert_eq!(error.raw_os_error(), Some(code));
            }
            assert_eq!(std::fs::read(&src).unwrap(), b"source");
            assert_eq!(std::fs::read(&dst).unwrap(), b"winner");
        }
    }

    // Injected steps: capability errors for native/link and hooks between
    // the claim, its release and the final rename.
    #[cfg(unix)]
    type Hook = Box<dyn Fn(&Path)>;
    #[cfg(unix)]
    type Rename = Box<dyn Fn(&Path, &Path) -> io::Result<()>>;

    #[cfg(unix)]
    #[derive(Default)]
    struct Fake {
        native: Option<i32>,
        link: Option<i32>,
        claimed: Option<Hook>,
        released: Option<Hook>,
        rename: Option<Rename>,
        fresh: Option<i32>,
        remove: Option<i32>,
        lstat: Option<i32>,
        no_claim_id: bool,
        claimed_seen: std::cell::Cell<bool>,
        released_seen: std::cell::Cell<bool>,
    }

    #[cfg(unix)]
    impl Fake {
        fn native(code: i32) -> Self {
            Self {
                native: Some(code),
                ..Self::default()
            }
        }
        fn claim_only() -> Self {
            Self {
                native: Some(libc::ENOTSUP),
                link: Some(libc::ENOTSUP),
                ..Self::default()
            }
        }
    }

    #[cfg(unix)]
    impl Steps for Fake {
        fn native(&self, source: &Path, target: &Path) -> io::Result<()> {
            match self.native {
                Some(code) => Err(io::Error::from_raw_os_error(code)),
                None => native(source, target),
            }
        }
        fn link(&self, source: &Path, target: &Path) -> io::Result<()> {
            match self.link {
                Some(code) => Err(io::Error::from_raw_os_error(code)),
                None => std::fs::hard_link(source, target),
            }
        }
        fn fresh(&self, path: &Path) -> io::Result<std::fs::Metadata> {
            // Only the claim's re-check fails; the post-rename size check stays real.
            match self.fresh {
                Some(code) if self.claimed_seen.get() && !self.released_seen.get() => {
                    Err(io::Error::from_raw_os_error(code))
                }
                _ => System.fresh(path),
            }
        }
        fn remove(&self, path: &Path) -> io::Result<()> {
            match self.remove {
                Some(code) => Err(io::Error::from_raw_os_error(code)),
                None => std::fs::remove_file(path),
            }
        }
        fn lstat(&self, path: &Path) -> io::Result<std::fs::Metadata> {
            match self.lstat {
                Some(code) => Err(io::Error::from_raw_os_error(code)),
                None => std::fs::symlink_metadata(path),
            }
        }
        fn claim_id(&self, handle: &std::fs::File) -> io::Result<(u64, u64)> {
            match self.no_claim_id {
                true => Err(io::Error::from_raw_os_error(libc::EIO)),
                false => System.claim_id(handle),
            }
        }
        fn claimed(&self, target: &Path) {
            self.claimed_seen.set(true);
            if let Some(hook) = &self.claimed {
                hook(target);
            }
        }
        fn released(&self, target: &Path) {
            self.released_seen.set(true);
            if let Some(hook) = &self.released {
                hook(target);
            }
        }
        fn rename(&self, source: &Path, target: &Path) -> io::Result<()> {
            match &self.rename {
                Some(rename) => rename(source, target),
                None => std::fs::rename(source, target),
            }
        }
    }

    #[cfg(unix)]
    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[cfg(unix)]
    fn pair(dir: &Path) -> (std::path::PathBuf, std::path::PathBuf) {
        let src = dir.join("src");
        std::fs::write(&src, b"payload").unwrap();
        (src, dir.join("dst"))
    }

    #[test]
    #[cfg(unix)]
    fn unsupported_native_publishes_by_hard_link_keeping_identity() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        let ino = std::fs::metadata(&src).unwrap().ino();
        publish_with(&src, &dst, &Fake::native(libc::ENOTSUP)).unwrap();
        assert_eq!(std::fs::read(&dst).unwrap(), b"payload");
        assert_eq!(std::fs::metadata(&dst).unwrap().ino(), ino);
        assert_eq!(names(dir.path()), ["dst"]);
    }

    #[test]
    #[cfg(unix)]
    fn link_errors_other_than_capability_are_returned_without_claiming() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        let steps = Fake {
            native: Some(libc::ENOTSUP),
            link: Some(libc::EIO),
            ..Fake::default()
        };
        let error = publish_with(&src, &dst, &steps).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EIO));
        assert_eq!(names(dir.path()), ["src"]);
    }

    #[test]
    #[cfg(unix)]
    fn eperm_from_link_is_a_capability_signal_only_on_linux() {
        let eperm = io::Error::from_raw_os_error(libc::EPERM);
        assert_eq!(link_unsupported(&eperm), cfg!(target_os = "linux"));
        assert!(link_unsupported(&io::Error::from_raw_os_error(
            libc::ENOTSUP
        )));
        assert!(!link_unsupported(&io::Error::from_raw_os_error(
            libc::EEXIST
        )));
        assert!(!link_unsupported(&io::Error::from_raw_os_error(
            libc::EACCES
        )));
    }

    #[test]
    #[cfg(unix)]
    fn claim_fallback_publishes_bytes_and_leaves_no_stray() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        publish_with(&src, &dst, &Fake::claim_only()).unwrap();
        assert_eq!(std::fs::read(&dst).unwrap(), b"payload");
        assert_eq!(names(dir.path()), ["dst"]);
    }

    #[test]
    #[cfg(unix)]
    fn claim_fallback_never_touches_an_existing_target_even_if_empty() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        for existing in [&b"winner"[..], b""] {
            std::fs::write(&dst, existing).unwrap();
            let error = publish_with(&src, &dst, &Fake::claim_only()).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
            assert_eq!(std::fs::read(&dst).unwrap(), existing);
            assert_eq!(std::fs::read(&src).unwrap(), b"payload");
        }
        std::fs::remove_file(&dst).unwrap();
        std::os::unix::fs::symlink("missing", &dst).unwrap();
        let error = publish_with(&src, &dst, &Fake::claim_only()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read_link(&dst).unwrap(), Path::new("missing"));
    }

    #[test]
    #[cfg(unix)]
    fn a_claim_changed_before_release_is_busy_and_never_deleted() {
        type Change = fn(&Path);
        let cases: [(Change, Option<&[u8]>); 4] = [
            (|p| std::fs::write(p, b"foreign").unwrap(), Some(b"foreign")),
            (|p| std::fs::remove_file(p).unwrap(), None),
            (
                |p| {
                    std::fs::remove_file(p).unwrap();
                    std::fs::create_dir(p).unwrap();
                },
                None,
            ),
            (
                |p| {
                    std::fs::remove_file(p).unwrap();
                    std::os::unix::fs::symlink("elsewhere", p).unwrap();
                },
                None,
            ),
        ];
        for (index, (change, kept)) in cases.into_iter().enumerate() {
            let dir = tempfile::tempdir().unwrap();
            let (src, dst) = pair(dir.path());
            let steps = Fake {
                claimed: Some(Box::new(change)),
                ..Fake::claim_only()
            };
            let error = publish_with(&src, &dst, &steps).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::ResourceBusy, "case {index}");
            assert_eq!(Fault::of(&error), Some(Fault::ClaimChanged));
            assert_eq!(std::fs::read(&src).unwrap(), b"payload");
            if let Some(kept) = kept {
                assert_eq!(std::fs::read(&dst).unwrap(), kept);
            }
            match index {
                1 => assert!(std::fs::symlink_metadata(&dst).is_err()),
                2 => assert!(dst.is_dir()),
                3 => assert_eq!(std::fs::read_link(&dst).unwrap(), Path::new("elsewhere")),
                _ => {}
            }
        }
    }

    #[test]
    #[cfg(unix)]
    fn a_failed_recheck_removes_our_claim_and_returns_the_real_error() {
        for code in [libc::EACCES, libc::EIO] {
            let dir = tempfile::tempdir().unwrap();
            let (src, dst) = pair(dir.path());
            let steps = Fake {
                fresh: Some(code),
                ..Fake::claim_only()
            };
            let error = publish_with(&src, &dst, &steps).unwrap_err();
            assert_eq!(error.raw_os_error(), Some(code));
            assert_eq!(Fault::of(&error), None);
            assert!(std::fs::symlink_metadata(&dst).is_err(), "claim removed");
            assert_eq!(std::fs::read(&src).unwrap(), b"payload");
        }
    }

    #[test]
    #[cfg(unix)]
    fn a_failed_recheck_never_removes_a_file_that_is_not_our_claim() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        let steps = Fake {
            fresh: Some(libc::EIO),
            claimed: Some(Box::new(|p| std::fs::write(p, b"foreign").unwrap())),
            ..Fake::claim_only()
        };
        let error = publish_with(&src, &dst, &steps).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EIO));
        assert_eq!(std::fs::read(&dst).unwrap(), b"foreign");
    }

    // The OS errno an error carries, directly or as the source of its fault.
    #[cfg(unix)]
    fn errno(error: &io::Error) -> Option<i32> {
        error.raw_os_error().or_else(|| {
            let source = error.get_ref()?.source()?;
            source.downcast_ref::<io::Error>()?.raw_os_error()
        })
    }

    #[test]
    #[cfg(unix)]
    fn a_claim_that_cannot_be_removed_is_reported_as_left() {
        // (re-check errno, the errno the ClaimLeft error must carry)
        for (fresh, carried) in [(None, libc::EBUSY), (Some(libc::EIO), libc::EIO)] {
            let dir = tempfile::tempdir().unwrap();
            let (src, dst) = pair(dir.path());
            let steps = Fake {
                fresh,
                remove: Some(libc::EBUSY),
                ..Fake::claim_only()
            };
            let error = publish_with(&src, &dst, &steps).unwrap_err();
            assert_eq!(Fault::of(&error), Some(Fault::ClaimLeft), "{fresh:?}");
            assert_eq!(errno(&error), Some(carried), "{fresh:?}: errno kept");
            // Never the retryable-contention kind, even for EBUSY: a retry hits the placeholder.
            assert_eq!(error.kind(), io::ErrorKind::Other, "{fresh:?}");
            assert_eq!(std::fs::metadata(&dst).unwrap().len(), 0, "placeholder");
            assert_eq!(std::fs::read(&src).unwrap(), b"payload");
        }
    }

    /// Review S2: when the re-check fails and the claim cannot be proven ours (lstat
    /// fails, or our own id is unknown), it is never removed and is reported as left,
    /// carrying the re-check's errno.
    #[test]
    #[cfg(unix)]
    fn an_unproven_claim_after_a_failed_recheck_is_reported_as_left() {
        let cases = [
            Fake {
                lstat: Some(libc::ETIMEDOUT),
                ..Fake::claim_only()
            },
            Fake {
                no_claim_id: true,
                ..Fake::claim_only()
            },
        ];
        for (index, steps) in cases.into_iter().enumerate() {
            let steps = Fake {
                fresh: Some(libc::EIO),
                ..steps
            };
            let dir = tempfile::tempdir().unwrap();
            let (src, dst) = pair(dir.path());
            let error = publish_with(&src, &dst, &steps).unwrap_err();
            assert_eq!(Fault::of(&error), Some(Fault::ClaimLeft), "case {index}");
            assert_eq!(errno(&error), Some(libc::EIO), "case {index}");
            assert_eq!(error.kind(), io::ErrorKind::Other, "case {index}");
            assert_eq!(std::fs::metadata(&dst).unwrap().len(), 0, "case {index}");
            assert_eq!(std::fs::read(&src).unwrap(), b"payload");
        }
    }

    /// Round-4 tests LOW: an unreadable claim identity is reported left, carrying the fstat
    /// errno, even when the re-check itself succeeds.
    #[test]
    #[cfg(unix)]
    fn an_unknown_claim_identity_with_a_good_recheck_is_reported_as_left() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        let steps = Fake {
            no_claim_id: true,
            ..Fake::claim_only()
        };
        let error = publish_with(&src, &dst, &steps).unwrap_err();
        assert_eq!(Fault::of(&error), Some(Fault::ClaimLeft));
        assert_eq!(errno(&error), Some(libc::EIO), "the fstat errno");
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert_eq!(std::fs::metadata(&dst).unwrap().len(), 0, "kept");
        assert_eq!(std::fs::read(&src).unwrap(), b"payload");
    }

    // Swaps the target for a different empty file: made before the swap, so its inode
    // can never be the claim's recycled one.
    #[cfg(unix)]
    fn swap_in_empty(target: &Path) {
        let other = target.with_extension("other");
        std::fs::File::create(&other).unwrap();
        std::fs::rename(&other, target).unwrap();
    }

    #[cfg(unix)]
    fn ino(path: &Path) -> u64 {
        use std::os::unix::fs::MetadataExt;
        std::fs::symlink_metadata(path).unwrap().ino()
    }

    /// Round-3 tests MEDIUM: after a failed re-check, an empty file that lstat shows is not
    /// our claim (another inode) is never removed, and the target is reported as left.
    #[test]
    #[cfg(unix)]
    fn a_failed_recheck_never_removes_another_empty_file() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        let steps = Fake {
            fresh: Some(libc::EIO),
            claimed: Some(Box::new(swap_in_empty)),
            ..Fake::claim_only()
        };
        let error = publish_with(&src, &dst, &steps).unwrap_err();
        assert_eq!(Fault::of(&error), Some(Fault::ClaimLeft));
        assert_eq!(errno(&error), Some(libc::EIO));
        assert_eq!(std::fs::metadata(&dst).unwrap().len(), 0, "kept");
        assert_eq!(std::fs::read(&src).unwrap(), b"payload");
    }

    /// Round-3 LOW: a successful re-check also compares the claim's identity, so another
    /// writer's empty file is never deleted and published over. Round-4 LOW: on unstable
    /// inode numbers that file may be our claim, so it is reported left, not contention.
    #[test]
    #[cfg(unix)]
    fn a_recheck_never_takes_another_empty_file_for_the_claim() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        let swapped = std::rc::Rc::new(std::cell::Cell::new(0));
        let seen = swapped.clone();
        let steps = Fake {
            claimed: Some(Box::new(move |p| {
                swap_in_empty(p);
                seen.set(ino(p));
            })),
            ..Fake::claim_only()
        };
        let (r, events) = crate::testlog::capture(|| publish_with(&src, &dst, &steps));
        let error = r.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert_eq!(Fault::of(&error), Some(Fault::ClaimLeft));
        // Round-5 LOW: the source is an OS error, not prose, and the path logs via left().
        assert_eq!(errno(&error), Some(libc::EEXIST), "an OS error source");
        assert!(
            events.iter().any(|e| e.field("step") == Some("identity")),
            "the left claim is logged"
        );
        assert_eq!(ino(&dst), swapped.get(), "the other file is kept");
        assert_eq!(std::fs::metadata(&dst).unwrap().len(), 0);
        assert_eq!(std::fs::read(&src).unwrap(), b"payload");
    }

    /// Round-3 LOW: a FIFO swapped in for the claim neither blocks the re-check open nor
    /// passes it.
    #[test]
    #[cfg(unix)]
    fn a_fifo_swapped_in_for_the_claim_never_blocks() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        let (tx, rx) = std::sync::mpsc::channel();
        let (s, d) = (src.clone(), dst.clone());
        std::thread::spawn(move || {
            let steps = Fake {
                claimed: Some(Box::new(|p| {
                    use std::os::unix::ffi::OsStrExt;
                    std::fs::remove_file(p).unwrap();
                    let c = std::ffi::CString::new(p.as_os_str().as_bytes()).unwrap();
                    // SAFETY: a valid NUL-terminated path.
                    assert_eq!(unsafe { libc::mkfifo(c.as_ptr(), 0o600) }, 0);
                })),
                ..Fake::claim_only()
            };
            let _ = tx.send(publish_with(&s, &d, &steps).map_err(|e| (e.kind(), Fault::of(&e))));
        });
        let result = rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the re-check blocked on a FIFO");
        assert_eq!(
            result,
            Err((io::ErrorKind::ResourceBusy, Some(Fault::ClaimChanged)))
        );
        use std::os::unix::fs::FileTypeExt;
        assert!(
            std::fs::symlink_metadata(&dst)
                .unwrap()
                .file_type()
                .is_fifo()
        );
        assert_eq!(std::fs::read(&src).unwrap(), b"payload");
    }

    /// Re-review nit 6: a claim found gone after a failed re-check (by lstat, or by the
    /// unlink) changed, as when the re-check itself finds it gone; the errno is kept.
    #[test]
    #[cfg(unix)]
    fn a_failed_recheck_with_the_claim_gone_is_claim_changed() {
        for remove in [None, Some(libc::ENOENT)] {
            let dir = tempfile::tempdir().unwrap();
            let (src, dst) = pair(dir.path());
            let vanish: Hook = Box::new(|p| std::fs::remove_file(p).unwrap());
            let steps = Fake {
                fresh: Some(libc::EIO),
                claimed: remove.is_none().then_some(vanish),
                remove,
                ..Fake::claim_only()
            };
            let error = publish_with(&src, &dst, &steps).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::ResourceBusy, "{remove:?}");
            assert_eq!(Fault::of(&error), Some(Fault::ClaimChanged), "{remove:?}");
            assert_eq!(errno(&error), Some(libc::EIO), "{remove:?}");
            assert_eq!(std::fs::read(&src).unwrap(), b"payload");
        }
    }

    /// Re-review nit 6: a possibly-left claim logs the step error it discards, and the
    /// error's Display names the fault without repeating its source.
    #[test]
    #[cfg(unix)]
    fn a_left_claim_logs_the_discarded_errno_once() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        let steps = Fake {
            fresh: Some(libc::EIO),
            remove: Some(libc::EBUSY),
            ..Fake::claim_only()
        };
        let (r, events) = crate::testlog::capture(|| publish_with(&src, &dst, &steps));
        let error = r.unwrap_err();
        assert_eq!(error.to_string(), "publish_claim_left");
        let busy = io::Error::from_raw_os_error(libc::EBUSY).to_string();
        let logged = events
            .iter()
            .find(|e| e.field("step") == Some("remove"))
            .expect("the discarded removal error is logged");
        assert_eq!(logged.field("step_error"), Some(busy.as_str()));
    }

    // Documented residual window: on a local filesystem the final rename is an
    // atomic replacing rename, so a file created after the claim's release is replaced.
    #[test]
    #[cfg(unix)]
    fn a_file_created_after_release_is_the_documented_residual_window() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        let steps = Fake {
            released: Some(Box::new(|p| std::fs::write(p, b"late").unwrap())),
            ..Fake::claim_only()
        };
        publish_with(&src, &dst, &steps).unwrap();
        assert_eq!(std::fs::read(&dst).unwrap(), b"payload");
    }

    #[test]
    #[cfg(unix)]
    fn rename_eexist_is_busy_and_deletes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        let steps = Fake {
            released: Some(Box::new(|p| std::fs::write(p, b"racer").unwrap())),
            rename: Some(Box::new(|_, _| {
                Err(io::Error::from_raw_os_error(libc::EEXIST))
            })),
            ..Fake::claim_only()
        };
        let error = publish_with(&src, &dst, &steps).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(Fault::of(&error), Some(Fault::TargetRaced));
        assert_eq!(std::fs::read(&src).unwrap(), b"payload");
        assert_eq!(std::fs::read(&dst).unwrap(), b"racer");
    }

    #[test]
    #[cfg(unix)]
    fn other_rename_errors_are_returned_with_target_absent() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        let steps = Fake {
            rename: Some(Box::new(|_, _| {
                Err(io::Error::from_raw_os_error(libc::EIO))
            })),
            ..Fake::claim_only()
        };
        let error = publish_with(&src, &dst, &steps).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EIO));
        assert_eq!(names(dir.path()), ["src"]);
    }

    #[test]
    #[cfg(unix)]
    fn a_published_size_mismatch_is_an_error_that_deletes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        let steps = Fake {
            rename: Some(Box::new(|s, t| {
                std::fs::rename(s, t)?;
                std::fs::write(t, b"shadowed")
            })),
            ..Fake::claim_only()
        };
        let error = publish_with(&src, &dst, &steps).unwrap_err();
        assert_eq!(Fault::of(&error), Some(Fault::SizeMismatch));
        assert_ne!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&dst).unwrap(), b"shadowed");
    }

    // The rename published, so a re-check open that fails afterwards is no plain failure.
    #[test]
    #[cfg(unix)]
    fn a_failed_post_publish_check_is_a_size_mismatch_that_deletes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = pair(dir.path());
        let moved = dir.path().join("moved");
        let m = moved.clone();
        let steps = Fake {
            rename: Some(Box::new(move |s, t| {
                std::fs::rename(s, &m)?;
                std::os::unix::fs::symlink(&m, t)
            })),
            ..Fake::claim_only()
        };
        let error = publish_with(&src, &dst, &steps).unwrap_err();
        assert_eq!(Fault::of(&error), Some(Fault::SizeMismatch), "{error:?}");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(std::fs::read(&moved).unwrap(), b"payload");
        assert!(std::fs::symlink_metadata(&dst).is_ok());
    }

    #[test]
    #[cfg(unix)]
    fn locked_claim_publishers_have_exactly_one_winner() {
        let dir = tempfile::tempdir().unwrap();
        let dst = dir.path().join("dst");
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let workers: Vec<_> = (0..2u8)
            .map(|n| {
                let src = dir.path().join(format!("src{n}"));
                std::fs::write(&src, [n]).unwrap();
                let dst = dst.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    let halt = crate::Halt::new();
                    let lock = crate::io::ArtifactLock::acquire(&dst, &[], &halt).unwrap();
                    let result = publish_with(&src, &dst, &Fake::claim_only());
                    drop(lock);
                    if let Err(e) = &result {
                        assert_eq!(e.kind(), io::ErrorKind::AlreadyExists);
                        assert_eq!(std::fs::read(src).unwrap(), [n]);
                    }
                    (n, result.is_ok())
                })
            })
            .collect();
        let winners: Vec<_> = workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .filter(|(_, ok)| *ok)
            .collect();
        assert_eq!(winners.len(), 1);
        assert_eq!(std::fs::read(dst).unwrap(), [winners[0].0]);
    }
}
