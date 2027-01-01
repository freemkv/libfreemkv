//! Where the mapfile of an output goes, the null device included.

use super::Disc;

// Mapfile path for a regular output file: appends `.mapfile` to the output
// path. For `/dev/null` (benchmark) output use `Disc::mapfile_for` instead.
pub(crate) fn mapfile_path_for(iso_path: &std::path::Path) -> std::path::PathBuf {
    let mut s = iso_path.as_os_str().to_os_string();
    s.push(".mapfile");
    std::path::PathBuf::from(s)
}

// Disc-authored names can be arbitrarily long; the sanitised name stays well under NAME_MAX.
const NULL_MAPFILE_NAME_MAX_CHARS: usize = 128;

impl Disc {
    /// Path to the mapfile for a given output path.
    ///
    /// For the null device ([`crate::io::null_device`]), returns
    /// `{dir}/{volume_id_or_title}-{id}.mapfile`, where `{dir}` is a directory this process
    /// created under the temp dir (owner-only on Unix, unpredictable name, stable for the
    /// process) and `id` differs between discs. For regular files, returns `{path}.mapfile`.
    /// The caller removes that directory and mapfile, and makes the directory again (owner-only)
    /// before a later null-device copy: the path does not change.
    pub fn mapfile_for(&self, path: &std::path::Path) -> std::path::PathBuf {
        if crate::io::is_null_device(path) {
            let name: String = self
                .meta_title
                .as_deref()
                .unwrap_or(&self.volume_id)
                .chars()
                .take(NULL_MAPFILE_NAME_MAX_CHARS)
                .map(|c| {
                    if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                        c
                    } else {
                        '_'
                    }
                })
                .collect();
            null_mapfile_dir().join(format!("{name}-{:016x}.mapfile", self.null_mapfile_id()))
        } else {
            mapfile_path_for(path)
        }
    }

    // Tells discs apart whose sanitised names are equal. The suffix it gives also keeps the
    // name off Windows' reserved device names (`CON.mapfile` is the console).
    fn null_mapfile_id(&self) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut h = std::hash::DefaultHasher::new();
        self.volume_id.hash(&mut h);
        self.meta_title.hash(&mut h);
        self.capacity_sectors.hash(&mut h);
        self.intrinsic_id().hash(&mut h);
        h.finish()
    }
}

// Private per-process dir for `/dev/null` mapfiles. Created fresh (never
// reused) so another user cannot pre-create, plant or symlink the path.
fn null_mapfile_dir() -> std::path::PathBuf {
    static DIR: std::sync::Mutex<Option<std::path::PathBuf>> = std::sync::Mutex::new(None);
    let mut dir = DIR
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(d) = dir.as_ref() {
        return d.clone();
    }
    let mut last = std::path::PathBuf::new();
    for _ in 0..8 {
        last = std::env::temp_dir().join(format!(
            "freemkv-{}-{:016x}",
            std::process::id(),
            random_u64()
        ));
        match create_private_dir(&last) {
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            _ => break,
        }
    }
    // Remembered even if not created, so every call agrees; a mapfile
    // under a dir that failed to create then fails to open.
    *dir = Some(last.clone());
    last
}

fn create_private_dir(path: &std::path::Path) -> std::io::Result<()> {
    #[cfg(unix)]
    let b = {
        let mut b = std::fs::DirBuilder::new();
        std::os::unix::fs::DirBuilderExt::mode(&mut b, 0o700);
        b
    };
    #[cfg(not(unix))]
    let b = std::fs::DirBuilder::new();
    b.create(path)
}

// OS-seeded, per-call random value from std's SipHash keys.
fn random_u64() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos()),
    );
    h.finish()
}
