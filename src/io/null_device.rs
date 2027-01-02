//! The platform's null device, where a whole-disc copy to `null://` writes.

use std::path::Path;

/// The platform's null device: the path a whole-disc copy to `null://` writes to, so the
/// copy runs (and its mapfile records the read) with nothing kept. `/dev/null` on Unix,
/// `NUL` on Windows.
pub fn null_device() -> &'static Path {
    if cfg!(windows) {
        Path::new("NUL")
    } else {
        Path::new("/dev/null")
    }
}

/// Whether `path` is the platform's null device (see [`null_device`]).
pub fn is_null_device(path: &Path) -> bool {
    path == null_device()
        || path.as_os_str() == "/dev/null"
        || (cfg!(windows) && path.as_os_str().eq_ignore_ascii_case("NUL"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_null_device_is_recognised() {
        assert!(is_null_device(null_device()));
        assert!(is_null_device(Path::new("/dev/null")));
        assert!(!is_null_device(Path::new("/tmp/x.iso")));
    }

    #[cfg(windows)]
    #[test]
    fn the_null_device_ignores_case() {
        assert!(is_null_device(Path::new("nul")));
    }
}
