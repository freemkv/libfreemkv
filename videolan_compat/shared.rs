//! What every layer needs at its border to C. Each takes this file in as a module.

use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;

/// Runs the body of a C function: a panic must not reach the program, which gets `failed`.
pub fn guard<T>(failed: T, body: impl FnOnce() -> T) -> T {
    // The library has a Rust runtime of its own, so the hook is not the program's.
    #[cfg(not(test))]
    {
        static QUIET: std::sync::Once = std::sync::Once::new();
        QUIET.call_once(|| std::panic::set_hook(Box::new(|_| {})));
    }
    catch_unwind(AssertUnwindSafe(body)).unwrap_or(failed)
}

/// A path as a C program gives it: bytes on Unix, UTF-8 on Windows.
pub fn path_of(bytes: &[u8]) -> io::Result<PathBuf> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        Ok(std::ffi::OsStr::from_bytes(bytes).into())
    }
    #[cfg(not(unix))]
    {
        let text = std::str::from_utf8(bytes).map_err(io::Error::other)?;
        Ok(text.into())
    }
}

#[cfg(test)]
#[test]
fn a_panic_becomes_the_error_value() {
    assert_eq!(guard(-1, || panic!("expected by this test")), -1);
}
