//! Messages, which go to the program's function, a file or stderr.

use std::ffi::{CString, c_char, c_int, c_void};
use std::fmt;
use std::fs::File;
use std::io::{self, Write};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

pub const NONE: c_int = 0;
pub const ERROR: c_int = 1;
pub const INFO: c_int = 2;
pub const TRACE: c_int = 3;

/// The program's function: `int (*logger)(void *ctx, const char *fmt, ...)`.
pub type Logger = unsafe extern "C" fn(*mut c_void, *const c_char, ...) -> c_int;

pub struct Log {
    level: AtomicI32,
    sink: Mutex<Sink>,
}

#[derive(Clone)]
enum Sink {
    Stderr,
    File(Arc<File>),
    Program(Logger, Ctx),
}

#[derive(Clone)]
struct Ctx(*mut c_void);

// SAFETY: the library never looks behind the pointer, it only gives it back to the program's own
// function, which the header says may be called from every thread that reads.
unsafe impl Send for Ctx {}

impl Log {
    /// As UDFREAD_LOG, UDFREAD_TRACE and UDFREAD_LOG_FILE say; without them errors go to stderr.
    pub fn from_env() -> Self {
        let set = |name| std::env::var_os(name).is_some();
        let level = match (set("UDFREAD_TRACE"), set("UDFREAD_LOG")) {
            (true, _) => TRACE,
            (false, true) => INFO,
            (false, false) => ERROR,
        };
        let file = std::env::var_os("UDFREAD_LOG_FILE").and_then(|path| File::create(path).ok());
        Log {
            level: AtomicI32::new(level),
            sink: Mutex::new(file.map_or(Sink::Stderr, |f| Sink::File(Arc::new(f)))),
        }
    }

    /// Sends the messages to the program, or to stderr without a function.
    pub fn send_to(&self, logger: Option<Logger>, ctx: *mut c_void) {
        let sink = logger.map_or(Sink::Stderr, |logger| Sink::Program(logger, Ctx(ctx)));
        *self.sink.lock().unwrap_or_else(PoisonError::into_inner) = sink;
    }

    pub fn set_level(&self, level: c_int) {
        self.level.store(level, Ordering::Relaxed);
    }

    pub fn error(&self, what: fmt::Arguments) {
        self.print(ERROR, "udfread ERROR: ", what);
    }

    pub fn info(&self, what: fmt::Arguments) {
        self.print(INFO, "udfread LOG  : ", what);
    }

    pub fn trace(&self, what: fmt::Arguments) {
        self.print(TRACE, "udfread TRACE: ", what);
    }

    fn print(&self, level: c_int, prefix: &str, what: fmt::Arguments) {
        if self.level.load(Ordering::Relaxed) >= level {
            self.write(&format!("{prefix}{what}\n"));
        }
    }

    /// Writes `line` whatever the level is.
    pub fn write(&self, line: &str) {
        // Not held while the program's function runs, which may call back.
        let sink = self
            .sink
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        // Nobody can be told that a message was lost.
        let _ = match sink {
            Sink::Stderr => io::stderr().write_all(line.as_bytes()),
            Sink::File(file) => (&*file).write_all(line.as_bytes()),
            Sink::Program(logger, ctx) => {
                let line = CString::new(line).unwrap_or_default();
                // SAFETY: the program gave the function and its handle for this, and the format
                // takes the one string that follows.
                unsafe { logger(ctx.0, c"%s".as_ptr(), line.as_ptr()) };
                Ok(())
            }
        };
    }
}
