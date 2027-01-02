//! Messages, only when AACS_DEBUG_MASK or BD_DEBUG_MASK asks for them. They name no key and no
//! number of a disc.

use std::fmt;
use std::fs::File;
use std::io::{self, Write};
use std::sync::OnceLock;

// Bits of the mask, as libaacs has them.
const INFO: u32 = 0x0008;
const ERROR: u32 = 0x0800;

struct Log {
    mask: u32,
    file: Option<File>,
}

pub fn error(what: fmt::Arguments) {
    print(ERROR, what);
}

pub fn info(what: fmt::Arguments) {
    print(INFO, what);
}

fn print(kind: u32, what: fmt::Arguments) {
    static LOG: OnceLock<Log> = OnceLock::new();
    let log = LOG.get_or_init(|| {
        let var = |name| std::env::var_os(name);
        let mask = var("AACS_DEBUG_MASK").or_else(|| var("BD_DEBUG_MASK"));
        let mask = mask.map_or(0, |mask| mask_of(&mask.to_string_lossy()));
        let file = var("AACS_DEBUG_FILE").filter(|_| mask != 0);
        Log {
            mask,
            file: file.and_then(|path| File::create(path).ok()),
        }
    });
    if log.mask & kind == 0 {
        return;
    }
    let line = format!("libaacs: {what}\n");
    // Nobody can be told that a message was lost.
    let _ = match &log.file {
        Some(file) => (&*file).write_all(line.as_bytes()),
        None => io::stderr().write_all(line.as_bytes()),
    };
}

// A number as in C: 0x for hexadecimal, 0 for octal. 0 for anything else.
fn mask_of(text: &str) -> u32 {
    let text = text.trim();
    let number = match text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
        Some(digits) => u32::from_str_radix(digits, 16),
        None if text.starts_with('0') => u32::from_str_radix(text, 8),
        None => text.parse::<i32>().map(i32::cast_unsigned),
    };
    number.unwrap_or(0)
}

#[cfg(test)]
#[test]
fn the_mask_is_a_number_of_c() {
    let of = [
        ("0x808", 0x808),
        ("8", 8),
        ("010", 8),
        ("0", 0),
        ("-1", u32::MAX),
        ("x", 0),
    ];
    for (text, mask) in of {
        assert_eq!(mask_of(text), mask, "{text}");
    }
}
