//! Systems without these hints. Windows takes one only when a file is opened, and as a flag that
//! `File::open` does not set.

use std::fs::File;

pub(crate) fn hint_sequential(_file: &File) {}

pub(crate) fn drop_window(_file: &File, _start: u64, _len: u64) {}

pub(crate) fn prefetch(_file: &File, _offset: u64, _len: u64) {}
