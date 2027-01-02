//! The Linux filesystem-type detection used by the writeback paths.

#[cfg(target_os = "linux")]
pub mod fs_type;
