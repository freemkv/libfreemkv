//! What a DVD plays when it is put in a player: the title that its First-Play commands start (issue
//! #40). They must reach a title by themselves, as menus and their buttons are not followed.

pub mod command;
mod nav;

pub use nav::{FirstPlay, first_play};

// Places in VIDEO_TS.IFO (the VMG). The crate `titles` reads the same tables.

/// The first 12 bytes of `VIDEO_TS.IFO`.
pub const VMG_MAGIC: &[u8; 12] = b"DVDVIDEO-VMG";
/// Where the sector of the title table TT_SRPT is, counted from the start of the file (u32).
pub const VMG_TT_SRPT_PTR: usize = 0xC4;
/// The shortest file with a title table: to the end of that pointer.
pub const VMG_MIN_LEN: usize = VMG_TT_SRPT_PTR + 4;
/// The most titles a DVD has. The count on the disc is an untrusted u16: without this cap a
/// crafted file could declare 65535.
pub const MAX_TT_SRPT_TITLES: usize = 99;
/// TT_SRPT starts with this many bytes, its count first.
pub const TT_SRPT_HEADER_LEN: usize = 8;
/// Then one entry of this size for each title.
pub const TT_SRPT_ENTRY_LEN: usize = 12;
/// Where an entry has the number of its title set.
pub const TT_SRPT_VTSN: usize = 6;
/// Where an entry has the number of the title in that set.
pub const TT_SRPT_VTS_TTN: usize = 7;
/// Where a program chain (PGC) has the offset of its command table (u16).
pub const PGC_CMD_TBL_PTR: usize = 0xE4;
