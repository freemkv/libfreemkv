//! DVD-Video navigation: a read-only resolver for the **main title** that the disc's First-Play
//! commands start (issue #40). [`resolve_main_title`] runs those commands, which must reach a
//! title by themselves: a disc that opens in a menu gives no answer, as menus and their buttons
//! are not followed.
//!
//! Contents: [`vmcmd`] (VM command decoder), [`nav`] (First-Play executor).

pub mod nav;
pub(crate) mod vmcmd;

pub use nav::resolve_main_title;
