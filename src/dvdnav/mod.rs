//! DVD-Video navigation: a read-only resolver for the **main title** that the disc's First-Play
//! commands start (issue #40). [`resolve_main_title`] runs those commands, which must reach a
//! title by themselves: a disc that opens in a menu gives no answer, as menus and their buttons
//! are not followed. The cell the title starts at is not resolved: see [`resolve_feature_start`].
//!
//! Contents: [`vmcmd`] (VM command decoder), [`nav`] (First-Play executor).

pub(crate) mod nav;
pub(crate) mod vmcmd;

pub(crate) use nav::resolve_main_title;

use crate::sector::SectorSource;

/// Parked seam for resolving the feature title's **start cell** (0-based, in the title PGC's cell
/// list) by navigation. Always `None`, so the caller uses the structural leading-cell filter
/// (`DvdTitle::feature_start_cell`). `vtsn` and `vts_ttn` only name the title in the log.
pub(crate) fn resolve_feature_start(
    reader: &mut dyn SectorSource,
    udf: &crate::udf::UdfFs,
    vtsn: u16,
    vts_ttn: u16,
) -> Option<usize> {
    // PARKED stub (issue #40, `USE_NAV_RESOLVER=false`) — intentionally always returns `None`;
    // do not delete. `reader`/`udf` are unused seam inputs.
    let _ = (reader, udf);
    tracing::trace!(
        target: "freemkv::dvdnav",
        vtsn,
        vts_ttn,
        "nav start-cell resolver: unresolved — caller falls back to leading-cell filter"
    );
    None
}
