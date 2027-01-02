//! Diagnostic lines of the DVD scan, one per row, for a log that explains a disc.
//!
//! They go to the `tracing` target `freemkv::diag`, on which freemkv collects them, and start with
//! `tag=`.

use crate::Resolution;
use crate::ifo::{CellCategory, DvdAudioAttr, DvdCell, DvdTitle, DvdTitleSet};

const DIAG: &str = "freemkv::diag";

/// Compact name for a [`Resolution`] with the interlace marker preserved.
pub fn res_str(r: Resolution) -> &'static str {
    match r {
        Resolution::R480i => "480i",
        Resolution::R480p => "480p",
        Resolution::R576i => "576i",
        Resolution::R576p => "576p",
        Resolution::R720p => "720p",
        Resolution::R1080i => "1080i",
        Resolution::R1080p => "1080p",
        Resolution::R2160p => "2160p",
        Resolution::R4320p => "4320p",
        Resolution::Unknown => "res?",
    }
}

/// One formatted cell row for the DVD per-PGC cell table. Returned as a
/// string so it can be unit-tested without a logger.
///
/// Columns: `idx`, raw category (`cat=0xNN`) + decoded fields, first/last
/// sector, duration, and the keep/drop verdict the DVD lowering reaches.
pub(crate) fn dvd_cell_row(idx: usize, cell: &DvdCell, dropped: bool) -> String {
    let c = CellCategory::decode(cell.category);
    // Why a cell is in or out: a dropped one is another angle's piece of a block.
    let verdict = if dropped {
        "DROP(secondary-block-piece)"
    } else if c.is_secondary_block_piece() {
        // Every cell of the feature is a secondary piece, so none is dropped.
        "keep(feature-body)"
    } else {
        "keep(plain-feature)"
    };
    format!(
        "tag=dvd.cell idx={idx} cat=0x{:02X} block_mode={} block_type={} \
seamless={} ilv={} stc={} angle={} plain={} first={} last={} dur={:.1}s {}",
        cell.category,
        c.block_mode,
        c.block_type,
        c.seamless_play as u8,
        c.interleaved as u8,
        c.stc_discontinuity as u8,
        c.seamless_angle as u8,
        c.is_plain_feature() as u8,
        cell.first_sector,
        cell.last_sector,
        cell.duration_secs,
        verdict,
    )
}

/// Emit the per-PGC cell table for one DVD title during the IFO scan.
///
/// `vts`/`title` identify the row group; `title` is the `DvdTitle` whose
/// cells (and bug-4 leading-cell verdict) are dumped. Called from
/// `scan_dvd_titles`, as a [`DiscTitle`](crate::DiscTitle) has no cells.
pub(crate) fn dump_dvd_cells(vts: u8, title_num: u16, title: &DvdTitle) {
    if !tracing::enabled!(target: DIAG, tracing::Level::DEBUG) {
        return;
    }
    let feature_start = title.feature_start_cell();
    tracing::debug!(
        target: DIAG,
        "tag=dvd.pgc vts={vts} title={title_num} cells={} chapters={} \
    dur={:.1}s feature_start_cell={feature_start}",
        title.cells.len(),
        title.chapters,
        title.duration_secs,
    );
    // The lowering's rule (dvd.rs): other angles are skipped once a primary cell exists.
    let secondary = |c: &DvdCell| CellCategory::decode(c.category).is_secondary_block_piece();
    let start = feature_start.min(title.cells.len());
    let skip = title.cells[start..].iter().any(|c| !secondary(c));
    for (i, cell) in title.cells.iter().enumerate() {
        let dropped = i < start || (skip && secondary(cell));
        tracing::debug!(target: DIAG, "{}", dvd_cell_row(i, cell, dropped));
    }
    // Chapter/PTT map (program → cumulative start time).
    for (i, &t) in title.chapter_times.iter().enumerate() {
        tracing::debug!(
            target: DIAG,
            "tag=dvd.chap vts={vts} title={title_num} ch={} time={:.1}s",
            i + 1,
            t,
        );
    }
}

/// Emit the decoded IFO `video_attr` / `audio_attr` values for one DVD title set. The raw
/// bytes are not kept by the parser, so they are not shown. Called from the IFO scan with the
/// still-parsed `DvdTitleSet` view.
pub(crate) fn dump_dvd_attrs(ts: &DvdTitleSet) {
    if !tracing::enabled!(target: DIAG, tracing::Level::DEBUG) {
        return;
    }
    tracing::debug!(
        target: DIAG,
        "tag=dvd.vobs vts={} vob_start_sector={}",
        ts.vts_number,
        ts.vob_start_sector,
    );
    let v = &ts.video;
    tracing::debug!(
        target: DIAG,
        "tag=dvd.vattr vts={} codec={:?} res={} aspect={:?} std={:?}",
        ts.vts_number,
        v.codec,
        res_str(v.resolution),
        v.aspect,
        v.standard,
    );
    for (i, a) in ts.audio_streams.iter().enumerate() {
        tracing::debug!(
            target: DIAG,
            "tag=dvd.aattr vts={} idx={i} codec={:?} ch={} sr={}Hz lang={:?} mpeg_ext={}",
            ts.vts_number,
            a.codec,
            a.channels,
            a.sample_rate,
            a.language,
            a.mpeg_ext,
        );
    }
    for (i, s) in ts.subtitle_streams.iter().enumerate() {
        tracing::debug!(
            target: DIAG,
            "tag=dvd.sattr vts={} idx={i} lang={:?}",
            ts.vts_number,
            s.language,
        );
    }
}

/// A title whose PGC control table (`ast`/`spst`) marks none of its `declared` streams present,
/// so a disc that loses every audio or subtitle track to sloppy authoring is traceable.
pub fn dvd_ctl_none_present(kind: &str, vts: u8, title: u16, declared: usize, outcome: &str) {
    tracing::debug!(
        target: DIAG,
        "tag=dvd.{kind}ctl vts={vts} title={title} declared={declared} present=0 -> {outcome}",
    );
}

/// A logical stream dropped because an earlier one already routes to the same physical id
/// (`id`: the VobSub sub-id, or the audio routing PID).
pub fn dvd_ctl_duplicate(kind: &str, vts: u8, title: u16, id: u16, kept: &str, dropped: &str) {
    tracing::debug!(
        target: DIAG,
        "tag=dvd.{kind}ctl vts={vts} title={title} id=0x{id:02X} kept={kept:?} dropped={dropped:?} (duplicate physical id)",
    );
}

/// Where one title routes a declared audio stream: its raw AST_CTL entry and the PID it
/// muxes from, or `absent` when the PGC does not play it.
pub(crate) fn dvd_audio_route(
    vts: u8,
    title: u16,
    idx: usize,
    a: &DvdAudioAttr,
    ctl: u16,
    pid: Option<u16>,
) {
    let route = pid.map_or("absent".to_string(), |p| format!("pid=0x{p:04X}"));
    tracing::debug!(
        target: DIAG,
        "tag=dvd.aroute vts={vts} title={title} idx={idx} codec={:?} lang={:?} ast=0x{ctl:04X} {route}",
        a.codec,
        a.language,
    );
}

#[cfg(test)]
#[path = "diag_tests.rs"]
mod tests;
