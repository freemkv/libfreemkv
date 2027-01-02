//! What the label parsers make of a disc, for tests and tools.

use super::{Confidence, ReadBudget, StreamLabel, dir_files, jar, jar_inventory, run_registry};
use crate::mpls::Playlists;
use udf::{SectorRead, UdfFs};

// How a run of the registry went.
pub(super) struct Seen {
    // Every parser whose discriminator matched, in registry order.
    pub detected: Vec<&'static str>,
    // The parser whose labels were taken.
    pub selected: Option<(&'static str, Confidence)>,
    // How many of the labels the MPLS floor added.
    pub gap_fill_added: usize,
}

/// Says which parsers matched and which one was taken, with its labels and the files under
/// `/BDMV/JAR/*/` that they looked at. For tools that compare the parsers over many discs: it runs
/// them as [`apply`](super::apply) does.
pub fn analyze(reader: &mut dyn SectorRead, udf: &UdfFs) -> LabelAnalysis {
    jar::with_jar_cache(|| analyze_cached(reader, udf))
}

fn analyze_cached(reader: &mut dyn SectorRead, udf: &UdfFs) -> LabelAnalysis {
    let inventory = jar_inventory(udf);
    let run = run_registry(reader, udf, &Playlists::default());

    let chapter_summary = collect_chapter_summary(reader, udf);

    LabelAnalysis {
        parser: run.seen.selected.map(|(name, _)| name),
        parsers_detected: run.seen.detected,
        confidence: run.seen.selected.map(|(_, confidence)| confidence),
        jar_inventory: inventory,
        labels: run.labels,
        gap_fill_added: run.seen.gap_fill_added,
        chapter_summary,
    }
}

// Scan /BDMV/PLAYLIST/*.mpls for a chapter-count + duration row per playlist, sorted by
// filename. Unparseable/markless entries silently dropped.
pub(super) fn collect_chapter_summary(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
) -> Vec<ChapterSummary> {
    let mut files: Vec<_> = dir_files(udf, "/BDMV/PLAYLIST", ".mpls").collect();
    files.sort_by(|a, b| a.name.cmp(&b.name));

    let mut out: Vec<ChapterSummary> = Vec::new();
    let mut budget = ReadBudget::new();
    for entry in files {
        let Some(data) = budget.read(reader, udf, entry) else {
            break;
        };
        let Ok(playlist) = data.and_then(|d| crate::mpls::parse(&d)) else {
            continue;
        };
        let chapter_count = playlist
            .marks
            .iter()
            .filter(|m| m.is_chapter_mark())
            .count();
        if chapter_count == 0 {
            continue;
        }
        // Not sample-accurate, just enough to identify "the long one" (main movie).
        let duration_secs = playlist.duration_ticks() as f64 / crate::mpls::MPLS_TICKS_PER_SEC;
        out.push(ChapterSummary {
            playlist: entry.name.clone(),
            chapter_count,
            duration_secs,
        });
    }
    out
}

/// Result of [`analyze`].
#[derive(Debug, Clone)]
pub struct LabelAnalysis {
    /// Which parser was SELECTED — the one whose `ParseResult` had
    /// the highest confidence among non-empty results (array order
    /// tiebreaker). `None` means either no parser recognized the
    /// disc, OR every parser that recognized it returned no labels.
    /// Use `parsers_detected` to disambiguate.
    pub parser: Option<&'static str>,
    /// Confidence of the selected parser, `None` if no parser was
    /// selected.
    pub confidence: Option<Confidence>,
    /// Every parser whose discriminator matched, in registry order.
    /// Distinguishes "we recognized this disc but couldn't extract
    /// labels" from "we don't recognize this disc at all" — the
    /// former points at a parser bug or a truncated capture, the
    /// latter points at a missing parser.
    pub parsers_detected: Vec<&'static str>,
    /// Filenames found under any `/BDMV/JAR/*/` subdirectory, deduped
    /// and sorted. Helps spot unknown authoring formats when no
    /// parser detected.
    pub jar_inventory: Vec<String>,
    /// Raw labels emitted by the selected parser (empty if `parser`
    /// is `None`).
    pub labels: Vec<StreamLabel>,
    /// Number of MPLS-derived floor labels merged on top of the framework parser's output: one
    /// per `(clip, PID)` a playlist lists and no framework label names by its `stream_id`. A
    /// label that names only an STN slot names no stream, so its stream is counted too. 0 when
    /// MPLS itself was the chosen parser or gave nothing.
    pub gap_fill_added: usize,
    /// Per-playlist chapter summary rows ([`ChapterSummary`]): playlist filename,
    /// chapter count, duration in seconds.
    /// Sourced from MPLS PlaylistMark entries with `mark_type == 1`
    /// (chapter entries). Ordered by playlist filename. Empty if no
    /// MPLS files have parseable marks, or the disc isn't Blu-ray.
    pub chapter_summary: Vec<ChapterSummary>,
}

/// One row of the per-playlist chapter summary in `LabelAnalysis`.
#[derive(Debug, Clone)]
pub struct ChapterSummary {
    pub playlist: String,
    pub chapter_count: usize,
    pub duration_secs: f64,
}
