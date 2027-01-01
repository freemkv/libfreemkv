//! CLPI vs MPLS cross-validation diagnostic.
//!
//! Walks per-clip CLPI program info and per-playlist MPLS STN tables, keys streams by
//! `(clip, PID)` — a PID is only unique within one clip — keeping the first
//! `(coding_type, language)` seen per source, then classifies each key as CLPI-only,
//! MPLS-only, Match, or Divergent.
//!
//! A playlist's streams are its primary PlayItem's STN table plus the PIDs only other
//! PlayItems list, each compared with the clip that carries it. Only a primary clip whose
//! STN kept a stream is audited in full; any other clip gets rows for the PIDs it added and
//! no others (CLPI-only means a real orphan PID, not "never compared"). A PID that a later
//! PlayItem's own STN table may list gets no CLPI-only row. A clip whose CLPI cannot be read
//! gets no rows.
//!
//! [`audit`] returns [`ClpiVsMplsAudit`]; diagnostic only, not used by
//! label selection.

use crate::sector::SectorSource;
use crate::udf::UdfFs;
use std::collections::{BTreeMap, BTreeSet};

/// One row in the audit: a stream PID that's known to one source or
/// both, with the fields each source reported.
#[derive(Debug, Clone)]
pub struct ClpiVsMplsRow {
    /// Clip id (e.g. "00001") the PID belongs to.
    pub clip: String,
    pub pid: u16,
    pub clpi_coding_type: Option<u8>,
    pub clpi_language: Option<String>,
    pub mpls_coding_type: Option<u8>,
    pub mpls_language: Option<String>,
}

impl ClpiVsMplsRow {
    /// Classification rules:
    /// - one coding_type present, the other missing → `ClpiOnly` /
    ///   `MplsOnly`
    /// - both coding_types present, fields differ → `Divergent`
    /// - both coding_types present and identical → `Match`
    /// - both coding_types missing (`audit` never builds this, but a
    ///   caller can construct such a row) → compare the language fields:
    ///   `Divergent` if they differ, else `Match`
    pub fn class(&self) -> ClpiVsMplsClass {
        match (
            self.clpi_coding_type.is_some(),
            self.mpls_coding_type.is_some(),
        ) {
            (true, false) => ClpiVsMplsClass::ClpiOnly,
            (false, true) => ClpiVsMplsClass::MplsOnly,
            (true, true) => {
                let coding_match = self.clpi_coding_type == self.mpls_coding_type;
                let lang_match = self.clpi_language == self.mpls_language;
                if coding_match && lang_match {
                    ClpiVsMplsClass::Match
                } else {
                    ClpiVsMplsClass::Divergent
                }
            }
            (false, false) => {
                if self.clpi_language == self.mpls_language {
                    ClpiVsMplsClass::Match
                } else {
                    ClpiVsMplsClass::Divergent
                }
            }
        }
    }
}

/// Classification of one (PID) row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClpiVsMplsClass {
    /// PID seen in CLPI ProgramInfo but no MPLS STN table references
    /// it. Orphan on disc.
    ClpiOnly,
    /// PID seen in MPLS STN table but no CLPI ProgramInfo includes it: the disc has no `.clpi`
    /// for that clip, its `.clpi` leaves the stream out, or one of our parsers has a bug.
    MplsOnly,
    /// Both sources see this PID with the same coding_type + language.
    Match,
    /// Both sources see this PID but disagree on coding_type or language.
    /// MPLS wins for label rendering (playlist-authoritative view); CLPI
    /// is the per-clip ground truth.
    Divergent,
}

/// Full audit report.
#[derive(Debug, Clone, Default)]
pub struct ClpiVsMplsAudit {
    pub rows: Vec<ClpiVsMplsRow>,
}

impl ClpiVsMplsAudit {
    /// Count rows by class, returned in the fixed order
    /// `(clpi_only, mpls_only, matches, divergent)` matching the
    /// [`ClpiVsMplsClass`] variants.
    pub fn class_counts(&self) -> (usize, usize, usize, usize) {
        let mut clpi_only = 0;
        let mut mpls_only = 0;
        let mut matches = 0;
        let mut divergent = 0;
        for r in &self.rows {
            match r.class() {
                ClpiVsMplsClass::ClpiOnly => clpi_only += 1,
                ClpiVsMplsClass::MplsOnly => mpls_only += 1,
                ClpiVsMplsClass::Match => matches += 1,
                ClpiVsMplsClass::Divergent => divergent += 1,
            }
        }
        (clpi_only, mpls_only, matches, divergent)
    }
}

// Cap on the entries one side keeps: far above any real disc, it bounds a crafted one.
const MAX_AUDIT_ENTRIES: usize = 262_144;
// Cap on the (clip, PID) pairs walked over all playlists: crafted ones can repeat the same pairs.
const MAX_AUDIT_PAIRS: usize = 1 << 24;

// One side of the audit: the first (coding type, language) seen per (clip, PID).
#[derive(Default)]
struct Side {
    by_key: BTreeMap<(String, u16), (u8, String)>,
    // The cap was hit: a key missing here may have been dropped.
    cut: bool,
}

impl Side {
    fn add(&mut self, clip: &str, pid: u16, coding_type: u8, language: &str) {
        let key = (clip.to_string(), pid);
        if self.by_key.contains_key(&key) {
            return;
        }
        if self.by_key.len() >= MAX_AUDIT_ENTRIES {
            if !self.cut {
                tracing::warn!(
                    cap = MAX_AUDIT_ENTRIES,
                    "clpi audit: too many streams, the rest are not compared"
                );
            }
            self.cut = true;
            return;
        }
        self.by_key.insert(key, (coding_type, language.to_string()));
    }
}

/// Walk `/BDMV/CLIPINF/*.clpi` and `/BDMV/PLAYLIST/*.mpls`, build a `(clip, PID)`-keyed table
/// of (CLPI fields, MPLS fields), return the merged view. A file that cannot be read or parsed
/// is logged; a clip whose own `.clpi` is damaged gets no rows, because nothing was compared.
/// A clip with no `.clpi` at all still shows as MPLS-only, unless the folder's list is damaged.
/// When a playlist cannot be read whole, or may be missing from a damaged list, no CLPI-only row
/// is reported: it may name the stream.
pub fn audit(reader: &mut dyn SectorSource, udf: &UdfFs) -> ClpiVsMplsAudit {
    audit_within(reader, udf, MAX_AUDIT_ENTRIES)
}

// `audit`, keeping at most `cap` repeated streams and `cap` later clips.
fn audit_within(reader: &mut dyn SectorSource, udf: &UdfFs, cap: usize) -> ClpiVsMplsAudit {
    // MPLS first: each stream under the clip whose STN table lists it.
    let mut mpls = Side::default();
    let mut covered: BTreeSet<String> = BTreeSet::new();
    // A playlist was not read whole, or may be missing from the folder's list.
    let mut lost = list_cut(udf, "/BDMV/PLAYLIST");
    // Streams a play item may list although the merged table does not show it: a repeated PID
    // is kept for one clip only, and a second primary video is not kept at all.
    let mut repeated: BTreeSet<(String, u16)> = BTreeSet::new();
    let mut later: BTreeSet<String> = BTreeSet::new();
    let mut walked = 0usize;
    for_each_dir_file(
        reader,
        udf,
        "/BDMV/PLAYLIST",
        ".mpls",
        |_| true,
        |name, data| {
            let Some(pl) = data.and_then(|d| crate::mpls::parse(&d).ok()) else {
                tracing::warn!(file = ?name, "clpi audit: playlist cannot be read, not compared");
                lost = true;
                return;
            };
            lost |= pl.truncated;
            let primary = pl.primary_clip_id();
            let mut primary_listed = false;
            for (i, s) in pl.streams.iter().enumerate().filter(|(_, s)| s.pid != 0) {
                let Some(clip_id) = pl.stream_clip_id(i) else {
                    continue;
                };
                primary_listed |= Some(clip_id) == primary;
                mpls.add(clip_id, s.pid, s.coding_type, &s.language);
            }
            // A primary clip is covered only if its STN kept a stream to compare.
            if let Some(clip_id) = primary.filter(|_| primary_listed) {
                covered.insert(clip_id.to_string());
            }
            // A stream another item put in the primary table's own place: that table's
            // picture-in-picture subtitle gave way to it. One added after the table says nothing
            // about the primary clip.
            if let Some(clip) = primary {
                for (i, s) in pl.streams.iter().enumerate().take(pl.primary_len) {
                    if s.pid != 0
                        && s.coding_type == crate::consts::coding_type::PG
                        && pl.stream_clip_id(i) != Some(clip)
                        && repeated.len() < cap
                    {
                        repeated.insert((clip.to_string(), s.pid));
                    }
                }
            }
            // No CLPI-only row will be reported: what follows only decides those.
            if mpls.cut || lost {
                return;
            }
            let clips: BTreeSet<&str> = pl
                .play_items
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != pl.primary_play_item)
                .map(|(_, item)| item.clip_id.as_str())
                .collect();
            let mut full = false;
            for clip in clips {
                for s in pl.streams.iter().filter(|s| s.pid != 0) {
                    walked += 1;
                    full = repeated.len() >= cap || walked > MAX_AUDIT_PAIRS;
                    if full {
                        break;
                    }
                    repeated.insert((clip.to_string(), s.pid));
                }
                full |= later.len() >= cap && !later.contains(clip);
                if full {
                    tracing::warn!("clpi audit: too many play items, orphans are not reported");
                    // As for a full table: a key missing from it proves nothing.
                    mpls.cut = true;
                    return;
                }
                later.insert(clip.to_string());
            }
        },
    );

    // CLPI: the clip id is the file stem. Only clips a playlist names are kept.
    let mut named: BTreeSet<&str> = covered.iter().map(String::as_str).collect();
    named.extend(mpls.by_key.keys().map(|k| k.0.as_str()));
    let mut clpi = Side::default();
    let mut unread: BTreeSet<String> = BTreeSet::new();
    let needed = |name: &str| named.contains(&name[..name.len() - ".clpi".len()]);
    let mut listed: BTreeSet<String> = BTreeSet::new();
    for_each_dir_file(
        reader,
        udf,
        "/BDMV/CLIPINF",
        ".clpi",
        needed,
        |name, data| {
            let clip_id = &name[..name.len() - ".clpi".len()];
            listed.insert(clip_id.to_string());
            let Some(clip) = data.and_then(|d| crate::clpi::parse(&d).ok()) else {
                tracing::warn!(file = ?name, "clpi audit: clip info cannot be read, its clip is not compared");
                unread.insert(clip_id.to_string());
                return;
            };
            for s in clip.streams {
                // PID 0 means "no PID in stream entry". `mpls::parse` drops interactive
                // graphics, so there is nothing to compare them with.
                if s.pid != 0 && s.coding_type != crate::consts::coding_type::IG {
                    clpi.add(clip_id, s.pid, s.coding_type, &s.language);
                }
            }
        },
    );

    // A clip whose file a damaged list may hide was not compared.
    if list_cut(udf, "/BDMV/CLIPINF") {
        unread.extend(
            named
                .iter()
                .filter(|c| !listed.contains(**c))
                .map(|c| c.to_string()),
        );
    }

    let may_be_listed = |k: &(String, u16)| {
        use crate::consts::coding_type as c;
        let video = |coding: u8| {
            matches!(
                coding,
                c::MPEG2_VIDEO | c::H264 | c::H264_MVC | c::HEVC | c::VC1
            )
        };
        repeated.contains(k)
            || (later.contains(&k.0)
                && clpi.by_key.get(k).is_some_and(|(coding, _)| video(*coding)))
    };

    // Merge views over auditable clips (those a primary STN describes).
    let mut keys: BTreeSet<&(String, u16)> = clpi
        .by_key
        .keys()
        .filter(|k| covered.contains(&k.0))
        .collect();
    keys.extend(mpls.by_key.keys());
    let rows = keys
        .into_iter()
        .filter(|k| !unread.contains(&k.0))
        // A side that was cut, or a playlist that was not read whole, cannot show that the
        // other side's key is missing from it.
        .filter(|k| !(mpls.cut || lost) || mpls.by_key.contains_key(*k))
        .filter(|k| mpls.by_key.contains_key(*k) || !may_be_listed(k))
        .filter(|k| !clpi.cut || clpi.by_key.contains_key(*k))
        .map(|key| {
            let clpi = clpi.by_key.get(key);
            let mpls = mpls.by_key.get(key);
            ClpiVsMplsRow {
                clip: key.0.clone(),
                pid: key.1,
                clpi_coding_type: clpi.map(|(c, _)| *c),
                clpi_language: clpi.map(|(_, l)| l.clone()),
                mpls_coding_type: mpls.map(|(c, _)| *c),
                mpls_language: mpls.map(|(_, l)| l.clone()),
            }
        })
        .collect();

    ClpiVsMplsAudit { rows }
}

// Whether files of `dir` may be missing from the tree: its own list is cut short, or it is not
// listed and the list of `/BDMV` is.
pub(super) fn list_cut(udf: &UdfFs, dir: &str) -> bool {
    let cut = udf
        .find_dir(dir)
        .or_else(|| udf.find_dir("/BDMV"))
        .is_some_and(|d| udf.cut_short(d).is_some());
    if cut {
        tracing::warn!(
            dir,
            "a folder's list is damaged; the files it may hide are not accounted for"
        );
    }
    cut
}

// Calls `f(file name, bytes)` for every `*<ext>` file directly under `dir` whose name `want`
// accepts, `None` when it cannot be read. A refused file is not read. One file is held at a time.
fn for_each_dir_file(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    dir: &str,
    ext: &str,
    want: impl Fn(&str) -> bool,
    mut f: impl FnMut(&str, Option<Vec<u8>>),
) {
    let Some(d) = udf.find_dir(dir) else {
        return;
    };
    let mut budget = super::ReadBudget::new();
    for e in d
        .entries
        .iter()
        .filter(|e| !e.is_dir && e.name.to_ascii_lowercase().ends_with(ext) && want(&e.name))
    {
        // Past the budget the rest still count as files that were not read.
        f(&e.name, budget.read(reader, udf, e).and_then(Result::ok));
    }
}

#[cfg(test)]
#[path = "clpi_audit_tests.rs"]
mod tests;
