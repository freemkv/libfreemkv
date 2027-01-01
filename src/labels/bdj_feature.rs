//! Resolve a feature playlist from BD-J resources when framework parsers have no hint.
//!
//! Embedded XML/properties manifests take precedence. Otherwise, scan autostart
//! Xlet jars for playlist string constants and intersect them with actual playlists.
//! Emit a hint only for one dominant-duration candidate with multiple audio streams;
//! integer constants alone are insufficient evidence. Return `None` on ambiguity
//! (including unreadable evidence or a spent work budget) so the caller can use its
//! chapter-based fallback. Heuristic over application-defined space, not a spec.

use super::class_reader::CpInfo;
use super::{FeaturePlaylistHint, fox, jar, paramount};
use crate::bdnav::bdjo;
use crate::sector::SectorSource;
use crate::udf::UdfFs;
use std::collections::{HashMap, HashSet};

/// A playlist's (duration, primary-audio count) as already scanned by the caller.
pub(crate) struct PlaylistStat {
    pub id: u16,
    pub secs: u64,
    pub audio: usize,
}

// Total bytes the menu-walk may inflate across every jar (both tiers). A hostile
// jar (decompression bomb, overlapping entries) spends it and the walk abstains.
const INFLATE_BUDGET: u64 = 256 * 1024 * 1024;

/// Resolve the disc's feature playlist by walking the BD-J jar space. Returns a
/// hint only when one is unambiguously recoverable; `None` otherwise (defer to
/// the failsafe). `known` supplies stats for playlists the scan already parsed.
pub(crate) fn resolve(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    known: &[PlaylistStat],
) -> Option<FeaturePlaylistHint> {
    resolve_with_budget(reader, udf, known, INFLATE_BUDGET)
}

// Why the single jar pass stopped early.
enum Stop {
    Tier1(FeaturePlaylistHint),
    BudgetSpent,
}

fn resolve_with_budget(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    known: &[PlaylistStat],
    mut budget: u64,
) -> Option<FeaturePlaylistHint> {
    let jar_dir = udf.find_dir("/BDMV/JAR")?;
    let real = real_playlist_ids(udf);
    // AUTOSTART app's jar(s) from the BDJO AMT. Empty → Tier 2 harvests every jar.
    let targets = autostart_jar_ids(reader, udf);

    // One pass: each jar is read once, swept for a Tier-1 manifest, then (when it
    // is a Tier-2 target) harvested for playlist locators.
    let mut candidates = HashSet::new();
    // A cut list may hide the jar that names the feature, or the playlist it names.
    let mut complete = !["/BDMV/JAR", "/BDMV/BDJO", "/BDMV/PLAYLIST"]
        .iter()
        .any(|dir| super::clpi_audit::list_cut(udf, dir));
    // The same for a loose manifest that did not read, or that a folder's cut list may hide.
    let hidden = jar_dir
        .entries
        .iter()
        .any(|e| e.is_dir && udf.cut_short(e).is_some());
    if hidden || jar::manifest_lost() {
        tracing::warn!("bdj menu-walk: a loose manifest may be lost; the feature is not guessed");
        complete = false;
    }
    let stop = jar::visit_jars(reader, udf, |name, archive| {
        let is_target = targets.is_empty() || targets.contains(jar_stem(name));
        let Some(archive) = archive else {
            complete &= !is_target; // an unreadable target hides candidates
            return None;
        };
        if let Some(hint) = tier1_manifest_sweep(archive, &real, &mut budget, &mut complete) {
            return Some(Stop::Tier1(hint));
        }
        // After an unreadable jar, class or manifest Tier 2 abstains: nothing more is harvested
        // for it.
        if is_target && complete && candidates.len() < MAX_CANDIDATES {
            complete &= harvest_candidates(archive, &mut candidates, &mut budget);
        }
        (budget == 0).then_some(Stop::BudgetSpent)
    });
    // A full candidate set means later jars were skipped: like a spent budget, abstain.
    complete &= candidates.len() < MAX_CANDIDATES;
    match stop {
        Some(Stop::Tier1(hint)) => {
            tracing::info!(?hint, "bdj menu-walk: Tier-1 embedded manifest hint");
            Some(hint)
        }
        Some(Stop::BudgetSpent) => None,
        None if !complete => None,
        None => {
            let hint = tier2_score(reader, udf, &candidates, &real, known)?;
            tracing::info!(?hint, "bdj menu-walk: Tier-2 autostart-Xlet locator hint");
            Some(hint)
        }
    }
}

// ── Tier 1 ───────────────────────────────────────────────────────────────────

// Cap on bytes decoded from a single embedded manifest. Manifests are
// small; a hostile jar entry can't force an unbounded scan.
const MAX_MANIFEST_BYTES: usize = 4 * 1024 * 1024;

// The first embedded manifest in this jar that names a real playlist. Clears `complete` when
// one that may name the feature cannot be read or is too large.
fn tier1_manifest_sweep(
    archive: &mut jar::DiscJar<'_>,
    real: &HashSet<u16>,
    budget: &mut u64,
    complete: &mut bool,
) -> Option<FeaturePlaylistHint> {
    // Read one byte past the cap so an oversized manifest is recognised and skipped.
    let cap = MAX_MANIFEST_BYTES as u64 + 1;
    jar::try_each_resource_checked(archive, is_manifest_name, cap, budget, |name, bytes| {
        let Some(bytes) = bytes.filter(|b| b.len() <= MAX_MANIFEST_BYTES) else {
            // A manifest by its name may state the feature: Tier 2 must not answer in its
            // place. Any other `.properties` or `.version` says nothing of one.
            let names_feature = manifest_kind(name) != Some(Manifest::Properties);
            if names_feature && *complete {
                tracing::warn!(entry = ?name, "bdj menu-walk: an embedded manifest cannot be read or is too large; the feature is not guessed");
            } else {
                tracing::debug!(entry = ?name, names_feature, "bdj menu-walk: an embedded manifest cannot be read or is too large");
            }
            *complete &= !names_feature;
            return None;
        };
        let text = super::manifest_text(bytes.to_vec(), name);
        let exists = |id: u16| real.contains(&id);
        hint_from_manifest(name, &text, &exists).filter(|h| h.playlist_id.is_some_and(exists))
    })
}

// Manifest kinds, by filename suffix (lower-case).
#[derive(PartialEq)]
enum Manifest {
    FoxDcx,
    ParamountPlaylists,
    Properties,
}

fn manifest_kind(name: &str) -> Option<Manifest> {
    let lower = name.to_ascii_lowercase();
    if lower.ends_with("dcx.xml") {
        Some(Manifest::FoxDcx)
    } else if lower.ends_with("playlists.xml") {
        Some(Manifest::ParamountPlaylists)
    } else if lower.ends_with(".properties") || lower.ends_with(".version") {
        Some(Manifest::Properties)
    } else {
        None
    }
}

fn is_manifest_name(name: &str) -> bool {
    manifest_kind(name).is_some()
}

// Derive a feature hint from one embedded manifest, dispatched by filename.
fn hint_from_manifest(
    name: &str,
    text: &str,
    exists: &dyn Fn(u16) -> bool,
) -> Option<FeaturePlaylistHint> {
    match manifest_kind(name)? {
        Manifest::FoxDcx => fox::feature_hint(text),
        Manifest::ParamountPlaylists => paramount::feature_hint(text),
        Manifest::Properties => props_hint(text, exists),
    }
}

// Feature-playlist id from a `key=value` manifest: the key is only identity words and
// names the feature plus a playlist (`featurePlaylistId`), unless the value itself is a
// locator (`00800.mpls`, `bd://0.PLAYLIST:00800`). First line naming a real playlist wins.
fn props_hint(text: &str, exists: &dyn Fn(u16) -> bool) -> Option<FeaturePlaylistHint> {
    text.lines().find_map(|line| {
        let line = line.trim();
        if line.starts_with('#') || line.starts_with('!') {
            return None;
        }
        let (key, val) = line.split_once('=')?;
        let is = |w: &str, set: &[&str]| set.iter().any(|x| w.eq_ignore_ascii_case(x));
        let (mut identity_only, mut feature, mut playlist) = (true, false, false);
        for w in super::name_words(key) {
            identity_only &= is(
                w,
                &[
                    "feature", "main", "movie", "title", "disc", "playlist", "pl", "id", "mpls",
                    "file",
                ],
            );
            feature |= is(w, &["feature"]);
            playlist |= is(w, &["playlist", "pl", "mpls"]);
        }
        if !(identity_only && feature) {
            return None;
        }
        let (id, locator) = playlist_number(val)?;
        (exists(id) && (locator || playlist)).then(|| FeaturePlaylistHint::for_playlist(id))
    })
}

// A playlist number: 1-5 digits, optionally quoted, `.mpls`-suffixed or after a
// `PLAYLIST:` locator (which may continue, e.g. `.MARK:00001`). `.1` is true when
// the value itself names a playlist.
fn playlist_number(v: &str) -> Option<(u16, bool)> {
    let v = v.trim().trim_matches(|c| c == '"' || c == '\'');
    if let Some(at) = v.to_ascii_lowercase().rfind("playlist:") {
        let rest = &v[at + "playlist:".len()..];
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        let tail = &rest[digits..];
        if !(1..=5).contains(&digits) || !(tail.is_empty() || tail.starts_with('.')) {
            return None;
        }
        return Some((rest[..digits].parse().ok()?, true));
    }
    let (v, mpls) = match v.len().checked_sub(".mpls".len()) {
        Some(at) if v.is_char_boundary(at) && v[at..].eq_ignore_ascii_case(".mpls") => {
            (&v[..at], true)
        }
        _ => (v, false),
    };
    if v.is_empty() || v.len() > 5 || !v.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some((v.parse().ok()?, mpls))
}

// ── Tier 2 ───────────────────────────────────────────────────────────────────

// Cap on distinct harvested playlist-id candidates — bounds work on a hostile
// jar. Real menus reference a handful.
const MAX_CANDIDATES: usize = 1024;

// Cap on candidate playlists re-read from disc for scoring (those missing from the
// scan's stats); past it, Tier 2 abstains.
const MAX_STAT_READS: usize = 32;

// The feature must run at least this many times longer than the runner-up to be
// unambiguous; a closer field is not resolvable here and defers to the failsafe.
const DOMINANCE_RATIO: f64 = 1.5;

// Score the harvested candidates that are real playlists and pick a dominant one.
// A candidate missing from the scan's stats is re-read; an unreadable one → abstain.
fn tier2_score(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    candidates: &HashSet<u16>,
    real: &HashSet<u16>,
    known: &[PlaylistStat],
) -> Option<FeaturePlaylistHint> {
    let stats: HashMap<u16, (u64, usize)> =
        known.iter().map(|s| (s.id, (s.secs, s.audio))).collect();
    let mut hits: Vec<u16> = candidates.intersection(real).copied().collect();
    hits.sort_unstable();
    let files = crate::udf::FileIndex::of(udf.find_dir("/BDMV/PLAYLIST"));
    let mut budget = super::ReadBudget::new();
    let mut reads = 0usize;
    let mut scored: Vec<(u16, u64, usize)> = Vec::with_capacity(hits.len());
    let mut cut_ids: Vec<u16> = Vec::new();
    for id in hits {
        let (secs, aud, cut) = match stats.get(&id) {
            Some(&(secs, aud)) => {
                let cut = files
                    .get(&format!("{id:05}.mpls"))
                    .is_some_and(|e| super::mpls_universal::was_cut(&e.name));
                (secs, aud, cut)
            }
            // Past the read budget the field is not resolvable.
            None if reads >= MAX_STAT_READS => return None,
            // The scan may have dropped it for a read failure: confirm by re-reading.
            None => {
                reads += 1;
                mpls_stats(reader, udf, &files, &mut budget, id)?
            }
        };
        if cut {
            cut_ids.push(id);
        }
        scored.push((id, secs, aud));
    }
    // Longest first; lowest id breaks a duration tie (deterministic).
    scored.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    let top = choose_dominant(&scored)?;
    // A cut playlist's length is only its least: one that lost to the winner may be the longer.
    if let Some(id) = cut_ids.iter().find(|&&id| id != top) {
        tracing::warn!(
            playlist = id,
            "bdj menu-walk: a candidate playlist is damaged; the feature is not guessed"
        );
        return None;
    }
    Some(FeaturePlaylistHint::for_playlist(top))
}

// The dominant feature id, or None when the field is ambiguous. Requires the top
// candidate to carry multiple audio streams and (when a runner-up exists) to run
// at least DOMINANCE_RATIO times longer than it.
fn choose_dominant(scored: &[(u16, u64, usize)]) -> Option<u16> {
    let (top_id, top_secs, top_aud) = *scored.first()?;
    if top_aud < 2 {
        return None;
    }
    match scored.get(1) {
        None => Some(top_id), // single candidate: unambiguous
        Some(&(_, runner_secs, _)) => {
            (top_secs as f64 >= DOMINANCE_RATIO * runner_secs as f64).then_some(top_id)
        }
    }
}

// Cap on distinct autostart jar ids: real discs name a few.
const MAX_AUTOSTART_JARS: usize = if cfg!(test) { 64 } else { 4096 };

// The jar ids of every AUTOSTART application across all `.bdjo` files. Empty when any BDJO is
// unreadable, or they are too much to read or name too many jars (a partial set would hide
// jars) — Tier 2 then scans all.
fn autostart_jar_ids(reader: &mut dyn SectorSource, udf: &UdfFs) -> HashSet<String> {
    let mut out = HashSet::new();
    let Some(dir) = udf.find_dir("/BDMV/BDJO") else {
        return out;
    };
    let mut budget = super::ReadBudget::new();
    for entry in dir
        .entries
        .iter()
        .filter(|e| !e.is_dir && e.name.to_ascii_lowercase().ends_with(".bdjo"))
    {
        let Some(apps) = budget
            .read(reader, udf, entry)
            .and_then(Result::ok)
            .and_then(|data| bdjo::parse(&data))
        else {
            return HashSet::new();
        };
        for app in apps.iter().filter(|a| a.is_autostart()) {
            for id in app.jar_ids() {
                out.insert(id);
                if out.len() > MAX_AUTOSTART_JARS {
                    tracing::warn!(
                        "bdj menu-walk: too many autostart jars named; every jar is searched"
                    );
                    return HashSet::new();
                }
            }
        }
    }
    out
}

// Harvest playlist-id candidates from one jar's `.class` constant pools, stopping at
// MAX_CANDIDATES, when the inflation budget is spent, or at a class that could not be read,
// which returns false.
fn harvest_candidates(
    archive: &mut jar::DiscJar<'_>,
    ids: &mut HashSet<u16>,
    budget: &mut u64,
) -> bool {
    let mut complete = true;
    let _: Option<()> = jar::try_each_class_checked(archive, budget, |_class_name, class| {
        let Some(class) = class else {
            complete = false;
            return Some(());
        };
        for (_, cp) in class.constant_pool.iter() {
            if let CpInfo::Utf8(s) = cp {
                scan_locator_ids(s, ids);
            }
        }
        (ids.len() >= MAX_CANDIDATES).then_some(())
    });
    complete
}

// The jar id of a `/BDMV/JAR/*.jar` entry name ("00000.jar" -> "00000").
fn jar_stem(entry_name: &str) -> &str {
    let lower = entry_name.to_ascii_lowercase();
    if lower.ends_with(".jar") {
        &entry_name[..entry_name.len() - 4]
    } else {
        entry_name
    }
}

// Byte offsets of ASCII-case-insensitive matches of `needle_lower` in `hay`.
fn find_ci<'a>(hay: &'a [u8], needle_lower: &'a [u8]) -> impl Iterator<Item = usize> + 'a {
    hay.windows(needle_lower.len())
        .enumerate()
        .filter(|(_, w)| w.eq_ignore_ascii_case(needle_lower))
        .map(|(i, _)| i)
}

// Harvest playlist ids from one string: `NNNNN.mpls` filenames and
// `PLAYLIST:NNNNN` locator constants. Integer-only evidence is intentionally NOT
// harvested here — the design leaves bare integers to the failsafe.
fn scan_locator_ids(s: &str, out: &mut HashSet<u16>) {
    let bytes = s.as_bytes();
    // `NNNNN.mpls`: digits immediately preceding a ".mpls".
    for at in find_ci(bytes, b".mpls") {
        let start = bytes[..at]
            .iter()
            .rposition(|b| !b.is_ascii_digit())
            .map_or(0, |p| p + 1);
        if out.len() >= MAX_CANDIDATES {
            return;
        }
        if start < at
            && let Ok(id) = s[start..at].parse::<u16>()
        {
            out.insert(id);
        }
    }
    // `PLAYLIST:NNNNN`: digits immediately following a "playlist:" token.
    for at in find_ci(bytes, b"playlist:") {
        let at = at + "playlist:".len();
        let end = bytes[at..]
            .iter()
            .position(|b| !b.is_ascii_digit())
            .map_or(bytes.len(), |p| at + p);
        if out.len() >= MAX_CANDIDATES {
            return;
        }
        if end > at
            && let Ok(id) = s[at..end].parse::<u16>()
        {
            out.insert(id);
        }
    }
}

// The playlist ids present as `/BDMV/PLAYLIST/NNNNN.mpls`.
fn real_playlist_ids(udf: &UdfFs) -> HashSet<u16> {
    let mut out = HashSet::new();
    let Some(dir) = udf.find_dir("/BDMV/PLAYLIST") else {
        return out;
    };
    for e in &dir.entries {
        if e.is_dir || !e.name.to_ascii_lowercase().ends_with(".mpls") {
            continue;
        }
        let stem = &e.name[..e.name.len() - ".mpls".len()];
        if stem.len() == 5
            && stem.bytes().all(|b| b.is_ascii_digit())
            && let Ok(id) = stem.parse::<u16>()
        {
            out.insert(id);
        }
    }
    out
}

// (duration_secs, primary-audio-stream count, cut short) for one playlist id, or None if it
// cannot be read/parsed.
fn mpls_stats(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    files: &crate::udf::FileIndex<'_>,
    budget: &mut super::ReadBudget,
    id: u16,
) -> Option<(u64, usize, bool)> {
    let entry = files.get(&format!("{id:05}.mpls"))?;
    let data = budget.read(reader, udf, entry)?.ok()?;
    let pl = crate::mpls::parse(&data).ok()?;
    let audio = pl
        .streams
        .iter()
        .filter(|s| s.stream_type == crate::mpls::STREAM_CATEGORY_AUDIO)
        .count();
    let secs = pl.duration_ticks() as f64 / crate::disc::MPLS_TICKS_PER_SEC;
    Some((secs as u64, audio, pl.truncated))
}

#[cfg(test)]
#[path = "bdj_feature_tests.rs"]
mod tests;
