//! The feature playlist as the BD-J resources in the jars name it, for a disc whose label parser
//! gave no hint.
//!
//! Tier 1: a manifest embedded in a jar. Tier 2: the string constants of the autostart Xlets
//! that name a playlist of the disc; one counts only when it runs much longer than the next and
//! has several audio streams. What a menu means by its constants is a guess, so any doubt (an
//! unreadable file, a spent budget) gives no hint, which is logged, and the caller ranks by
//! chapters.

use super::class_reader::CpInfo;
use super::{FeaturePlaylistHint, fox, jar, paramount};
use crate::mpls::{MPLS_TICKS_PER_SEC, PlaylistStreams, Playlists};
use crate::{CodecKind, DiscTitle, bdjo};
use std::collections::{HashMap, HashSet};
use udf::{SectorRead, UdfFs};

/// What is known of a playlist.
pub(crate) struct PlaylistStat {
    pub id: u16,
    pub secs: u64,
    /// Its file was cut short, so that `secs` is only its least length.
    pub cut: bool,
    /// Its primary audio streams.
    pub audio: usize,
}

impl PlaylistStat {
    fn of(id: u16, playlist: &PlaylistStreams, cut: bool) -> Self {
        // By the rule that gives a title its streams.
        let audio = playlist
            .streams
            .iter()
            .filter(|s| !s.secondary && crate::stream_kind(s) == Some(CodecKind::Audio));
        PlaylistStat {
            id,
            secs: (playlist.ticks as f64 / MPLS_TICKS_PER_SEC) as u64,
            cut,
            audio: audio.count(),
        }
    }
}

/// What the scan knows of the playlists: the titles, and every playlist it kept, as one too short
/// for a title.
pub(crate) fn known_stats(
    udf: &UdfFs,
    titles: &[DiscTitle],
    playlists: &Playlists,
) -> Vec<PlaylistStat> {
    let of_titles = titles.iter().map(|t| PlaylistStat {
        id: t.playlist_id,
        secs: t.duration_secs as u64,
        cut: playlists.was_cut(&t.playlist),
        audio: t.audio_streams().filter(|a| !a.secondary).count(),
    });
    let kept = real_playlists(udf).filter_map(|(id, name)| {
        let playlist = playlists.streams(name)?;
        Some(PlaylistStat::of(id, playlist, playlists.was_cut(name)))
    });
    of_titles.chain(kept).collect()
}

// Most bytes inflated of all jars together. A hostile jar spends them, and no hint is given.
const INFLATE_BUDGET: u64 = 256 * 1024 * 1024;

/// The feature playlist, when the jars leave no doubt of it.
pub(crate) fn resolve(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    known: &[PlaylistStat],
) -> Option<FeaturePlaylistHint> {
    resolve_with_budget(reader, udf, known, INFLATE_BUDGET)
}

fn resolve_with_budget(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    known: &[PlaylistStat],
    budget: u64,
) -> Option<FeaturePlaylistHint> {
    search(reader, udf, known, budget).unwrap_or_else(|why| {
        tracing::warn!(%why, "bdj menu-walk: the feature is not guessed");
        None
    })
}

// `Err` says why the jars leave doubt; without a doubt they may still name no feature.
fn search(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    known: &[PlaylistStat],
    mut budget: u64,
) -> Result<Option<FeaturePlaylistHint>, String> {
    let Some(jar_dir) = udf.find_dir("/BDMV/JAR") else {
        return Ok(None);
    };
    let real: HashSet<u16> = real_playlists(udf).map(|(id, _)| id).collect();
    // The jars Tier 2 searches; empty for all.
    let targets = autostart_jar_ids(reader, udf);

    let mut candidates = HashSet::new();
    // Why Tier 2 must not answer, the first reason. A cut list may hide the jar that names the
    // feature, or the playlist it names.
    let mut doubt = ["/BDMV/JAR", "/BDMV/BDJO", "/BDMV/PLAYLIST"]
        .iter()
        .any(|dir| super::list_cut(udf, dir))
        .then_some("the list of a folder is damaged");
    // The same for a loose manifest that did not read, or that a folder's cut list may hide.
    let hidden = jar_dir
        .entries
        .iter()
        .any(|e| e.is_dir && udf.cut_short(e).is_some());
    if hidden || jar::manifest_lost() {
        doubt.get_or_insert("a loose manifest may be lost");
    }
    let stated = jar::visit_jars(reader, udf, |name, archive| {
        let id = name.rsplit_once('.').map_or(name, |(id, _)| id);
        let is_target = targets.is_empty() || targets.contains(id);
        let Some(archive) = archive else {
            if is_target {
                doubt.get_or_insert("a jar cannot be read");
            }
            return None;
        };
        if let Some(hint) = tier1_manifest_sweep(archive, &real, &mut budget, &mut doubt) {
            return Some(Some(hint));
        }
        // After an unreadable jar, class or manifest Tier 2 abstains: nothing more is harvested
        // for it.
        if is_target
            && doubt.is_none()
            && candidates.len() < MAX_CANDIDATES
            && !harvest_candidates(archive, &mut candidates, &mut budget)
        {
            doubt = Some("a class cannot be read");
        }
        if budget == 0 {
            doubt = Some("the jars hold more than is searched");
            return Some(None);
        }
        None
    });
    if let Some(hint) = stated.flatten() {
        tracing::info!(?hint, "bdj menu-walk: Tier-1 embedded manifest hint");
        return Ok(Some(hint));
    }
    // A full candidate set means later jars were skipped: like a spent budget, abstain.
    if candidates.len() >= MAX_CANDIDATES {
        doubt.get_or_insert("the menus name too many playlists");
    }
    if let Some(why) = doubt {
        return Err(why.to_string());
    }
    let hint = tier2_score(reader, udf, &candidates, &real, known)?;
    if let Some(hint) = &hint {
        tracing::info!(?hint, "bdj menu-walk: Tier-2 autostart-Xlet locator hint");
    }
    Ok(hint)
}

// Most bytes of one embedded manifest: a real one is small.
const MAX_MANIFEST_BYTES: usize = 4 * 1024 * 1024;

// The first embedded manifest in this jar that names a real playlist. One that may name the
// feature and cannot be read, or is too large, is a `doubt`.
fn tier1_manifest_sweep(
    archive: &mut jar::DiscJar<'_>,
    real: &HashSet<u16>,
    budget: &mut u64,
    doubt: &mut Option<&'static str>,
) -> Option<FeaturePlaylistHint> {
    // One byte past the cap tells an oversized manifest.
    let cap = MAX_MANIFEST_BYTES as u64 + 1;
    let is_manifest = |name: &str| manifest_kind(name).is_some();
    jar::try_each_resource_checked(archive, is_manifest, cap, budget, |name, bytes| {
        let kind = manifest_kind(name)?;
        let Some(bytes) = bytes.filter(|b| b.len() <= MAX_MANIFEST_BYTES) else {
            // A manifest by its name may state the feature: Tier 2 must not answer in its
            // place. Any other `.properties` or `.version` says nothing of one.
            let names_feature = kind != Manifest::Properties;
            if names_feature && doubt.is_none() {
                tracing::warn!(entry = ?name, "bdj menu-walk: an embedded manifest cannot be read or is too large");
            } else {
                tracing::debug!(entry = ?name, names_feature, "bdj menu-walk: an embedded manifest cannot be read or is too large");
            }
            if names_feature {
                doubt.get_or_insert("an embedded manifest cannot be read");
            }
            return None;
        };
        let text = super::manifest_text(bytes.to_vec(), name);
        let exists = |id: u16| real.contains(&id);
        let hint = match kind {
            Manifest::FoxDcx => fox::feature_hint(&text),
            Manifest::ParamountPlaylists => paramount::feature_hint(&text),
            Manifest::Properties => props_hint(&text, &exists),
        };
        hint.filter(|h| h.playlist_id.is_some_and(exists))
    })
}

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

// Feature-playlist id from a `key=value` manifest: the key is only identity words and
// names the feature plus a playlist (`featurePlaylistId`), unless the value itself is a
// locator (`00800.mpls`, `bd://0.PLAYLIST:00800`). First line naming a real playlist wins.
fn props_hint(text: &str, exists: &dyn Fn(u16) -> bool) -> Option<FeaturePlaylistHint> {
    text.lines().find_map(|line| {
        let line = line.trim();
        if line.starts_with(['#', '!']) {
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
        // `java.util.Properties` writes a backslash before a `:` or `=`.
        let (id, locator) = playlist_number(&val.replace('\\', ""))?;
        (exists(id) && (locator || playlist)).then(|| FeaturePlaylistHint::for_playlist(id))
    })
}

// A playlist number: 1-5 digits, optionally quoted, `.mpls`-suffixed or after a
// `PLAYLIST:` locator (which may continue, e.g. `.MARK:00001`). `.1` is true when
// the value itself names a playlist.
fn playlist_number(v: &str) -> Option<(u16, bool)> {
    let v = v.trim().trim_matches(['"', '\'']).to_ascii_lowercase();
    let (number, locator) = if let Some((_, rest)) = v.rsplit_once("playlist:") {
        (
            rest.split_once('.').map_or(rest, |(number, _)| number),
            true,
        )
    } else if let Some(number) = v.strip_suffix(".mpls") {
        (number, true)
    } else {
        (v.as_str(), false)
    };
    let is_number = (1..=5).contains(&number.len()) && number.bytes().all(|b| b.is_ascii_digit());
    Some((number.parse::<u16>().ok().filter(|_| is_number)?, locator))
}

// Most candidates: a real menu names a handful.
const MAX_CANDIDATES: usize = 1024;

// Most candidates read from disc because the scan knows nothing of them.
const MAX_STAT_READS: usize = 32;

// How many times longer than the runner-up the feature must run.
const DOMINANCE_RATIO: f64 = 1.5;

// The candidate that dominates the others, of those on the disc. `Err` when one is not known well
// enough to tell.
fn tier2_score(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    candidates: &HashSet<u16>,
    real: &HashSet<u16>,
    known: &[PlaylistStat],
) -> Result<Option<FeaturePlaylistHint>, String> {
    let stats: HashMap<u16, &PlaylistStat> = known.iter().map(|s| (s.id, s)).collect();
    let mut hits: Vec<u16> = candidates.intersection(real).copied().collect();
    hits.sort_unstable();
    let files = udf::FileIndex::of(udf.find_dir("/BDMV/PLAYLIST"));
    let mut budget = super::ReadBudget::new();
    let mut reads = 0usize;
    let mut scored: Vec<(u16, u64, usize)> = Vec::with_capacity(hits.len());
    let mut cut_ids: Vec<u16> = Vec::new();
    for id in hits {
        let (secs, aud, cut) = match stats.get(&id) {
            Some(s) => (s.secs, s.audio, s.cut),
            None if reads >= MAX_STAT_READS => {
                return Err("the menus name too many playlists the scan did not keep".to_string());
            }
            None => {
                reads += 1;
                mpls_stats(reader, udf, &files, &mut budget, id)
                    .ok_or_else(|| format!("playlist {id:05} cannot be read"))?
            }
        };
        if cut {
            cut_ids.push(id);
        }
        scored.push((id, secs, aud));
    }
    // Longest first; the lowest id first of two that run as long.
    scored.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    let Some(top) = choose_dominant(&scored) else {
        return Ok(None);
    };
    // A cut playlist's length is only its least: one that lost to the winner may be the longer.
    if let Some(id) = cut_ids.iter().find(|&&id| id != top) {
        return Err(format!("playlist {id:05} is damaged"));
    }
    Ok(Some(FeaturePlaylistHint::for_playlist(top)))
}

// The first of `(id, seconds, audio streams)`, sorted longest first, when it has several audio
// streams and runs DOMINANCE_RATIO times as long as the next.
fn choose_dominant(scored: &[(u16, u64, usize)]) -> Option<u16> {
    let &(top, secs, audio) = scored.first()?;
    let runner_up = scored.get(1).map_or(0, |s| s.1);
    (audio >= 2 && secs as f64 >= DOMINANCE_RATIO * runner_up as f64).then_some(top)
}

// Cap on distinct autostart jar ids: real discs name a few.
const MAX_AUTOSTART_JARS: usize = if cfg!(test) { 64 } else { 4096 };

// The jar ids of every AUTOSTART application in the `.bdjo` files. Empty, for all jars, when a
// file cannot be read or they name too many: a part of the ids would hide jars.
fn autostart_jar_ids(reader: &mut dyn SectorRead, udf: &UdfFs) -> HashSet<String> {
    let mut out = HashSet::new();
    let mut budget = super::ReadBudget::new();
    for entry in super::dir_files(udf, "/BDMV/BDJO", ".bdjo") {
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

// Takes the playlist ids in the string constants of one jar's classes, up to MAX_CANDIDATES or
// the end of the budget. False when a class could not be read, which ends the walk.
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

// Byte offsets of ASCII-case-insensitive matches of `needle_lower` in `hay`.
fn find_ci<'a>(hay: &'a [u8], needle_lower: &'a [u8]) -> impl Iterator<Item = usize> + 'a {
    hay.windows(needle_lower.len())
        .enumerate()
        .filter(|(_, w)| w.eq_ignore_ascii_case(needle_lower))
        .map(|(i, _)| i)
}

// Takes the playlist ids one string names, as `NNNNN.mpls` or `PLAYLIST:NNNNN`. A bare number
// is no evidence of a playlist.
fn scan_locator_ids(s: &str, out: &mut HashSet<u16>) {
    let bytes = s.as_bytes();
    let no_digit = |b: &u8| !b.is_ascii_digit();
    let before = find_ci(bytes, b".mpls").map(|at| {
        let other = bytes[..at].iter().rposition(no_digit);
        other.map_or(0, |i| i + 1)..at
    });
    let after = find_ci(bytes, b"playlist:").map(|at| {
        let start = at + "playlist:".len();
        let digits = bytes[start..].iter().position(no_digit);
        start..digits.map_or(bytes.len(), |n| start + n)
    });
    for number in before.chain(after) {
        if out.len() >= MAX_CANDIDATES {
            return;
        }
        if let Ok(id) = s[number].parse::<u16>() {
            out.insert(id);
        }
    }
}

// The playlists present as `/BDMV/PLAYLIST/NNNNN.mpls`: id and file name.
fn real_playlists(udf: &UdfFs) -> impl Iterator<Item = (u16, &str)> {
    super::dir_files(udf, "/BDMV/PLAYLIST", ".mpls").filter_map(|e| {
        let stem = &e.name[..e.name.len() - ".mpls".len()];
        let is_id = stem.len() == 5 && stem.bytes().all(|b| b.is_ascii_digit());
        Some((stem.parse::<u16>().ok().filter(|_| is_id)?, e.name.as_str()))
    })
}

// The seconds and primary audio streams of a playlist, and whether its file is cut short; None
// when it cannot be read.
fn mpls_stats(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    files: &udf::FileIndex<'_>,
    budget: &mut super::ReadBudget,
    id: u16,
) -> Option<(u64, usize, bool)> {
    let entry = files.get(&format!("{id:05}.mpls"))?;
    let data = budget.read(reader, udf, entry)?.ok()?;
    let playlist = crate::mpls::parse(&data).ok()?;
    let cut = playlist.truncated;
    let stat = PlaylistStat::of(id, &playlist.into(), cut);
    Some((stat.secs, stat.audio, stat.cut))
}

#[cfg(test)]
#[path = "bdj_feature_tests.rs"]
pub(super) mod tests;
