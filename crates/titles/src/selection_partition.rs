//! Play-all partition evidence over each title's content segments, for any format and
//! independent of menu navigation.
//!
//! One play-all title must be the exact concatenation of standalone titles (exact
//! segments, save an out-point within the scanner's `end_slack`). Ambiguous, competing, nested or
//! implausible partitions leave every title Unknown. This proves an authored program partition,
//! NOT TV semantics; Unknown is a review hold for Episodes, never a fallback.

use crate::{ContentSegment, DiscTitle, EpisodeEvidence};
use std::collections::{HashMap, HashSet};

const MAX_TITLES: usize = 4096;
const MAX_SEGMENTS: usize = 65_536;

/// The most a title can play, for the rules that no undescribed title outlasts the
/// play-all or reads its sectors.
#[derive(Clone, Debug)]
pub(crate) enum Reach {
    /// At most this long and this many sectors, reading its extents and `beyond`
    /// (half-open sector ranges).
    AtMost {
        secs: f64,
        sectors: u64,
        beyond: Vec<(u64, u64)>,
    },
    /// Unbounded or unknown: it could be the longer play-all.
    Unknown,
}

/// Annotate every title from one proven play-all partition, or leave all Unknown.
/// `producer` names the calling scanner's roster, e.g. `bd-playall-partition-v1`.
/// `complete` is false when the scanner dropped or cut a title it should have
/// described: the missing one could compete with any partition of the rest.
/// `reach[i]` bounds title `i`; a title past its end plays its duration and extents.
/// `end_slack` is how far apart (in segment units) two out-points of one piece may be and
/// still be the same piece; 0 compares exactly.
pub(crate) fn annotate(
    titles: &mut [DiscTitle],
    producer: &str,
    complete: bool,
    reach: &[Reach],
    end_slack: u64,
) {
    let proven = complete.then(|| partition(titles, reach, end_slack));
    let Some((wrapper, ordinals)) = proven.flatten() else {
        tracing::debug!(
            target: "titles",
            producer,
            complete,
            "no unique play-all partition; episode selection needs review"
        );
        return;
    };
    let roster: std::sync::Arc<str> = format!("{producer}:{wrapper}").into();
    let title_count = titles.len();
    for (title, ordinal) in titles.iter_mut().zip(ordinals) {
        title.selection_evidence.episodes = EpisodeEvidence::Authored {
            roster: roster.clone(),
            title_count,
            ordinal,
        };
    }
}

// Splits `groups[whole]` into at least two other groups, each used once, where exactly one unused
// group begins the rest at every position. No group is empty; `by_first` has them by their first
// segment.
fn decompose(
    groups: &[Vec<usize>],
    by_first: &HashMap<usize, Vec<usize>>,
    whole: usize,
) -> Option<Vec<usize>> {
    let mut rest = &groups[whole][..];
    let mut used = vec![false; groups.len()];
    let mut order = Vec::new();
    while let Some(first) = rest.first() {
        let mut matches = by_first
            .get(first)?
            .iter()
            .filter(|&&g| g != whole && !used[g] && rest.starts_with(&groups[g]));
        let next = *matches.next()?;
        // Prefix ambiguity is rejected instead of searching for a preferred cut.
        if matches.next().is_some() {
            return None;
        }
        used[next] = true;
        order.push(next);
        rest = &rest[groups[next].len()..];
    }
    (order.len() >= 2).then_some(order)
}

// A presentation that repeats an interval (menu loops) is never a wrapper or "longest".
fn repeats(presentation: &[usize]) -> bool {
    let mut seen = HashSet::new();
    !presentation.iter().all(|i| seen.insert(*i))
}

// Non-empty sector ranges a title reads, as half-open `[start, end)`.
fn sector_ranges(title: &DiscTitle) -> impl Iterator<Item = (u64, u64)> + '_ {
    title
        .extents
        .iter()
        .filter(|e| e.sector_count > 0)
        .map(|e| {
            let start = u64::from(e.start_lba);
            (start, start + u64::from(e.sector_count))
        })
}

// Out-points from one unit and in-point that all lie within `slack` compare as their lowest
// (a play-all piece trimmed a few frames off its episode). A wider chain could join two
// real cuts, so it stays exact.
fn slack_ends<'a>(
    segments: impl Iterator<Item = &'a ContentSegment>,
    slack: u64,
) -> HashMap<&'a ContentSegment, u64> {
    let mut out = HashMap::new();
    if slack == 0 {
        return out;
    }
    let mut by_start: HashMap<(&str, u64), Vec<&ContentSegment>> = HashMap::new();
    for segment in segments {
        by_start
            .entry((segment.unit.as_str(), segment.start))
            .or_default()
            .push(segment);
    }
    for mut run in by_start.into_values() {
        run.sort_unstable_by_key(|s| s.end);
        run.dedup();
        for chain in run.chunk_by(|a, b| b.end - a.end <= slack) {
            let lowest = chain[0].end;
            if chain.len() > 1 && chain[chain.len() - 1].end - lowest <= slack {
                out.extend(chain.iter().map(|s| (*s, lowest)));
            }
        }
    }
    out
}

// Sorted, and joined where they overlap or touch.
fn joined_ranges(mut v: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    v.sort_unstable();
    v.dedup_by(|next, held| {
        let joined = next.0 <= held.1;
        if joined {
            held.1 = held.1.max(next.1);
        }
        joined
    });
    v
}

// Lowest wrapper title id and per-title member ordinal.
fn partition(
    titles: &[DiscTitle],
    reach: &[Reach],
    end_slack: u64,
) -> Option<(u16, Vec<Option<usize>>)> {
    fn segments(t: &DiscTitle) -> &[ContentSegment] {
        &t.selection_evidence.segments
    }
    if titles.len() > MAX_TITLES
        || titles.iter().map(|t| segments(t).len()).sum::<usize>() > MAX_SEGMENTS
    {
        return None;
    }
    // Segments interned to ids so presentations compare as integers; an out-point within
    // `end_slack` of another piece's from the same in-point shares its id.
    let ends = slack_ends(titles.iter().flat_map(segments), end_slack);
    let mut ids = HashMap::new();
    let mut raw = Vec::with_capacity(titles.len());
    let mut ticks = Vec::with_capacity(titles.len());
    for title in titles {
        let mut presentation = Vec::with_capacity(segments(title).len());
        let mut sum = 0u64;
        for segment in segments(title) {
            let next = ids.len();
            let end = ends.get(segment).copied().unwrap_or(segment.end);
            let key = (segment.unit.as_str(), segment.start, end);
            presentation.push(*ids.entry(key).or_insert(next));
            sum = sum.saturating_add(segment.end.saturating_sub(segment.start));
        }
        raw.push(presentation);
        ticks.push(sum);
    }
    // Exact presentation aliases share one group; invalid presentations join none.
    let mut index = HashMap::new();
    let mut by_first: HashMap<usize, Vec<usize>> = HashMap::new();
    let mut groups: Vec<Vec<usize>> = Vec::new();
    let mut group_ticks = Vec::new();
    let mut group_of = Vec::with_capacity(titles.len());
    for (i, title) in titles.iter().enumerate() {
        let first = raw[i].first().copied();
        let first = first.filter(|_| segments(title).iter().all(|s| s.start < s.end));
        group_of.push(first.map(|first| {
            *index.entry(&raw[i]).or_insert_with(|| {
                by_first.entry(first).or_default().push(groups.len());
                groups.push(raw[i].clone());
                group_ticks.push(ticks[i]);
                groups.len() - 1
            })
        }));
    }
    let mut found = None;
    for (whole, group) in groups.iter().enumerate() {
        if group.len() < 2 || repeats(group) {
            continue;
        }
        if let Some(order) = decompose(&groups, &by_first, whole)
            && found.replace((whole, order)).is_some()
        {
            return None;
        }
    }
    let (wrapper, order) = found?;
    let listed = |g: Option<usize>| g.is_some_and(|g| g == wrapper || order.contains(&g));
    let wrapper_intervals: HashSet<_> = groups[wrapper].iter().collect();
    for (i, presentation) in raw.iter().enumerate() {
        // Nested play-alls and segment playlists over the wrapper's clips compete with it.
        let competes = || {
            presentation.len() >= 2 && presentation.iter().any(|x| wrapper_intervals.contains(x))
        };
        // The episode play-all is the longest program; an extras play-all is not.
        let longer = group_of[i] != Some(wrapper) && ticks[i] > group_ticks[wrapper];
        if (longer || (!listed(group_of[i]) && competes())) && !repeats(presentation) {
            return None;
        }
    }
    // A title the scanner could not describe may be a longer or competing play-all: when it can
    // play longer than the play-all, by time or sectors (all it can play, not what was read of
    // it), or read the roster's sectors anywhere. Then no roster can be proven.
    let grouped = || titles.iter().zip(group_of.iter().copied());
    let read = grouped().filter(|(_, g)| listed(*g));
    let roster = joined_ranges(read.flat_map(|(t, _)| sector_ranges(t)).collect());
    let in_roster = |(start, end): (u64, u64)| {
        let at = roster.partition_point(|r| r.0 < end);
        at > 0 && roster[at - 1].1 > start
    };
    let sector_count = |t: &DiscTitle| {
        sector_ranges(t)
            .map(|(start, end)| end - start)
            .sum::<u64>()
    };
    let wrappers = || grouped().filter(move |(_, g)| *g == Some(wrapper));
    let most_secs = wrappers().fold(f64::INFINITY, |min, (t, _)| min.min(t.duration_secs));
    let most_sectors = wrappers().map(|(t, _)| sector_count(t)).min()?;
    for (i, (title, group)) in grouped().enumerate() {
        if group.is_some() {
            continue;
        }
        let (secs, sectors, beyond): (f64, u64, &[(u64, u64)]) = match reach.get(i) {
            None => (title.duration_secs, sector_count(title), &[][..]),
            Some(Reach::AtMost {
                secs,
                sectors,
                beyond,
            }) => (*secs, *sectors, &beyond[..]),
            Some(Reach::Unknown) => return None,
        };
        let mut reads = sector_ranges(title).chain(beyond.iter().copied());
        if secs > most_secs || sectors > most_sectors || reads.any(in_roster) {
            return None;
        }
    }
    // A recap, logo or diary inside the play-all would shift every later ordinal.
    let total: u128 = order.iter().map(|&g| u128::from(group_ticks[g])).sum();
    let n = order.len() as u128;
    if order
        .iter()
        .any(|&g| u128::from(group_ticks[g]) * 2 * n < total)
    {
        return None;
    }
    let first = wrappers().map(|(t, _)| t.playlist_id).min()?;
    let ordinal = |g: Option<usize>| order.iter().position(|&o| Some(o) == g);
    Some((first, group_of.into_iter().map(ordinal).collect()))
}

#[cfg(test)]
#[path = "selection_partition_tests.rs"]
mod tests;
