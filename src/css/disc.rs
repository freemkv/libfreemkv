//! DVD title-key selection for the shared sector decryption stage.

use super::Search;
use super::verify::{
    MIN_PASSES, Marks, Verdict, blank_sealed, fits, opens_most, passed, raw_verdict, verify_key,
    verify_most,
};
use crate::decrypt::DecryptKeys;
use crate::disc::Extent;
use crate::error::{Error, Result};
use crate::halt::Halt;
use crate::keys::evidence::{fatal_read_of, survivable};
use crate::sector::SectorSource;
use crate::udf::{DirEntry, MAX_WALK_RANGES, UdfFs};
use std::collections::{BTreeMap, BTreeSet};

// Looks for the title key of a file, from the extents it is given.
type KeyScan<'a> = dyn FnMut(&[Extent]) -> Result<Search> + 'a;

pub(crate) const CRACK_BATCH_SECTORS: u16 = 64;

struct Group {
    spans: Vec<Extent>,
    keys: DecryptKeys,
    // The group's first file, as logged when its key is borrowed or refused.
    name: String,
    // VTS number (0 for `VIDEO_TS.VOB`): candidate keys are tried nearest VTS first.
    vts: u8,
    // The group whose key is the obvious one to test first: a menu's title set.
    relative: Option<usize>,
    // Scrambling was seen in it, or its sample did not settle that: marked packs no key opens
    // count as lost.
    suspect: bool,
    // A key scan from a pack is run only with no more of the group's sectors than this left.
    scan_below: u64,
    // As scan_below, for packs taken as scrambled, whatever ended the last scan.
    sealed_below: u64,
    // A key a scan met that the packs then in hand did not take.
    ahead: Option<[u8; 5]>,
    // A position, not a count: the last scan ahead read every sector it tried and met no key, and
    // ended with this many of the group's sectors left.
    read_below: u64,
}

pub(crate) struct DiscKeys {
    groups: Vec<Group>,
    // Set when the disc's file list is incomplete: sectors no file owns may be a hidden VOB's.
    hidden: Option<Hidden>,
    // Marked packs no key opened, blanked since the last [`DiscKeys::take_unopened`].
    unopened: u64,
}

// What is known of the sectors no listed file owns.
struct Hidden {
    // Where a key began to open packs: LBA -> (end of its gap, key). Sectors with the same next
    // owner lie in one gap.
    opened: BTreeMap<u64, (u64, [u8; 5])>,
    // What key scans tried: LBA -> (the sector after the last, the key met there). None is tried
    // twice: a scan from in between would meet the same key, and one that could not be read is
    // not read again for it.
    scans: BTreeMap<u64, (u64, Option<[u8; 5]>)>,
    // The end of the disc: no scan runs past it.
    end: u64,
    // A scan met ciphertext or a key: the disc has CSS, and marked packs no key opens are lost.
    proven: bool,
}

// Where each key begins to open a run's packs, by pack index.
type Starts = Vec<(usize, [u8; 5])>;

impl Default for Hidden {
    fn default() -> Self {
        Self {
            opened: BTreeMap::new(),
            scans: BTreeMap::new(),
            end: u64::MAX,
            proven: false,
        }
    }
}

// What a file whose extents cannot be read counts against the walk limit.
const FAILED_WALK: usize = 64;

impl DiscKeys {
    /// One key group per VOB file set: a VTS's title VOBs (`VTS_xx_1..9`) share one, its menu VOB
    /// (`VTS_xx_0`) and `VIDEO_TS.VOB` each have their own. Title groups come first: a span two
    /// files claim is the title's, and menus are keyed after titles. Each group takes, in order:
    /// 1. its obvious key (a menu's title-set key), when that key verifies on its packs;
    /// 2. its own cracked key;
    /// 3. any other key recovered on the disc, before or after it, that verifies, nearest VTS first.
    ///
    /// A file left without one is settled as read: keyed, counted, passed or `WholeDiscKeyMissing`.
    pub(crate) fn new(
        fs: &UdfFs,
        reader: &mut dyn SectorSource,
        halt: Option<&Halt>,
    ) -> Result<Self> {
        fn collect<'a>(dir: &'a DirEntry, out: &mut BTreeMap<(u8, String), Vec<&'a DirEntry>>) {
            for entry in &dir.entries {
                if entry.is_dir {
                    collect(entry, out);
                } else if let Some(key) = vob_group_of(&entry.name) {
                    out.entry(key).or_default().push(entry);
                }
            }
        }
        let mut files = BTreeMap::new();
        collect(&fs.root, &mut files);
        let mut groups: Vec<Group> = Vec::new();
        let mut pending = Vec::new();
        let mut kept = 0;
        let mut titles = BTreeMap::new();
        let mut listed = 0usize;
        let mut aed_sectors = 0u32;
        let mut unlisted = fs.listing_incomplete();
        // The crack scans of all groups share this: `MAX_TRIES` sectors that find no key, or
        // `FRUITLESS_COST` times as many that do.
        let mut left = super::MAX_TRIES * FRUITLESS_COST;
        // ICBs already owned: an alias (any name, any group) adds no second owner.
        let mut seen = BTreeSet::new();
        for ((kind, set), mut files) in files {
            files.sort_by_key(|f| f.name.to_ascii_uppercase());
            let mut group = Group {
                spans: Vec::new(),
                keys: DecryptKeys::None,
                name: files
                    .first()
                    .map_or_else(String::new, |f| f.name.to_ascii_uppercase()),
                vts: set
                    .strip_prefix("VTS_")
                    .and_then(|n| n.parse().ok())
                    .unwrap_or(0),
                relative: if kind == 1 {
                    titles.get(&set).copied()
                } else {
                    None
                },
                suspect: false,
                scan_below: u64::MAX,
                sealed_below: u64::MAX,
                ahead: None,
                read_below: u64::MAX,
            };
            for entry in files {
                if !seen.insert(entry.meta_lba) {
                    continue;
                }
                if halt.is_some_and(|h| h.is_cancelled()) {
                    return Err(Error::Halted);
                }
                let mut aeds = Vec::new();
                let extents = match fs
                    .extents_abs_noting(reader, entry.meta_lba, &mut aeds)
                    .map_err(Error::from)
                {
                    Ok(extents) => extents,
                    Err(e) if fatal_read_of(reader, &e) => return Err(e),
                    // Its bytes sit in the File Entry itself: no sector to key.
                    Err(Error::UdfEmbeddedData) => continue,
                    Err(e) => {
                        tracing::warn!(
                            target: "freemkv::css",
                            file = %entry.name,
                            code = e.code(),
                            "css: VOB cannot be located; its sectors are keyed only if a key verifies"
                        );
                        unlisted = true;
                        // A walk that fails may have read its whole chain.
                        listed += FAILED_WALK;
                        Vec::new()
                    }
                };
                // A failed walk is charged too; many File Entries can share one long chain.
                fs.charge_aeds(&mut aed_sectors, aeds.len())?;
                // Holes count too: a crafted disc can list nothing else.
                listed += extents.len();
                if listed > MAX_WALK_RANGES {
                    return Err(Error::unread(fs.metadata_start()));
                }
                group
                    .spans
                    .extend(extents.iter().filter(|e| e.recorded).map(|e| Extent {
                        start_lba: e.lba,
                        sector_count: u64::from(e.len).div_ceil(2048) as u32,
                    }));
            }
            if group.spans.is_empty() {
                continue;
            }
            match key_group(&groups, &group, reader, halt, &mut left)? {
                Keyed::Key(title_key) => group.keys = DecryptKeys::Css { title_key },
                Keyed::Open { suspect } => group.suspect = suspect,
                Keyed::Locked {
                    packs,
                    proven,
                    cut,
                    sample,
                } => {
                    group.suspect = proven;
                    let sample = sample.filter(|_| kept < KEPT_SAMPLES);
                    kept += usize::from(sample.is_some());
                    pending.push((groups.len(), packs, cut, sample));
                }
            }
            if kind == 0 {
                titles.insert(set, groups.len());
            }
            groups.push(group);
        }
        // Every key of the disc is known now, the later groups' too.
        for (i, packs, cut, sample) in pending {
            let group = &groups[i];
            let sample = match sample {
                Some(s) => s,
                None => match sample_scrambled(reader, &group.spans, halt) {
                    Err(e) if !cut && packs.is_empty() => return Err(e),
                    read => survivable(read, reader)?.unwrap_or_default(),
                },
            };
            let Some(title_key) = first_opening(&groups, group, |k| opens(k, &sample, &packs))
            else {
                // No proof that a key is missing: its packs are keyed, counted or refused when read.
                if cut {
                    continue;
                }
                return Err(refuse(group));
            };
            tracing::info!(
                target: "freemkv::css",
                file = %group.name,
                "css: no key cracked; keyed with a later file's key, verified on its own sectors"
            );
            groups[i].keys = DecryptKeys::Css { title_key };
        }
        if fs.listing_incomplete() {
            tracing::warn!(target: "freemkv::css", "css: the file list is incomplete; packs of a VOB it hides are keyed only if a key verifies");
        }
        Ok(Self {
            groups,
            hidden: unlisted.then(Hidden::default),
            unopened: 0,
        })
    }

    // No key scan reads past the disc's last sector; 0 is an unknown capacity.
    pub(crate) fn end_at(&mut self, sectors: u32) {
        if sectors != 0
            && let Some(hidden) = self.hidden.as_mut()
        {
            hidden.end = u64::from(sectors);
        }
    }

    // Marked packs no key opened, blanked since the last call.
    pub(crate) fn take_unopened(&mut self) -> u64 {
        std::mem::take(&mut self.unopened)
    }

    /// Every VOB file's sectors as sorted, merged `(start_lba, sector_count)` ranges:
    /// the DVD whole-disc content map (menus included, unlike the title-only
    /// [`Disc::encrypted_content_ranges`](crate::Disc::encrypted_content_ranges)).
    pub(crate) fn content_ranges(&self) -> Vec<(u32, u32)> {
        let mut ranges: Vec<_> = self
            .groups
            .iter()
            .flat_map(|g| &g.spans)
            .filter(|e| e.sector_count > 0)
            .map(|e| (e.start_lba, e.sector_count))
            .collect();
        ranges.sort_by_key(|r| r.0);
        crate::udf::merge_ranges(&ranges)
    }

    // Preserve first-match ownership when damaged metadata has overlapping spans.
    fn group_at(&self, at: u64) -> Option<usize> {
        self.groups.iter().position(|g| {
            g.spans.iter().any(|e| {
                at >= u64::from(e.start_lba)
                    && at < u64::from(e.start_lba) + u64::from(e.sector_count)
            })
        })
    }

    // Owner of `at` and the first later LBA where it could change: the end of the
    // owner's covering span, or the start of any span a first-match owner would beat.
    fn owner_until(&self, at: u64) -> (Option<usize>, u64) {
        let owner = self.group_at(at);
        let mut limit = u64::MAX;
        for (i, g) in self.groups.iter().enumerate() {
            if owner.is_some_and(|o| i > o) {
                break;
            }
            for e in &g.spans {
                let (s, n) = (u64::from(e.start_lba), u64::from(e.sector_count));
                if s > at {
                    limit = limit.min(s);
                } else if owner == Some(i) && at < s + n {
                    limit = limit.min(s + n);
                }
            }
        }
        (owner, limit)
    }

    // Maximal runs `(start, end, owner)` of consecutive sectors with one owner.
    fn runs(&self, lba: u32, sectors: usize) -> Vec<(usize, usize, Option<usize>)> {
        let mut out = Vec::new();
        let mut start = 0;
        while start < sectors {
            let (owner, mut limit) = self.owner_until(u64::from(lba) + start as u64);
            let mut end;
            loop {
                end = (limit - u64::from(lba)).min(sectors as u64) as usize;
                if end >= sectors {
                    break;
                }
                let (o, l) = self.owner_until(u64::from(lba) + end as u64);
                if o != owner {
                    break;
                }
                limit = l;
            }
            out.push((start, end, owner));
            start = end;
        }
        out
    }

    #[cfg(test)]
    pub(crate) fn decrypt(
        &mut self,
        lba: u32,
        buf: &mut [u8],
        fallback: &mut DecryptKeys,
    ) -> Result<()> {
        self.decrypt_scanning(lba, buf, fallback, &mut |_| {
            Ok(Search {
                key: None,
                looked: true,
                missed: false,
                tried: 0,
                marks: Default::default(),
            })
        })
    }

    // Decrypts `buf`, read at `lba`, each run under its file's key. `scan` looks for the key
    // of a file whose sample was clear, from the extents it is given.
    pub(crate) fn decrypt_scanning(
        &mut self,
        lba: u32,
        buf: &mut [u8],
        fallback: &mut DecryptKeys,
        scan: &mut KeyScan<'_>,
    ) -> Result<()> {
        // What a failed read left is not counted: it is repeated.
        self.unopened = 0;
        // Clear sectors belong to the same run: the CSS seam self-gates and
        // keeps its bounded retry cadence until the owner changes.
        for (start, end, owner) in self.runs(lba, buf.len() / 2048) {
            let at = lba.saturating_add(start as u32);
            let run = &mut buf[start * 2048..end * 2048];
            match owner {
                Some(i) => {
                    if matches!(self.groups[i].keys, DecryptKeys::None) {
                        self.key_from_run(i, at, run, fallback, scan)?;
                    }
                    if let DecryptKeys::Css { title_key } = &mut self.groups[i].keys {
                        let sealed = super::descramble_checked(run, title_key);
                        if sealed > 0 {
                            tracing::warn!(target: "freemkv::css", file = %self.groups[i].name, lba = at, packs = sealed, "css: the file's key does not open these packs; they are blanked and counted as lost");
                            self.unopened += sealed;
                        }
                    }
                }
                None if self.hidden.is_some() => {
                    self.decrypt_hidden(at, run, fallback, scan)?;
                }
                None => {
                    crate::decrypt::decrypt_sectors(run, fallback)?;
                }
            }
        }
        Ok(())
    }

    // Group `i` has no key, and `run`, read at `at`, may hold marked packs: keyed from their own
    // crib, a recovered key that verifies on them, or a scan of the file. Else packs taken as
    // scrambled are blanked and counted; only proven ciphertext with no key met is refused.
    fn key_from_run(
        &mut self,
        i: usize,
        at: u32,
        run: &mut [u8],
        fallback: &DecryptKeys,
        scan: &mut KeyScan<'_>,
    ) -> Result<()> {
        let marks = Marks::of(run);
        if marks.none() || marks.proven_plain() {
            return Ok(());
        }
        let group = &self.groups[i];
        let mut key = super::crack_buffer(run).flatten();
        if key.is_none() {
            key = first_opening(&self.groups, group, |k| {
                verify_most(k, run) == Verdict::Pass
            });
            if key.is_some() {
                tracing::info!(
                    target: "freemkv::css",
                    file = %group.name,
                    "css: scrambled packs keyed with a verified key from another file"
                );
            } else if marks.verdict() == Verdict::Pass {
                return Ok(());
            } else {
                key = group.ahead.filter(|k| opens_most(k, run));
            }
        }
        if key.is_none() {
            // Taken as scrambled: counted when no key opens them.
            let sealed = marks.scrambled()
                || group.suspect
                || held_keys(&self.groups, fallback).next().is_some();
            // Another pack of the file may still give its key: one after the first marked one
            // here, else one shortly before it.
            let first = run
                .chunks(2048)
                .position(|s| super::scrambled_at(s).is_some())
                .unwrap_or(0);
            let from = at.saturating_add(first as u32);
            let rest = super::extents_from(&group.spans, from);
            let left: u64 = rest.iter().map(|e| u64::from(e.sector_count)).sum();
            let limit = if sealed {
                group.sealed_below
            } else {
                group.scan_below
            };
            if left > limit {
                if sealed {
                    self.unopened += blank_sealed(run, true);
                }
                return Ok(());
            }
            let below = left.saturating_sub(u64::from(super::MAX_TRIES));
            let usable = |k: &[u8; 5]| opens_most(k, run);
            let got = scan(&rest)?;
            let (mut looked, mut proven) = (got.looked, got.marks.proven_cipher());
            let read_below = (got.key.is_none() && !got.missed).then_some(below);
            let mut met = got.key;
            key = met.filter(usable);
            if key.is_none() {
                // Sectors an earlier scan ahead read whole, with no key in them, are not read again.
                let max = group
                    .read_below
                    .checked_sub(left)
                    .map_or(super::MAX_TRIES, |n| {
                        n.min(u64::from(super::MAX_TRIES)) as u32
                    });
                let got = scan(&super::extents_before(&group.spans, from, max))?;
                looked &= got.looked;
                proven |= got.marks.proven_cipher();
                key = got.key.filter(usable);
                met = met.or(got.key);
            }
            if key.is_none() {
                met = met.or(group.ahead);
                if sealed && looked && proven && met.is_none() {
                    return Err(refuse(group));
                }
                // What the scans met settles what the packs in hand are.
                let seen = proven || met.is_some();
                let sealed = sealed || seen;
                if sealed {
                    let packs = blank_sealed(run, true);
                    tracing::warn!(target: "freemkv::css", file = %group.name, lba = from, packs, looked, "css: no key found opens these scrambled packs; they are blanked and counted as lost");
                    self.unopened += packs;
                } else {
                    tracing::warn!(target: "freemkv::css", file = %group.name, lba = from, looked, "css: a pack is marked scrambled, but no key was found for it and nothing shows it is; passed as it is");
                }
                // The next scan waits until the copy is past the sectors this one tried.
                let group = &mut self.groups[i];
                group.suspect |= seen;
                if sealed {
                    group.sealed_below = below;
                } else {
                    group.scan_below = below;
                }
                group.ahead = met;
                if let Some(read_below) = read_below {
                    group.read_below = read_below;
                }
                return Ok(());
            }
        }
        if let Some(title_key) = key {
            self.groups[i].keys = DecryptKeys::Css { title_key };
        }
        Ok(())
    }

    // `run`, read at `at`, belongs to no listed file of a disc with an incomplete file list. Its
    // marked packs take a key only when no check speaks against it; else they are blanked and
    // counted, or on a disc with no sign of CSS stay as they are.
    fn decrypt_hidden(
        &mut self,
        at: u32,
        run: &mut [u8],
        fallback: &DecryptKeys,
        scan: &mut KeyScan<'_>,
    ) -> Result<()> {
        let marks = Marks::of(run);
        if marks.none() || marks.verdict() == Verdict::Pass {
            return Ok(());
        }
        let from = u64::from(at);
        let (_, next_owner) = self.owner_until(from);
        let Some(hidden) = self.hidden.as_mut() else {
            return Ok(());
        };
        let end = next_owner.min(hidden.end);
        let verifies = |k: &[u8; 5]| verify_key(k, run.chunks(2048)) == Verdict::Pass;
        let own = |o: Option<(&u64, &(u64, [u8; 5]))>| {
            o.map(|(_, o)| *o).filter(|o| o.0 == end).map(|o| o.1)
        };
        // In the gap it opened, not failing is enough for a key; anywhere else it must verify.
        let below = hidden.opened.range(..=from).next_back();
        let near = own(below)
            .or_else(|| own(hidden.opened.range(from..).next()))
            .filter(|_| from < end);
        let carried = match near {
            Some(k) => Some(k).filter(|k| fits(k, run)),
            None => below
                .or_else(|| hidden.opened.iter().next())
                .map(|(_, o)| o.1)
                .filter(verifies),
        };
        let mut found = match carried {
            Some(_) => None,
            None => super::crack_buffer(run).flatten(),
        };
        let cribbed = found.is_some();
        let mut key = carried.or(found.filter(|k| fits(k, run)));
        if key.is_none() && found.is_none() {
            key = held_keys(&self.groups, fallback).find(verifies);
        }
        let (mut scanned, mut missed) = (false, false);
        if key.is_none() && found.is_none() && from < end {
            let seen = hidden.scans.range(..=from).next_back().map(|(_, s)| *s);
            found = match seen.filter(|s| from < s.0) {
                Some((_, k)) => k,
                None if hidden.scans.len() >= MAX_PLACES => None,
                None => {
                    let reach = end.min(from + u64::from(super::MAX_TRIES));
                    // An earlier scan that starts within reach answers for the rest.
                    let next = hidden
                        .scans
                        .range(from..reach)
                        .next()
                        .map(|(&a, s)| (a, s.1));
                    let to = next.map_or(reach, |n| n.0);
                    let got = scan(&[Extent {
                        start_lba: at,
                        sector_count: (to - from) as u32,
                    }])?;
                    hidden.proven |= got.marks.proven_cipher() || got.key.is_some();
                    let until = got.key.map_or(to, |_| from + u64::from(got.tried.max(1)));
                    let k = got.key.or(next.and_then(|n| n.1));
                    hidden.scans.insert(from, (until, k));
                    scanned = true;
                    missed = got.missed;
                    k
                }
            };
            key = found.filter(|k| fits(k, run));
        }
        let opened = match key {
            Some(title_key) => {
                // A pack that was plain under stray bits is put back; one the key does not open
                // is blanked and counted.
                let mut last = title_key;
                let left = super::descramble_checked(run, &mut last);
                let mut starts = vec![(0, title_key)];
                // A key changed inside the run holds for certain only on its last pack.
                if last != title_key {
                    starts.push((run.len() / 2048 - 1, last));
                }
                Some((starts, left))
            }
            None => {
                let mut keys: Vec<[u8; 5]> = near.into_iter().chain(found).collect();
                if cribbed {
                    add_crib_keys(run, &mut keys);
                }
                open_packs(run, &keys)?
            }
        };
        let Some((starts, left)) = opened else {
            // Stray bits on a disc with no sign of CSS are no loss.
            let lost = marks.scrambled()
                || hidden.proven
                || held_keys(&self.groups, fallback).next().is_some();
            let packs = if lost { blank_sealed(run, true) } else { 0 };
            if scanned && lost {
                tracing::warn!(target: "freemkv::css", lba = at, packs, missed, "css: packs of a VOB missing from the file list yield no key; they are blanked and counted as lost");
            } else if scanned {
                tracing::warn!(target: "freemkv::css", lba = at, missed, "css: packs of a VOB missing from the file list yield no key, and nothing shows they are scrambled; passed as they are");
            }
            self.unopened += packs;
            return Ok(());
        };
        // Packs a key opened are proof of CSS.
        hidden.proven = true;
        for (i, k) in starts {
            let lba = from + i as u64;
            if hidden.opened.len() < MAX_PLACES
                && own(hidden.opened.range(..=lba).next_back()) != Some(k)
            {
                hidden.opened.insert(lba, (end, k));
            }
        }
        self.unopened += left;
        Ok(())
    }
}

// Places remembered of each kind; a real disc has a few per hidden VOB.
const MAX_PLACES: usize = 1 << 16;

// Keys tried on one run: it touches few VOBs.
const RUN_KEYS: usize = 4;

// Adds to `keys` the key of each crib in `run` that none of them shows.
fn add_crib_keys(run: &[u8], keys: &mut Vec<[u8; 5]>) {
    for s in run.chunks(2048) {
        if keys.len() >= RUN_KEYS {
            break;
        }
        let Some(at) = super::scrambled_at(s) else {
            continue;
        };
        if !keys.iter().any(|k| passed(k, s).is_some_and(|p| p.1)) {
            keys.extend(super::crack_pack_at(s, at));
        }
    }
}

// Opens the marked packs of `run` that one of `keys` is proven on, and those between such packs
// or beside one with no pack in between that the key fails on. Where each key begins and the
// packs no key opens, blanked; `None` when no key is proven on any.
fn open_packs(run: &mut [u8], keys: &[[u8; 5]]) -> Result<Option<(Starts, u64)>> {
    // One check passes by chance in about 1 pack in 10,000. A key is proven where its crib shows,
    // or by MIN_PASSES checks in a stretch it never fails.
    let judge = |k: &[u8; 5]| {
        let mut of: Vec<Option<usize>> = run
            .chunks(2048)
            .map(|s| match raw_verdict([s]) {
                Verdict::Pass => Some(0),
                _ => passed(k, s).map(|(n, crib)| if crib { MIN_PASSES } else { n }),
            })
            .collect();
        for stretch in of.split_mut(|n| n.is_none()) {
            if stretch.iter().flatten().sum::<usize>() < MIN_PASSES {
                stretch.fill(Some(0));
            }
        }
        of
    };
    let of: Vec<_> = keys.iter().map(judge).collect();
    // Per pack: the key proven on it, and the keys that fail on it (bit n: `keys[n]`).
    let judged: Vec<(Option<usize>, u8)> = (0..run.len() / 2048)
        .map(|i| {
            let proven = of.iter().position(|of| of[i].is_some_and(|n| n > 0));
            let fails = of
                .iter()
                .enumerate()
                .filter(|(_, of)| of[i].is_none())
                .fold(0u8, |fails, (k, _)| fails | (1 << k));
            (proven, fails)
        })
        .collect();
    if judged.iter().all(|j| j.0.is_none()) {
        return Ok(None);
    }
    // The nearest proven key on one side of each pack, and the keys that fail from there to it.
    let side = |order: &mut dyn Iterator<Item = usize>| {
        let mut out: Vec<(Option<usize>, u8)> = vec![(None, 0); judged.len()];
        let mut near: (Option<usize>, u8) = (None, 0);
        for i in order {
            near = match judged[i] {
                (Some(k), _) => (Some(k), 0),
                (None, fails) => (near.0, near.1 | fails),
            };
            out[i] = near;
        }
        out
    };
    let before = side(&mut (0..judged.len()));
    let after = side(&mut (0..judged.len()).rev());
    let mut starts = Starts::new();
    let mut left = 0;
    for (i, s) in run.chunks_mut(2048).enumerate() {
        if super::scrambled_at(s).is_none() || raw_verdict([&*s]) == Verdict::Pass {
            continue;
        }
        let key = match (before[i], after[i]) {
            ((Some(b), _), (Some(a), _)) if a != b => None,
            ((b, fb), (a, fa)) => a.or(b).filter(|k| (fb | fa) & (1 << k) == 0),
        };
        match key.map(|k| keys[k]) {
            // One pack at a time: a key found in one must not carry to the next.
            Some(title_key) => {
                crate::decrypt::decrypt_sectors(s, &mut DecryptKeys::Css { title_key })?;
                if starts.last().map(|s| s.1) != Some(title_key) {
                    starts.push((i, title_key));
                }
            }
            None => {
                s.fill(0);
                left += 1;
            }
        }
    }
    Ok(Some((starts, left)))
}

// Sample batches spread across a group's spans when verifying a borrowed key.
const SAMPLE_BATCHES: u32 = 8;

// What a scan that finds no key costs the shared budget, per sector: a scan that finds one costs 1.
const FRUITLESS_COST: u32 = 8;

// Sectors a group's crack scan may always read, however little of the shared budget is left.
// A key it misses is found when the copy reads the group.
const MIN_SCAN: u32 = 1024;

// Samples kept for the second look at locked groups (1 MiB each); later ones are read again.
const KEPT_SAMPLES: usize = 16;

// The first recovered key, in `candidates` order, that `opens` packs of `group`.
fn first_opening(
    groups: &[Group],
    group: &Group,
    opens: impl FnMut(&[u8; 5]) -> bool,
) -> Option<[u8; 5]> {
    candidates(groups, group).into_iter().find(opens)
}

// Whether `key` opens a group: judged on the sample spread over it, else on the packs its crack
// scan met. Failing more than a few packs of the sample rules the key out.
fn opens(key: &[u8; 5], sample: &[u8], packs: &[u8]) -> bool {
    match verify_most(key, sample) {
        Verdict::Pass => true,
        Verdict::Fail => false,
        Verdict::Inconclusive => verify_most(key, packs) == Verdict::Pass,
    }
}

// What is known of a group's key before the copy reads it.
enum Keyed {
    Key([u8; 5]),
    // None yet: clear so far or, when `suspect`, not settled. Judged as it is read.
    Open {
        suspect: bool,
    },
    // None of the keys so far opens it; some of its packs. `proven`: its scan saw scrambling, or
    // read too little to rule it out (kept as `suspect`). `cut`: the scan stopped short or met
    // only a few such packs, so no key for it is no refusal.
    Locked {
        packs: Vec<u8>,
        proven: bool,
        cut: bool,
        // Its sample, unless that could not be read.
        sample: Option<Vec<u8>>,
    },
}

// A group's key: its obvious key if it verifies, its own crack, else another recovered key that
// opens it (`DiscKeys::new` tries the later ones on a `Locked` group). `left` is the disc's scan
// budget.
fn key_group(
    groups: &[Group],
    group: &Group,
    reader: &mut dyn SectorSource,
    halt: Option<&Halt>,
    left: &mut u32,
) -> Result<Keyed> {
    let obvious = group.relative.and_then(|r| css_key(&groups[r].keys));
    let mut sample = None;
    if let Some(key) = obvious {
        // An unreadable sample proves no key: the crack below decides.
        let read = sample_scrambled(reader, &group.spans, halt);
        sample = survivable(read, reader)?;
        let verifies = |s: &Vec<u8>| verify_key(&key, s.chunks(2048)) == Verdict::Pass;
        if sample.as_ref().is_some_and(verifies) {
            tracing::info!(
                target: "freemkv::css",
                file = %group.name,
                from = %groups[group.relative.unwrap_or_default()].name,
                "css: keyed with its title set's key, verified on its own sectors"
            );
            return Ok(Keyed::Key(key));
        }
    }
    // Not divided by `FRUITLESS_COST`: a group given less than `MAX_TRIES` counts as cut short. So
    // a disc's fruitless scans may read almost twice `MAX_TRIES`, and `MIN_SCAN` more per group.
    let budget = (*left).clamp(MIN_SCAN, super::MAX_TRIES);
    let scan = super::crack_key_scan(reader, &group.spans, CRACK_BATCH_SECTORS, halt, budget);
    let few = scan.few();
    let cost = match scan.outcome {
        super::CrackOutcome::Cracked(_) => scan.tried,
        _ => scan.tried.saturating_mul(FRUITLESS_COST),
    };
    *left = left.saturating_sub(cost);
    // It stopped at less than a lone group's budget: what it did not find proves nothing.
    let cut = budget < super::MAX_TRIES && scan.tried >= budget;
    let proven = match scan.outcome {
        super::CrackOutcome::Cracked(state) => return Ok(Keyed::Key(state.title_key)),
        super::CrackOutcome::Halted => return Err(Error::Halted),
        super::CrackOutcome::Unreadable(e) if fatal_read_of(reader, &e) => return Err(e),
        // Too little read to prove a key: damage stays a counted hole, and
        // `decrypt_scanning` still keys, counts or refuses any scrambled pack it reads.
        super::CrackOutcome::Unreadable(e) => {
            tracing::warn!(
                target: "freemkv::css",
                file = %group.name,
                code = e.code(),
                "css: key sample unreadable; scrambled packs are keyed, counted or refused when read"
            );
            if !cut {
                return Ok(Keyed::Open { suspect: true });
            }
            true
        }
        // Clear so far: a scrambled sector read later is keyed then (see `decrypt_scanning`).
        super::CrackOutcome::Unencrypted if !cut => return Ok(Keyed::Open { suspect: false }),
        super::CrackOutcome::Unencrypted => false,
        super::CrackOutcome::ScrambledUncracked => true,
    };
    // A scan that lost most of its sectors proves no key missing. One refused as CSS-locked does.
    let cut = cut || few || (scan.lost && !scan.locked);
    let sample = match sample {
        Some(s) => Some(s),
        None => match sample_scrambled(reader, &group.spans, halt) {
            // Nothing to judge another file's key on.
            Err(e) if !cut && scan.packs.is_empty() => return Err(e),
            // When it cannot be read, the packs the crack scan kept judge it.
            read => survivable(read, reader)?,
        },
    };
    let judged = sample.as_deref().unwrap_or_default();
    if !proven && judged.is_empty() && scan.packs.is_empty() {
        return Ok(Keyed::Open { suspect: false });
    }
    if let Some(key) = first_opening(groups, group, |k| opens(k, judged, &scan.packs)) {
        tracing::info!(
            target: "freemkv::css",
            file = %group.name,
            "css: no key cracked; keyed with another file's key, verified on its own sectors"
        );
        return Ok(Keyed::Key(key));
    }
    Ok(Keyed::Locked {
        packs: scan.packs,
        proven,
        cut,
        sample,
    })
}

fn css_key(keys: &DecryptKeys) -> Option<[u8; 5]> {
    match keys {
        DecryptKeys::Css { title_key } => Some(*title_key),
        _ => None,
    }
}

// Every key the disc has given so far: `fallback`, then each group's.
fn held_keys(groups: &[Group], fallback: &DecryptKeys) -> impl Iterator<Item = [u8; 5]> {
    let own = groups.iter().filter_map(|g| css_key(&g.keys));
    css_key(fallback).into_iter().chain(own)
}

// Keys to test on `group`'s packs: its relative's, then every other group's nearest VTS
// first, once each.
fn candidates(groups: &[Group], group: &Group) -> Vec<[u8; 5]> {
    let mut order: Vec<usize> = (0..groups.len()).collect();
    order.sort_by_key(|&i| {
        (
            Some(i) != group.relative,
            groups[i].vts.abs_diff(group.vts),
            groups[i].vts,
            i,
        )
    });
    let mut out: Vec<[u8; 5]> = Vec::new();
    for key in order.into_iter().filter_map(|i| css_key(&groups[i].keys)) {
        if !out.contains(&key) {
            out.push(key);
        }
    }
    out
}

// The refusal for a file's scrambled sectors no recovered key opens.
fn refuse(group: &Group) -> Error {
    tracing::warn!(
        target: "freemkv::css",
        file = %group.name,
        "css: scrambled sectors yield no key and no recovered key verifies on them"
    );
    Error::WholeDiscKeyMissing
}

// Scrambled packs from every sector of a small group, span by span, else from
// `SAMPLE_BATCHES` batches spread evenly across `spans`. A Stop halts; a read error is
// propagated only when no batch could be read, as the crack does; a CSS-locked one is none.
fn sample_scrambled(
    reader: &mut dyn SectorSource,
    spans: &[Extent],
    halt: Option<&Halt>,
) -> Result<Vec<u8>> {
    let batch = u32::from(CRACK_BATCH_SECTORS);
    let total: u64 = spans.iter().map(|e| u64::from(e.sector_count)).sum();
    // `(lba, sectors)` reads, none crossing out of its span.
    let mut reads = Vec::new();
    if total <= u64::from(batch * SAMPLE_BATCHES) {
        for span in spans {
            for off in (0..span.sector_count).step_by(batch as usize) {
                let n = (span.sector_count - off).min(batch);
                reads.push((span.start_lba.saturating_add(off), n));
            }
        }
    } else {
        let room = total - u64::from(batch);
        for k in 0..u64::from(SAMPLE_BATCHES) {
            // The span holding offset `off`, and how far into it.
            let mut off = k * room / u64::from(SAMPLE_BATCHES - 1);
            let Some(span) = spans.iter().find(|e| {
                let hit = off < u64::from(e.sector_count);
                if !hit {
                    off -= u64::from(e.sector_count);
                }
                hit
            }) else {
                continue;
            };
            let n = (u64::from(span.sector_count) - off).min(u64::from(batch)) as u32;
            reads.push((span.start_lba.saturating_add(off as u32), n));
        }
    }
    let mut out = Vec::new();
    let mut buf = vec![0u8; batch as usize * 2048];
    let (mut read, mut first_err) = (false, None);
    for (lba, n) in reads {
        if halt.is_some_and(|h| h.is_cancelled()) {
            return Err(Error::Halted);
        }
        match reader.read_sectors(lba, n as u16, &mut buf[..n as usize * 2048], true) {
            Ok(got) => {
                read = true;
                let usable = (got / 2048).min(n as usize);
                for s in buf[..usable * 2048].chunks(2048) {
                    if super::scrambled_at(s).is_some() {
                        out.extend_from_slice(s);
                    }
                }
            }
            Err(Error::Halted) => return Err(Error::Halted),
            Err(e) if fatal_read_of(reader, &e) => return Err(e),
            Err(e) if e.scsi_sense().is_some_and(|s| s.is_css_locked()) => {}
            Err(e) => {
                first_err.get_or_insert(e);
            }
        }
    }
    match first_err {
        Some(e) if !read => Err(e),
        _ => Ok(out),
    }
}

// A VOB's key group, ordered titles, then menus, then `VIDEO_TS.VOB`; `None` for any
// other file.
fn vob_group_of(name: &str) -> Option<(u8, String)> {
    let up = name.to_ascii_uppercase();
    if !up.ends_with(".VOB") {
        return None;
    }
    if up == "VIDEO_TS.VOB" {
        return Some((2, up));
    }
    let vts = vts_group_of(&up)?;
    Some((u8::from(!is_title_vob(&up)), vts))
}

/// DVD VTS group key for a `VTS_xx_*` file name, else `None`. e.g.
/// `VTS_01_1.VOB` → `Some("VTS_01")`. Case-insensitive on the prefix.
pub(crate) fn vts_group_of(name: &str) -> Option<String> {
    let up = name.to_ascii_uppercase();
    let rest = up.strip_prefix("VTS_")?;
    // rest like "01_1.VOB" — take the 2-digit group number.
    let group = rest.split('_').next()?;
    if group.len() == 2 && group.bytes().all(|b| b.is_ascii_digit()) {
        Some(format!("VTS_{group}"))
    } else {
        None
    }
}

/// True for a title VOB (`VTS_xx_1.VOB`..`_9.VOB`): a title set's VOBs share one CSS key. A menu
/// VOB (`VTS_xx_0.VOB`) and `VIDEO_TS.VOB` are keyed apart from them (see [`DiscKeys::new`]).
pub(crate) fn is_title_vob(name: &str) -> bool {
    let up = name.to_ascii_uppercase();
    if !up.ends_with(".VOB") {
        return false;
    }
    // VTS_xx_y.VOB → y is the part number; 0 = menu, 1..9 = title.
    let stem = up.trim_end_matches(".VOB");
    match stem.rsplit_once('_') {
        Some((_, part)) => part.len() == 1 && matches!(part.as_bytes()[0], b'1'..=b'9'),
        None => false,
    }
}

#[cfg(test)]
#[path = "disc_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "disc/budget_tests.rs"]
mod budget_tests;
