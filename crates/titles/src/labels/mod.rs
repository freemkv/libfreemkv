//! Stream label extraction from BD-J disc files.
//!
//! Each parser module represents one BD-J authoring framework. To add a
//! new format:
//!   1. Create `myformat.rs` in this folder
//!   2. Implement `pub fn detect(reader: &mut dyn SectorRead, udf: &UdfFs) -> bool`
//!   3. Implement `pub fn parse(reader: &mut dyn SectorRead, udf: &UdfFs) -> Option<ParseResult>`
//!      (set [`ParseResult::confidence`] to drive tie-breaking)
//!   4. Add `mod myformat;` below and one line to `PARSERS` array. A parser that wants the
//!      playlists of the title scan takes `&Playlists` too, as `deluxe` does

mod bdj_feature;
mod class_reader;
mod criterion;
mod ctrm;
mod dbp;
mod deluxe;
mod fox;
#[cfg(test)]
mod harness;
mod jar;
mod mpls_universal;
mod paramount;
mod pixelogic;
mod png_filenames;
mod text;
mod vocab;

use crate::language::{same_code, same_language};
use crate::mpls::Playlists;
use crate::names::generate_audio_label;
use crate::text::truncate_str;
use crate::{AudioChannels, Codec, CodecKind, DiscTitle, Stream, xml};
use std::collections::{HashMap, HashSet};
use udf::{SectorRead, UdfFs};

pub use crate::{FeaturePlaylistHint, LabelPurpose, LabelQualifier, audio_codec_label};

/// The one elementary stream a label describes, named the way the disc names
/// it: a PID inside a clip. A PID is only unique within one clip — two
/// unrelated `.m2ts` files both open their first audio at 0x1100 — so the clip
/// is part of the identity, not decoration.
///
/// A label that carries one needs no ordinal, no sequence and no guess.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct StreamId {
    /// Clip filename without extension (e.g. "00294"), matching
    /// [`crate::Clip::clip_id`].
    pub clip_id: String,
    /// MPEG-TS PID of the elementary stream within that clip.
    pub pid: u16,
}

/// A stream label extracted from disc config files.
#[derive(Debug, Clone)]
pub(crate) struct StreamLabel {
    /// Which elementary stream this label describes, when its source stated it.
    ///
    /// `Some` for MPLS-derived labels, and for Deluxe labels bound to the playlist
    /// their title wrapper names. `None` for a label that names only an STN slot: it binds
    /// through the language-sequence anchor or by that slot. This says how a label binds, not
    /// where it came from: see [`ParseResult::evidence`].
    pub stream_id: Option<StreamId>,
    /// STN index (1-based). Binding reads it only when `stream_id` is `None`; on a label
    /// with an id it is for display order alone.
    pub stream_number: u16,
    /// Audio or Subtitle
    pub stream_type: StreamLabelType,
    /// ISO 639-2 language code
    pub language: String,
    /// Display name (e.g. "Commentary", "Descriptive Audio")
    pub name: String,
    /// Stream purpose
    pub purpose: LabelPurpose,
    /// Additional qualifier
    pub qualifier: LabelQualifier,
    /// Codec hint from config (e.g. "TrueHD", "Dolby Digital", "Dolby Atmos")
    pub codec_hint: String,
    /// Regional variant (e.g. "US", "UK", "Castilian", "Canadian")
    pub variant: String,
}

impl StreamLabel {
    // A label for STN slot `stream_number` of one list that states nothing but a language.
    fn slot(stream_type: StreamLabelType, stream_number: u16, language: impl Into<String>) -> Self {
        StreamLabel {
            stream_id: None,
            stream_number,
            stream_type,
            language: language.into(),
            name: String::new(),
            purpose: LabelPurpose::Normal,
            qualifier: LabelQualifier::None,
            codec_hint: String::new(),
            variant: String::new(),
        }
    }
}

/// The stream list a label is for. As a number: the index in a pair of lists, and the order of labels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum StreamLabelType {
    Audio,
    Subtitle,
}

// ── Parser registry ── entries: (name, detect_fn, parse_fn); order is
// tiebreak only. `detect` takes the reader so it can inspect jar
// contents (vendor prefix / project file) instead of firing on "any jar".
type DetectFn = fn(&mut dyn SectorRead, &UdfFs) -> bool;
type ParseFn = fn(&mut dyn SectorRead, &UdfFs, &Playlists) -> Option<ParseResult>;

/// Per-parser claim of how reliable its output is. Used by the
/// registry to pick between parsers when more than one matches.
///
/// `High`: full schema extracted, no fallback or guessing. `Medium`: matched but degraded
/// (missing fields, undecoded sub-table). `Low`: the MPLS floor, menu-art language hints,
/// or a Deluxe decode that lost sync. Registry prefers `High > Medium > Low`; ties fall to
/// array order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Confidence {
    Low,
    Medium,
    High,
}

// The hint of a manifest's `<playlist>` element: its authoring id (digits only). The filename is
// formatted from the one parsed u16, so the two fields cannot disagree.
fn element_hint(element: &str) -> Option<FeaturePlaylistHint> {
    let id = digits(&xml::attr(element, "id")?);
    Some(FeaturePlaylistHint::for_playlist(id.parse().ok()?))
}

// Words of an identifier, in its own case: letter runs, also split at camelCase boundaries
// (`MainFeature_A` → Main, Feature, A).
fn name_words(s: &str) -> impl Iterator<Item = &str> {
    s.split(|c: char| !c.is_ascii_alphabetic())
        .flat_map(|part| {
            let mut rest = part;
            std::iter::from_fn(move || {
                let b = rest.as_bytes();
                let end = (1..b.len())
                    .find(|&i| b[i].is_ascii_uppercase() && b[i - 1].is_ascii_lowercase())
                    .unwrap_or(b.len());
                let (word, tail) = rest.split_at(end);
                rest = tail;
                (!word.is_empty()).then_some(word)
            })
        })
}

// The ASCII digits of `s`, in order (tolerates stray quotes/spaces/units).
fn digits(s: &str) -> String {
    s.chars().filter(|c| c.is_ascii_digit()).collect()
}

// A manifest element's stated running time: the first of `keys` holding a non-zero number of
// seconds, whole or decimal, with an optional `s`/`sec` unit. Any other form is not a time.
fn stated_duration_secs(element: &str, keys: &[&str]) -> Option<u64> {
    keys.iter().find_map(|k| {
        let v = xml::attr(element, k)?;
        let v = v.trim_matches(|c: char| c.is_whitespace() || c == '"' || c == '\'');
        let end = v.bytes().take_while(u8::is_ascii_digit).count();
        let rest = v[end..].trim();
        // Decimal seconds: the fraction is dropped.
        let unit = rest.strip_prefix('.').map_or(rest, |f| {
            f.trim_start_matches(|c: char| c.is_ascii_digit())
                .trim_start()
        });
        let known = unit.is_empty()
            || ["s", "sec", "secs", "seconds"]
                .iter()
                .any(|u| unit.eq_ignore_ascii_case(u));
        v[..end].parse().ok().filter(|&d: &u64| known && d > 0)
    })
}

/// How a parser's labels were obtained. `Structural` labels are derived from
/// disc format fields (stream tables, codec ids) and form the gap-fill floor;
/// `Authored` labels are read from authored metadata (menus, manifests, art).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EvidenceKind {
    Structural,
    Authored,
}

/// What a parser read. Without labels it still can name the feature.
#[derive(Debug, Clone)]
pub(crate) struct ParseResult {
    pub labels: Vec<StreamLabel>,
    pub confidence: Confidence,
    /// Whether these labels come from disc structure or authored metadata.
    pub evidence: EvidenceKind,
    /// The disc's authoring-named feature playlist, when this parser read it
    /// from the menu metadata. `None` for parsers that don't expose one.
    pub feature_playlist: Option<FeaturePlaylistHint>,
}

impl ParseResult {
    /// Convenience for the common "I parsed N labels with full schema
    /// coverage" case.
    pub fn high(labels: Vec<StreamLabel>) -> Self {
        Self::authored(labels, Confidence::High)
    }

    fn authored(labels: Vec<StreamLabel>, confidence: Confidence) -> Self {
        ParseResult {
            labels,
            confidence,
            evidence: EvidenceKind::Authored,
            feature_playlist: None,
        }
    }

    /// Convenience for "I matched but had to fall back on some fields".
    pub fn medium(labels: Vec<StreamLabel>) -> Self {
        Self::authored(labels, Confidence::Medium)
    }

    /// Convenience for labels that are a floor or a guess: spec-derived language and codec,
    /// menu-art hints, or a decode that lost sync. A `medium` or `high` result always wins.
    pub fn low(labels: Vec<StreamLabel>) -> Self {
        Self::authored(labels, Confidence::Low)
    }

    /// Mark these labels as structure-derived (the gap-fill floor kind).
    pub fn structural(mut self) -> Self {
        self.evidence = EvidenceKind::Structural;
        self
    }
}

const PARSERS: &[(&str, DetectFn, ParseFn)] = &[
    ("paramount", paramount::detect, |r, u, _| {
        paramount::parse(r, u)
    }),
    ("criterion", criterion::detect, |r, u, _| {
        criterion::parse(r, u)
    }),
    ("pixelogic", pixelogic::detect, |r, u, _| {
        pixelogic::parse(r, u)
    }),
    ("ctrm", ctrm::detect, |r, u, _| ctrm::parse(r, u)),
    // dbp and deluxe detect via the real `com/<vendor>/` central-directory
    // prefix (reader-backed), so they claim only their own discs. dbp goes
    // first on ties: its parse path is cheaper (constant-pool vs. bytecode).
    ("dbp", dbp::detect, |r, u, _| dbp::parse(r, u)),
    ("deluxe", deluxe::detect, deluxe::parse),
    // Fox — older discs ship a loose plain-XML `/BDMV/JAR/<id>/dcx.xml` manifest
    // with per-stream language/purpose/qualifier (High confidence). Newer Fox
    // wraps this in `com/foxbd` bytecode; detected, not decoded.
    ("fox", fox::detect, |r, u, _| fox::parse(r, u)),
    // Universal MPLS fallback. Returns Confidence::Low so framework parsers
    // always win when they match. Closes the "no framework matched" gap (e.g.
    // HDMV-only discs) with spec-derived language + codec for every stream.
    (
        "mpls_universal",
        mpls_universal::detect,
        mpls_universal::parse,
    ),
    // Menu-graphic filename language hints (Low). AFTER mpls_universal so the
    // richer spec-derived floor wins the Low tie whenever it produces anything;
    // only chosen when even MPLS yields nothing but the menu art still names languages.
    ("png_filenames", png_filenames::detect, |r, u, _| {
        png_filenames::parse(r, u)
    }),
];

/// Search disc for config files, extract labels, apply to streams.
/// This is 100% optional — if anything fails, streams are untouched.
/// Returns the disc's authoring-designated feature playlist when a parser
/// surfaced one (`None` otherwise), so the caller can bias title selection
/// toward it. Label binding onto streams is a side effect on `titles`. A label that names its
/// stream by clip binds to a title on several clips only with [`apply_with`]: the title scan
/// alone knows which clip carries each stream.
pub fn apply<R: SectorRead + ?Sized>(
    reader: &mut R,
    udf: &UdfFs,
    titles: &mut [DiscTitle],
) -> Option<FeaturePlaylistHint> {
    apply_with(reader, udf, titles, &Playlists::default())
}

/// [`apply`] with what the title scan kept of the playlists ([`Scan::playlists`](crate::Scan)),
/// which are then not read again.
pub fn apply_with<R: SectorRead + ?Sized>(
    mut reader: &mut R,
    udf: &UdfFs,
    titles: &mut [DiscTitle],
    playlists: &Playlists,
) -> Option<FeaturePlaylistHint> {
    // Every detector and parser below shares one read of each jar.
    jar::with_jar_cache(|| apply_with_jar_cache(&mut reader, udf, titles, playlists))
}

fn apply_with_jar_cache(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    titles: &mut [DiscTitle],
    playlists: &Playlists,
) -> Option<FeaturePlaylistHint> {
    let (labels, winner_hint) =
        or_default_on_panic("label extraction panicked; streams left unlabelled", || {
            extract(reader, udf, playlists)
        });
    if !labels.is_empty() {
        apply_labels(&labels, titles, playlists);
    }
    // The feature hint rides its own pass, independent of whether any parser
    // produced labels: a jar-only disc still yields a hint. Wrapped
    // separately so a menu-walk fault can't lose an already-extracted hint.
    or_default_on_panic("feature-hint resolution panicked; no hint", || {
        resolve_feature_hint(reader, udf, winner_hint, titles, playlists)
    })
    .filter(|h| !h.is_empty())
}

// `work`'s result; when it panics, a warning that says `lost` and the empty result.
fn or_default_on_panic<T: Default>(lost: &str, work: impl FnOnce() -> T) -> T {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)).unwrap_or_else(|payload| {
        tracing::warn!(panic = %panic_message(payload.as_ref()), "{lost}");
        T::default()
    })
}

// A caught panic's message, control characters escaped (it can carry disc-derived text).
fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    let msg = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic payload");
    msg.escape_debug().to_string()
}

// The disc's feature-playlist hint: the winning parser's manifest hint when it
// carries one, else the generic BD-J menu-walk (`bdj_feature::resolve`). Kept
// separate from extraction so a hint survives an empty/absent label set.
fn resolve_feature_hint(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    winner_hint: Option<FeaturePlaylistHint>,
    titles: &[DiscTitle],
    playlists: &Playlists,
) -> Option<FeaturePlaylistHint> {
    if let Some(hint) = winner_hint.filter(|h| !h.is_empty()) {
        return Some(hint);
    }
    // Reuse the scan's parsed playlists instead of re-reading them for Tier 2.
    let known = bdj_feature::known_stats(udf, titles, playlists);
    bdj_feature::resolve(reader, udf, &known)
}

// Min streams of one type before a language sequence anchors the label
// list (see find_anchor): a 1-stream match is a coin flip (some
// single-audio menu clip always matches label #1).
const MIN_ANCHOR_STREAMS: usize = 2;

// `stream_number` meaning "no STN slot stated". STN slots are 1-based,
// so 0 is unused; only stream_id-bearing labels may carry it.
const NO_STN_SLOT: u16 = 0;

// The slot number of a title's `n`th stream (1-based) of one type. A crafted union of STN
// tables can list more than a `u16` counts: those have no slot, rather than a wrapped one.
fn slot_number(n: usize) -> u16 {
    u16::try_from(n).unwrap_or(NO_STN_SLOT)
}

// A stated feature playlist runs at least this long (seconds); a sub-minute
// stated duration is a decoy (Fox name=feature, Paramount _Start_Angle), never
// the feature. Inert when no duration is stated. Shared by fox and paramount.
const MIN_FEATURE_SECS: u64 = 60;

// The language a code states: `und` (ISO 639-2 "undetermined") states none.
fn stated(code: &str) -> &str {
    let code = code.trim();
    if code.eq_ignore_ascii_case("und") {
        ""
    } else {
        code
    }
}

// Two ISO 639-2 codes that do NOT contradict: equal (case/padding
// insensitive), or either side is empty ("unknown", never a contradiction).
fn languages_compatible(a: &str, b: &str) -> bool {
    let (a, b) = (stated(a), stated(b));
    a.is_empty() || b.is_empty() || same_language(a, b)
}

/// Stricter form of [`languages_compatible`]: both sides actually state a
/// language and they are the same. "Unknown" is not agreement.
fn languages_agree(a: &str, b: &str) -> bool {
    let (a, b) = (stated(a), stated(b));
    !a.is_empty() && same_language(a, b)
}

/// The labels that name an STN slot, by that slot (one with a StreamId binds by it instead).
/// Built once per list: a crafted disc can pair thousands of labels with thousands of streams
/// in hundreds of titles.
struct VendorSlots<'a> {
    labels: &'a [StreamLabel],
    // (type, slot) -> index into `labels`; the first label of a slot counts.
    by_slot: HashMap<(usize, u16), usize>,
    // Per type, the highest slot named, or 0. A list whose top slot is 9 describes a table
    // with at least nine slots, so a title with six streams cannot be that table.
    extent: [usize; 2],
}

impl<'a> VendorSlots<'a> {
    fn of(labels: &'a [StreamLabel]) -> Self {
        let mut by_slot = HashMap::new();
        let mut extent = [0usize; 2];
        for (i, l) in labels.iter().enumerate() {
            if l.stream_id.is_none() {
                let tag = l.stream_type as usize;
                by_slot.entry((tag, l.stream_number)).or_insert(i);
                let top = &mut extent[tag];
                *top = (*top).max(l.stream_number.into());
            }
        }
        VendorSlots {
            labels,
            by_slot,
            extent,
        }
    }

    // Index in the label list of the label occupying 1-based STN slot `n` of `stream_type`.
    fn position(&self, stream_type: StreamLabelType, n: u16) -> Option<usize> {
        self.by_slot.get(&(stream_type as usize, n)).copied()
    }

    fn label(&self, stream_type: StreamLabelType, n: u16) -> Option<&'a StreamLabel> {
        self.position(stream_type, n).map(|i| &self.labels[i])
    }
}

fn kind_of(stream_type: StreamLabelType) -> CodecKind {
    match stream_type {
        StreamLabelType::Audio => CodecKind::Audio,
        StreamLabelType::Subtitle => CodecKind::Subtitle,
    }
}

/// The (slot, PID, language) of each stream of `stream_type` in the title, in STN order, by the
/// numbers that `apply_labels` uses.
fn slots_of<'a>(
    title: &'a DiscTitle,
    playlists: &'a Playlists,
    stream_type: StreamLabelType,
) -> impl Iterator<Item = (u16, u16, &'a str)> {
    let numbers = playlists.numbers(&title.playlist, kind_of(stream_type));
    let streams = title
        .streams
        .iter()
        .filter_map(move |s| match (s, stream_type) {
            (Stream::Audio(a), StreamLabelType::Audio) => Some((a.pid, a.language.as_str())),
            (Stream::Subtitle(s), StreamLabelType::Subtitle) => Some((s.pid, s.language.as_str())),
            _ => None,
        });
    let slots = streams.zip(numbers);
    slots.map(|((pid, language), n)| (slot_number(n), pid, language))
}

// How many slots of `stream_type` the title's table has.
fn slot_count(title: &DiscTitle, playlists: &Playlists, stream_type: StreamLabelType) -> usize {
    match playlists.stream_numbers(&title.playlist, kind_of(stream_type)) {
        Some(numbers) => numbers.entries,
        None => slots_of(title, playlists, stream_type).count(),
    }
}

// Find the title the label list is actually describing, for one stream type: of the titles whose
// per-slot languages contradict the list nowhere, the one that confirms the most slots.
fn find_anchor(
    vendor: &VendorSlots<'_>,
    titles: &[DiscTitle],
    playlists: &Playlists,
    stream_type: StreamLabelType,
) -> Option<usize> {
    if vendor.by_slot.is_empty() {
        return None;
    }
    let extent = vendor.extent[stream_type as usize];
    // (slots confirmed, stream count, title index) — most confirmed wins, then
    // the longest table, then title order (the canonical one: size first).
    let mut best: Option<(Confirmed, usize, usize)> = None;
    for (idx, title) in titles.iter().enumerate() {
        let n = slot_count(title, playlists, stream_type);
        if n < MIN_ANCHOR_STREAMS || n < extent {
            continue;
        }
        // A zero-confirmation title (e.g. all-empty label languages) proves nothing.
        let Some(score) = anchor_score(vendor, title, playlists, stream_type).filter(|s| s.any > 0)
        else {
            continue;
        };
        if best.is_none_or(|(bs, bn, _)| (score, n) > (bs, bn)) {
            best = Some((score, n, idx));
        }
    }
    best.map(|(_, _, idx)| idx)
}

// How many slots of a title a label list confirms. A slot whose codes agree directly outranks
// one that only matches through a general code: `yue`, `zho` labels also fit a playlist that
// has the two the other way round.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Confirmed {
    directly: usize,
    any: usize,
}

// How strongly this title matches the vendor label list, or None if it contradicts and can't
// be the table.
fn anchor_score(
    vendor: &VendorSlots<'_>,
    title: &DiscTitle,
    playlists: &Playlists,
    stream_type: StreamLabelType,
) -> Option<Confirmed> {
    let mut confirmed = Confirmed::default();
    for (slot, _, lang) in slots_of(title, playlists, stream_type) {
        let Some(l) = vendor.label(stream_type, slot) else {
            continue; // slot the vendor list never named
        };
        if !languages_compatible(&l.language, lang) {
            return None;
        }
        if languages_agree(&l.language, lang) {
            confirmed.any += 1;
            confirmed.directly += usize::from(same_code(l.language.trim(), lang.trim()));
        }
    }
    Some(confirmed)
}

// A title's audio and subtitle table as its playlist states it, slot by slot.
fn table(t: &DiscTitle) -> impl Iterator<Item = (&str, Option<(Codec, AudioChannels)>)> {
    t.streams.iter().filter_map(|s| match s {
        Stream::Audio(a) => Some((a.language.as_str(), Some((a.codec, a.channels)))),
        Stream::Subtitle(s) => Some((s.language.as_str(), None)),
        _ => None,
    })
}

// The titles the label list describes, for one stream type: the anchor, else the longest title
// with such a stream, if it agrees; then each title with the very same stream table that runs
// half as long or shares a clip: another cut, an episode. Languages alone do not prove that.
fn tables_of(
    vendor: &VendorSlots<'_>,
    titles: &[DiscTitle],
    playlists: &Playlists,
    stream_type: StreamLabelType,
) -> Vec<usize> {
    let mut longest: Option<usize> = None;
    for (i, t) in titles.iter().enumerate() {
        if slots_of(t, playlists, stream_type).next().is_some()
            && longest.is_none_or(|l| t.duration_secs > titles[l].duration_secs)
        {
            longest = Some(i);
        }
    }
    let Some(longest) = longest.filter(|_| !vendor.by_slot.is_empty()) else {
        return Vec::new();
    };
    let extent = vendor.extent[stream_type as usize];
    // How many of the title's streams confirm the list; none for a table too short for it.
    let confirms = |i: usize| {
        let t = &titles[i];
        if slot_count(t, playlists, stream_type) < extent {
            0
        } else {
            anchor_score(vendor, t, playlists, stream_type).map_or(0, |s| s.any)
        }
    };
    let fits = confirms(longest);
    // A title this short is an extra, unless it proves more of the list than the longest one
    // (a menu loop can outlast the feature). It says nothing about other titles.
    let base = match find_anchor(vendor, titles, playlists, stream_type) {
        Some(a) if titles[a].duration_secs >= titles[longest].duration_secs / 2.0 => a,
        Some(a) if confirms(a) >= MIN_ANCHOR_STREAMS && confirms(a) > fits => return vec![a],
        _ if fits > 0 => longest,
        _ => return Vec::new(),
    };
    let half = titles[base].duration_secs / 2.0;
    let clips: HashSet<&str> = titles[base]
        .clips
        .iter()
        .map(|c| c.clip_id.as_str())
        .collect();
    let numbers = |t: usize| playlists.stream_numbers(&titles[t].playlist, kind_of(stream_type));
    let more = titles.iter().enumerate().filter(|(i, t)| {
        *i != base
            && (t.duration_secs >= half
                || t.clips.iter().any(|c| clips.contains(c.clip_id.as_str())))
            && table(t).eq(table(&titles[base]))
            && numbers(*i) == numbers(base)
    });
    std::iter::once(base).chain(more.map(|(i, _)| i)).collect()
}

// Apply a pre-extracted set of labels to titles' streams: 4 tiers, most certain first — a title
// the list describes, a PID such a title proved, StreamId, then language-checked ordinal.
fn apply_labels(labels: &[StreamLabel], titles: &mut [DiscTitle], playlists: &Playlists) {
    let vendor = VendorSlots::of(labels);
    // Clip id -> PID -> index into `labels`, harvested from the titles the list describes.
    // Keyed by the clip that carries the stream because a PID is only unique
    // within one clip: two unrelated .m2ts files both open their audio at 0x1100.
    let mut pids_by_clip: HashMap<String, HashMap<u16, usize>> = HashMap::new();
    let mut tables: [HashSet<usize>; 2] = Default::default();
    for stream_type in [StreamLabelType::Audio, StreamLabelType::Subtitle] {
        for idx in tables_of(&vendor, titles, playlists, stream_type) {
            tables[stream_type as usize].insert(idx);
            let title = &titles[idx];
            let clips = crate::title_clips(title, playlists);
            for (slot, pid, _) in slots_of(title, playlists, stream_type) {
                let Some(pos) = vendor.position(stream_type, slot) else {
                    continue;
                };
                // A stream whose clip is unknown proves nothing about another title's.
                if let Some(clips) = &clips {
                    let of_clip = pids_by_clip.entry(clips.clip(pid).to_string());
                    // The first title, the anchor, wins.
                    of_clip.or_default().entry(pid).or_insert(pos);
                }
            }
            tracing::info!(
                stream_type = ?stream_type,
                playlist = ?title.playlist,
                slots = slot_count(title, playlists, stream_type),
                "label list anchored to a title by its stream-language sequence",
            );
        }
    }

    // Labels that name their own stream, indexed by that name. The id was read from the STN
    // table of a playlist that plays the clip, so equality here is the same elementary stream.
    let by_id: HashMap<(&str, u16), usize> = labels
        .iter()
        .enumerate()
        .filter_map(|(i, l)| l.stream_id.as_ref().map(|id| ((&*id.clip_id, id.pid), i)))
        .fold(HashMap::new(), |mut m, (id, i)| {
            m.entry(id).or_insert(i);
            m
        });

    for (title_idx, title) in titles.iter_mut().enumerate() {
        let mut audio_numbers = playlists.numbers(&title.playlist, CodecKind::Audio);
        let mut subtitle_numbers = playlists.numbers(&title.playlist, CodecKind::Subtitle);
        // The clip that carries each of this title's streams. Unknown, no PID fact applies:
        // the stream falls to the language-checked ordinal.
        let clips = crate::title_clips(title, playlists);

        // Resolve one stream to (label, authoritative). Authoritative means the
        // label is known to belong to THIS stream rather than guessed onto it
        // (tiers 1-3); only tier 4, the bare ordinal, isn't.
        let resolve = |stream_type: StreamLabelType, nth: Option<usize>, pid: u16, lang: &str| {
            let idx = nth.map_or(NO_STN_SLOT, slot_number);
            let clip = clips.as_ref().map(|c| c.clip(pid));
            if tables[stream_type as usize].contains(&title_idx)
                && let Some(l) = vendor.label(stream_type, idx)
            {
                return Some((l, true));
            }
            if let Some(pos) = clip.and_then(|c| pids_by_clip.get(c)?.get(&pid)).copied()
                && labels[pos].stream_type == stream_type
            {
                return Some((&labels[pos], true));
            }
            if let Some(pos) = clip.and_then(|c| by_id.get(&(c, pid))).copied()
                && labels[pos].stream_type == stream_type
            {
                return Some((&labels[pos], true));
            }
            vendor
                .label(stream_type, idx)
                .filter(|l| languages_compatible(&l.language, lang))
                .map(|l| (l, false))
        };

        for stream in title.streams.iter_mut() {
            match stream {
                // A dependent extension track holds no vendor slot and keeps its marker label.
                Stream::Audio(a) if a.is_mp2_extension() => {}
                Stream::Audio(a) => {
                    let nth = audio_numbers.next();
                    if let Some((label, _authoritative)) =
                        resolve(StreamLabelType::Audio, nth, a.pid, &a.language)
                    {
                        // Structured fields — callers translate purpose to UI text.
                        // An audio track has no qualifier: descriptive service is its purpose.
                        a.purpose = if label.purpose == LabelPurpose::Normal
                            && label.qualifier == LabelQualifier::DescriptiveService
                        {
                            LabelPurpose::Descriptive
                        } else {
                            label.purpose
                        };

                        // TrueHD and LPCM channels are corrected later, but only in a label that is
                        // nothing else: beside a variant the layout is left out.
                        let channels = match a.codec {
                            Codec::TrueHd | Codec::Lpcm if !label.variant.is_empty() => {
                                &AudioChannels::Unknown
                            }
                            _ => &a.channels,
                        };

                        // Trust the parser's `codec_hint` ONLY when consistent with the
                        // stream's actual codec (it may be richer, e.g. "Dolby Atmos" on
                        // TrueHD); if it CONTRADICTS, derive from the stream itself.
                        let hint = &label.codec_hint;
                        let codec_desc = if hint.is_empty() && label.variant.is_empty() {
                            // No codec hint — leave for fill_defaults.
                            std::borrow::Cow::Borrowed("")
                        } else if !vocab::object_audio(hint).is_empty()
                            && codec_hint_consistent(hint, &a.codec)
                        {
                            // Consistent AND richer than the spec codec can express
                            // (e.g. "Dolby Atmos", "DTS:X") — keep the parser's hint.
                            std::borrow::Cow::Owned(hint.clone())
                        } else {
                            // Only a variant, a hint that contradicts the stream (mis-bound /
                            // shuffled), or a plain codec/channel restatement: the stream's own
                            // marketing descriptor, so styling is uniform across tracks.
                            generate_audio_label(&a.codec, channels, a.secondary)
                        };

                        // a.label only carries codec/variant info. NEVER any
                        // English purpose text — the CLI handles that via i18n.
                        // A bare codec descriptor stays shared; a variant joins it.
                        if !label.variant.is_empty() {
                            let variant = format!("({})", label.variant);
                            a.label = if codec_desc.is_empty() {
                                variant.into()
                            } else {
                                format!("{variant} {codec_desc}").into()
                            };
                        } else if !codec_desc.is_empty() {
                            a.label = codec_desc;
                        } else if !label.name.is_empty() && a.purpose == LabelPurpose::Normal {
                            // Only fall back to the parser-supplied display
                            // name when there's no purpose to flag — the CLI
                            // handles purpose rendering itself.
                            a.label = label.name.clone().into();
                        }
                    }
                }
                Stream::Subtitle(s) => {
                    let nth = subtitle_numbers.next();
                    if let Some((label, authoritative)) =
                        resolve(StreamLabelType::Subtitle, nth, s.pid, &s.language)
                        // A subtitle label carries nothing but the qualifier, so an
                        // unverifiable one is all risk, no gain: off the authoritative
                        // path, require the label and stream to state the same language.
                        && (authoritative
                            || languages_agree(&label.language, &s.language))
                    {
                        s.qualifier = label.qualifier;
                        if label.qualifier == LabelQualifier::Forced {
                            s.forced = true;
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

// Whether `text` holds `needle`, in any ASCII case.
fn contains_ci(text: &str, needle: &str) -> bool {
    text.as_bytes()
        .windows(needle.len())
        .any(|w| w.eq_ignore_ascii_case(needle.as_bytes()))
}

// Does codec_hint name a codec consistent with the stream's actual codec (matched by family,
// e.g. Atmos on TrueHD)? Rejects shuffled-label mis-binds.
fn codec_hint_consistent(hint: &str, codec: &Codec) -> bool {
    let says = |needle| contains_ci(hint, needle);
    let says_truehd = says("truehd") || says("true hd");
    let says_ddp = says("ac-3+")
        || says("ac3+")
        || says("e-ac-3")
        || says("eac-3")
        || says("eac3")
        || says("digital plus")
        || says("dd+");
    let says_ac3 = !says_ddp && (says("ac-3") || says("ac3") || says("dolby digital"));
    let says_dts_ma = says("master audio") || says("hd ma");
    let says_dts_hr = says("high resolution") || says("hd hr");
    let says_dts = !says_dts_ma && !says_dts_hr && says("dts");
    let says_lpcm = says("pcm");
    let object = vocab::object_audio(hint);
    let says_atmos = object == "Dolby Atmos";
    // DTS:X is an object-audio extension carried on a DTS-HD MA (or HR) core,
    // as Atmos rides TrueHD/DD+. The spec Codec enum has no DtsX variant, so a correctly
    // authored hint must be judged consistent with its carrier, and with no other DTS stream.
    let says_dtsx = object == "DTS:X";

    let names_family =
        says_truehd || says_ddp || says_ac3 || says_dts_ma || says_dts_hr || says_dts || says_lpcm;

    // Pure-editorial hint (no codec family named) isn't asserting a codec, so
    // it's consistent. "Atmos" alone implies a lossless carrier (TrueHD/DD+).
    // ("DTS:X" always matches "dts" above, so it never reaches this branch.)
    if !names_family {
        return if says_atmos {
            matches!(codec, Codec::TrueHd | Codec::Ac3Plus)
        } else {
            true
        };
    }

    match codec {
        // Atmos rides either carrier; it only fits when the hint doesn't name the other one.
        Codec::TrueHd => says_truehd || (says_atmos && !says_ddp && !says_ac3),
        Codec::Ac3Plus => says_ddp || (says_atmos && !says_truehd && !says_ac3),
        Codec::Ac3 => says_ac3,
        Codec::DtsHdMa => says_dts_ma || says_dtsx,
        Codec::DtsHdHr => says_dts_hr || says_dtsx,
        Codec::Dts => says_dts && !says_dtsx,
        Codec::Lpcm => says_lpcm,
        // Unknown / other stream codec — don't second-guess the parser's hint.
        _ => true,
    }
}

// Longest text kept in one label field, in bytes: a real one is a few words.
const MAX_LABEL_TEXT: usize = 256;

fn cut_label(s: &str) -> &str {
    truncate_str(s, MAX_LABEL_TEXT)
}

/// Disc-authored label text, bounded and with control characters escaped: it reaches track
/// names, logs and terminals.
fn label_text(s: &str) -> String {
    let s = cut_label(s);
    if s.chars().any(char::is_control) {
        cut_label(&s.escape_debug().to_string()).to_string()
    } else {
        s.to_string()
    }
}

// Run one registry parser and make its text safe to show, whichever parser it is.
fn run_parser(
    parse: ParseFn,
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    playlists: &Playlists,
) -> Option<ParseResult> {
    let mut result = parse(reader, udf, playlists)?;
    for l in &mut result.labels {
        for s in [
            &mut l.language,
            &mut l.name,
            &mut l.codec_hint,
            &mut l.variant,
        ] {
            if s.len() > MAX_LABEL_TEXT || s.chars().any(char::is_control) {
                *s = label_text(s);
            }
        }
    }
    Some(result)
}

// The labels of the best parser, over the floor, and the feature playlist a parser names.
fn extract(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    playlists: &Playlists,
) -> (Vec<StreamLabel>, Option<FeaturePlaylistHint>) {
    let mut candidates: Vec<(&'static str, ParseResult)> = Vec::new();
    let mut detected: Vec<&'static str> = Vec::new();
    for (name, detect, parse) in PARSERS {
        if !detect(reader, udf) {
            continue;
        }
        tracing::info!(parser = name, "label parser detected");
        detected.push(name);
        candidates.extend(run_parser(*parse, reader, udf, playlists).map(|result| (*name, result)));
    }
    let Some(won) = best_index(&candidates, |r| !r.labels.is_empty()) else {
        if detected.is_empty() {
            tracing::info!("no label parser matched");
        } else {
            tracing::info!(?detected, "label parsers detected but produced no labels");
        }
        return (Vec::new(), best_hint(&candidates));
    };
    let (name, best) = candidates.remove(won);
    let mut labels = best.labels;
    tracing::info!(
        parser = name,
        confidence = ?best.confidence,
        label_count = labels.len(),
        "label parser selected",
    );

    // The MPLS floor: framework parsers under-yield on multi-track discs, only
    // shipping editorial labels for "interesting" streams (Atmos, SDH). MPLS
    // names every stream a playlist references (parsed once, in the loop above).
    if let Some((_, floor)) = candidates
        .iter()
        .find(|(_, r)| r.evidence == EvidenceKind::Structural)
    {
        merge_mpls_floor(&mut labels, &floor.labels);
    }
    // The feature hint is separate evidence: a parser that lost on labels may still name it.
    let hint = best.feature_playlist.filter(|h| !h.is_empty());
    (labels, hint.or_else(|| best_hint(&candidates)))
}

// The most confident result that `counts`. On a tie the first: the array order encodes trust
// (hand-vetted parsers before generic BD-J ones).
fn best_index(
    results: &[(&'static str, ParseResult)],
    counts: impl Fn(&ParseResult) -> bool,
) -> Option<usize> {
    let counted = results.iter().enumerate().filter(|(_, (_, r))| counts(r));
    counted
        .max_by_key(|(i, (_, r))| (r.confidence, std::cmp::Reverse(*i)))
        .map(|(i, _)| i)
}

// The hint of the most confident candidate that has one.
fn best_hint(candidates: &[(&'static str, ParseResult)]) -> Option<FeaturePlaylistHint> {
    let hinted = |r: &ParseResult| r.feature_playlist.as_ref().is_some_and(|h| !h.is_empty());
    let (_, best) = &candidates[best_index(candidates, hinted)?];
    best.feature_playlist.clone()
}

// The labels of a manifest's feature element, with its hint if that playlist is on the disc: one
// that is not would stop the menu walk. `None` with neither.
fn feature_result(udf: &UdfFs, feature: &str, labels: Vec<StreamLabel>) -> Option<ParseResult> {
    let hint = element_hint(feature).filter(|h| {
        let file = h.filename.as_deref().unwrap_or_default();
        dir_files(udf, "/BDMV/PLAYLIST", ".mpls").any(|e| e.name.eq_ignore_ascii_case(file))
    });
    if labels.is_empty() && hint.is_none() {
        return None;
    }
    let mut result = ParseResult::high(labels);
    result.feature_playlist = hint;
    Some(result)
}

// Merge the MPLS-derived floor into a framework list. Nothing is merged BY slot (the lists
// don't share a coordinate system); unnamed MPLS streams are appended by StreamId.
fn merge_mpls_floor(framework: &mut Vec<StreamLabel>, mpls: &[StreamLabel]) {
    let named: HashSet<&StreamId> = framework
        .iter()
        .filter_map(|l| l.stream_id.as_ref())
        .collect();
    let mut added: Vec<StreamLabel> = Vec::new();
    let mut taken: HashSet<&StreamId> = HashSet::new();
    for m in mpls {
        match m.stream_id.as_ref() {
            Some(id) if !named.contains(id) && taken.insert(id) => added.push(m.clone()),
            _ => {}
        }
    }
    if added.is_empty() {
        return;
    }
    tracing::info!(
        gap_fill_added = added.len(),
        "MPLS floor merged: one label per playlist stream"
    );
    framework.extend(added);
    sort_labels(framework);
}

/// Deterministic display order for a merged label list: audios then subtitles; in each, the
/// labels without a stream id in slot order, then those with one by slot, clip and PID.
/// Ordering is presentation only: nothing binds through it.
fn sort_labels(labels: &mut [StreamLabel]) {
    fn key(l: &StreamLabel) -> (usize, bool, u16, Option<(&str, u16)>) {
        let id = l.stream_id.as_ref();
        (
            l.stream_type as usize,
            id.is_some(),
            l.stream_number,
            id.map(|i| (i.clip_id.as_str(), i.pid)),
        )
    }
    labels.sort_by(|a, b| key(a).cmp(&key(b)));
}

// Cap on the bytes one label pass reads of a folder's files: a real disc's playlists, clip
// infos, BD-J objects or title files are a few hundred KB, 64 MiB at the very most.
const MAX_PASS_READ_BYTES: u64 = 512 * 1024 * 1024;

/// What one label pass may still read of a folder's files, `None` once that has run out: the
/// names of a crafted folder can all lead to one large file.
struct ReadBudget(Option<u64>);

impl ReadBudget {
    fn new() -> Self {
        ReadBudget(Some(MAX_PASS_READ_BYTES))
    }

    /// The file of `entry`, read whole. `None`, logged once, when the budget has run out.
    fn read(
        &mut self,
        reader: &mut dyn SectorRead,
        udf: &UdfFs,
        entry: &udf::DirEntry,
    ) -> Option<crate::Result<Vec<u8>>> {
        let left = self.0?;
        // A file over the cap is refused unread: it costs its File Entry only, so a damaged size
        // does not end the pass.
        let whole = entry.size <= udf::image::MAX_FILE_BYTES;
        let size = if whole { entry.size } else { 0 };
        self.0 = left.checked_sub(size + 2048);
        if self.0.is_none() {
            tracing::warn!(
                file = ?entry.name,
                "labels: read budget spent; the remaining files of this folder are not read"
            );
            return None;
        }
        // No more than the stated size is read: that is what was charged.
        let limit = whole.then_some(size as usize);
        Some(
            udf.read_entry_limited(reader, entry, limit)
                .map_err(Into::into),
        )
    }
}

// Whether files of `dir` may be missing from the tree: its own list is cut short, or it is not
// listed and the list of `/BDMV` is.
fn list_cut(udf: &UdfFs, dir: &str) -> bool {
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

// Whether `name` ends with `ext` (lower case), in any case: discs use both. Compared on a
// lowercased copy, never by slicing: UDF names are lossily decoded, so the cut may fall inside
// a multi-byte replacement char.
fn has_extension(name: &str, ext: &str) -> bool {
    name.to_ascii_lowercase().ends_with(ext)
}

fn is_file(e: &udf::DirEntry, ext: &str) -> bool {
    !e.is_dir && has_extension(&e.name, ext)
}

/// The `*<ext>` files directly under `dir`, in directory order; none when there is no such folder.
fn dir_files<'a>(
    udf: &'a UdfFs,
    dir: &str,
    ext: &'a str,
) -> impl Iterator<Item = &'a udf::DirEntry> + use<'a> {
    udf.find_dir(dir)
        .into_iter()
        .flat_map(|d| &d.entries)
        .filter(move |e| is_file(e, ext))
}

/// Check if a file exists in any BDMV/JAR subdirectory.
fn jar_file_exists(udf: &UdfFs, filename: &str) -> bool {
    jar_files(udf, filename).next().is_some()
}

// Every BDMV/JAR subdirectory holding a file `filename`, with that file, in directory order.
fn jar_files<'a>(
    udf: &'a UdfFs,
    filename: &'a str,
) -> impl Iterator<Item = (&'a udf::DirEntry, &'a udf::DirEntry)> {
    udf.find_dir("/BDMV/JAR")
        .into_iter()
        .flat_map(|jar_dir| &jar_dir.entries)
        .filter(|e| e.is_dir)
        .filter_map(move |dir| {
            let named = |c: &&udf::DirEntry| !c.is_dir && c.name.eq_ignore_ascii_case(filename);
            Some((dir, dir.entries.iter().find(named)?))
        })
}

/// The files the labels read from a BDMV/JAR subdirectory: the scan's metadata prefetch loads
/// these and none of its image assets. A name missing here still reads, unprefetched.
#[doc(hidden)]
pub const JAR_DIR_FILES: &[&str] = &[
    // No label reads it; a test of the scan names it.
    "config.xml",
    "playlists.xml",
    "language_streams.txt",
    "menu_base.prop",
    "bluray_project.bin",
    "streamproperties.xml",
    "playbackconfig.xml",
    "dcx.xml",
];

/// Read a file from any BDMV/JAR subdirectory by filename; the first copy
/// that reads successfully and is non-empty wins. The copies share one [`ReadBudget`].
fn read_jar_file(reader: &mut dyn SectorRead, udf: &UdfFs, filename: &str) -> Option<Vec<u8>> {
    debug_assert!(
        JAR_DIR_FILES
            .iter()
            .any(|f| f.eq_ignore_ascii_case(filename)),
        "{filename} is read by a label: list it in JAR_DIR_FILES so the scan prefetches it"
    );
    let mut budget = ReadBudget::new();
    let mut lost = false;
    for (dir, file) in jar_files(udf, filename) {
        // Once the budget has run out (logged there), the remaining copies are not read.
        let Some(read) = budget.read(reader, udf, file) else {
            lost = true;
            break;
        };
        let path = format!("/BDMV/JAR/{}/{}", dir.name, filename);
        match read {
            Ok(data) if !data.is_empty() => return Some(data),
            Ok(_) => tracing::warn!(file = ?path, "label manifest is empty"),
            Err(e) => {
                tracing::warn!(file = ?path, error = %e, "label manifest cannot be read");
                lost = true;
            }
        }
    }
    if lost && matches!(filename, "playlists.xml" | "dcx.xml") {
        jar::note_manifest_lost();
    }
    None
}

/// A manifest's text: UTF-16 with that byte order mark, else UTF-8, else ISO-8859-1, the encoding
/// of Java `.properties` files: every byte is a character, so no key or language code is lost.
fn manifest_text(data: Vec<u8>, file: &str) -> String {
    if matches!(data[..], [0xFF, 0xFE, ..] | [0xFE, 0xFF, ..]) {
        return crate::xml_text(&data).into_owned();
    }
    String::from_utf8(data).unwrap_or_else(|e| {
        tracing::warn!(file, "label manifest is not UTF-8; read as ISO-8859-1");
        e.into_bytes().into_iter().map(char::from).collect()
    })
}

#[cfg(test)]
#[path = "mod_registry_tests.rs"]
mod registry_tests;

#[cfg(test)]
#[path = "mod_gap_fill_tests.rs"]
mod gap_fill_tests;

#[cfg(test)]
#[path = "mod_apply_tests.rs"]
mod apply_tests;

#[cfg(test)]
#[path = "mod_scan_tests.rs"]
mod scan_tests;

#[cfg(test)]
#[path = "mod_feature_hint_pass_tests.rs"]
mod feature_hint_pass_tests;

#[cfg(test)]
#[path = "mod_label_table_tests.rs"]
mod label_table_tests;

#[cfg(test)]
#[path = "mod_read_budget_tests.rs"]
mod read_budget_tests;
