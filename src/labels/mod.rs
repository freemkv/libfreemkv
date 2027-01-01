//! Stream label extraction from BD-J disc files.
//!
//! Each parser module represents one BD-J authoring framework. To add a
//! new format:
//!   1. Create `src/labels/myformat.rs`
//!   2. Implement `pub fn detect(reader: &mut dyn SectorSource, udf: &UdfFs) -> bool`
//!   3. Implement `pub fn parse(reader: &mut dyn SectorSource, udf: &UdfFs) -> Option<ParseResult>`
//!      (set [`ParseResult::confidence`] to drive tie-breaking)
//!   4. Add `mod myformat;` below and one line to `PARSERS` array

mod bdj_feature;
mod bdmt;
pub(crate) mod class_reader;
pub mod clpi_audit;
mod criterion;
mod ctrm;
mod dbp;
pub(crate) mod deluxe;
pub(crate) mod fox;
pub(crate) mod jar;
mod mpls_universal;
pub(crate) use mpls_universal::{stash_playlist, stash_scope, stash_title_clips};
mod paramount;
mod pixelogic;
mod png_filenames;
pub(crate) mod text;
pub mod vocab;
pub(crate) mod xml;

use crate::disc::{AudioChannels, Codec, DiscTitle, Stream};
use crate::sector::SectorSource;
use crate::udf::UdfFs;

// Re-export bdmt's public type so callers can construct/inspect
// disc-level metadata via `labels::DiscMetadata`. The module itself
// stays private — analyze() drives the parse path.
pub use bdmt::DiscMetadata;
pub(crate) use bdmt::{display_text, is_bdmt_filename, title_element};

/// The one elementary stream a label describes, named the way the disc names
/// it: a PID inside a clip. A PID is only unique within one clip — two
/// unrelated `.m2ts` files both open their first audio at 0x1100 — so the clip
/// is part of the identity, not decoration.
///
/// This is the same key `apply_labels` already binds anchor facts through, so
/// a label that carries one needs no ordinal, no sequence and no guess.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StreamId {
    /// Clip filename without extension (e.g. "00294"), matching
    /// [`crate::disc::Clip::clip_id`].
    pub clip_id: String,
    /// MPEG-TS PID of the elementary stream within that clip.
    pub pid: u16,
}

/// A stream label extracted from disc config files.
#[derive(Debug, Clone)]
pub struct StreamLabel {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamLabelType {
    Audio,
    Subtitle,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LabelPurpose {
    Normal,
    Commentary,
    Descriptive,
    Score,
    /// Alternate music track (e.g. an alternate end-credits / closing-
    /// theme music stream), tagged by the `ime` token some BD-J
    /// authoring tools emit on the secondary music audio.
    Ime,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LabelQualifier {
    None,
    Sdh,
    DescriptiveService,
    Forced,
}

// ── Parser registry ── entries: (name, detect_fn, parse_fn); order is
// tiebreak only. `detect` takes the reader so it can inspect jar
// contents (vendor prefix / project file) instead of firing on "any jar".
type DetectFn = fn(&mut dyn SectorSource, &UdfFs) -> bool;
type ParseFn = fn(&mut dyn SectorSource, &UdfFs) -> Option<ParseResult>;

/// Per-parser claim of how reliable its output is. Used by the
/// registry to pick between parsers when more than one matches.
///
/// `High`: full schema extracted, no fallback or guessing. `Medium`: matched but degraded
/// (missing fields, undecoded sub-table). `Low`: the MPLS floor, menu-art language hints,
/// or a Deluxe decode that lost sync. Registry prefers `High > Medium > Low`; ties fall to
/// array order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Confidence {
    Low,
    Medium,
    High,
}

/// The disc's own authoring-designated main-feature playlist, surfaced by a
/// parser that reads the menu/authoring metadata (e.g. Paramount `playlists.xml`
/// carries `<playlist name="Feature" id="00222"/>`). Consumed by title
/// selection (`Disc::main_feature_order`) as a size-independent anti-decoy
/// signal — a playlist obfuscation trick can inflate a streamless decoy past
/// the real feature on size/duration, but it can't forge the authoring id.
/// Best-effort: an unknown field is `None`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FeaturePlaylistHint {
    /// Playlist number (e.g. 222 for `00222.mpls`) when the authoring id parses.
    pub playlist_id: Option<u16>,
    /// Playlist filename (e.g. "00222.mpls") when derivable.
    pub filename: Option<String>,
}

impl FeaturePlaylistHint {
    /// Whether this hint designates the playlist a title carries. Matches on
    /// the numeric id OR the filename (case-insensitive), so a hint that pins
    /// only one still binds.
    pub fn matches(&self, title_playlist_id: u16, title_playlist: &str) -> bool {
        if self.playlist_id == Some(title_playlist_id) {
            return true;
        }
        matches!(&self.filename, Some(f) if f.eq_ignore_ascii_case(title_playlist))
    }

    /// Whether the hint carries no usable identity.
    pub fn is_empty(&self) -> bool {
        self.playlist_id.is_none() && self.filename.is_none()
    }

    /// Hint from an authoring id attribute (digits only). The filename is
    /// formatted from the one parsed u16, so the two fields cannot disagree.
    pub(crate) fn from_authoring_id(id: &str) -> Option<Self> {
        Some(Self::for_playlist(digits(id).parse::<u16>().ok()?))
    }

    /// Hint naming playlist `id` by number and canonical `NNNNN.mpls` filename.
    pub(crate) fn for_playlist(id: u16) -> Self {
        Self {
            playlist_id: Some(id),
            filename: Some(format!("{id:05}.mpls")),
        }
    }
}

// Words of an identifier, in its own case: letter runs, also split at camelCase boundaries
// (`MainFeature_A` → Main, Feature, A).
pub(crate) fn name_words(s: &str) -> impl Iterator<Item = &str> {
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
pub(crate) fn stated_duration_secs(element: &str, keys: &[&str]) -> Option<u64> {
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
#[non_exhaustive]
pub enum EvidenceKind {
    Structural,
    Authored,
}

/// Successful parser result. `None` from `parse()` still means "this
/// isn't my disc" (no labels at all); `Some(ParseResult { labels, .. })`
/// with `labels.is_empty()` is also a "no labels" case but reachable
/// via the analyzer.
#[derive(Debug, Clone)]
pub struct ParseResult {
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
    ("paramount", paramount::detect, paramount::parse),
    ("criterion", criterion::detect, criterion::parse),
    ("pixelogic", pixelogic::detect, pixelogic::parse),
    ("ctrm", ctrm::detect, ctrm::parse),
    // dbp and deluxe detect via the real `com/<vendor>/` central-directory
    // prefix (reader-backed), so they claim only their own discs. dbp goes
    // first on ties: its parse path is cheaper (constant-pool vs. bytecode).
    ("dbp", dbp::detect, dbp::parse),
    ("deluxe", deluxe::detect, deluxe::parse),
    // Fox — older discs ship a loose plain-XML `/BDMV/JAR/<id>/dcx.xml` manifest
    // with per-stream language/purpose/qualifier (High confidence). Newer Fox
    // wraps this in `com/foxbd` bytecode (fox.rs Phase 2); detected, not yet decoded.
    ("fox", fox::detect, fox::parse),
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
    ("png_filenames", png_filenames::detect, png_filenames::parse),
];

/// Search disc for config files, extract labels, apply to streams.
/// This is 100% optional — if anything fails, streams are untouched.
/// Returns the disc's authoring-designated feature playlist when a parser
/// surfaced one (`None` otherwise), so the caller can bias title selection
/// toward it. Label binding onto streams is a side effect on `titles`. A label that names its
/// stream by clip binds to a title on several clips only during a [`Disc`](crate::Disc) scan,
/// which alone knows which clip carries each stream.
pub fn apply(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    titles: &mut [DiscTitle],
) -> Option<FeaturePlaylistHint> {
    // Every detector and parser below shares one read of each jar.
    jar::with_jar_cache(|| apply_with_jar_cache(reader, udf, titles))
}

fn apply_with_jar_cache(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    titles: &mut [DiscTitle],
) -> Option<FeaturePlaylistHint> {
    let (labels, winner_hint) =
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| extract(reader, udf))) {
            Ok(r) => r,
            Err(payload) => {
                tracing::warn!(
                    panic = %panic_message(payload.as_ref()),
                    "label extraction panicked; streams left unlabelled"
                );
                Default::default()
            }
        };
    if !labels.is_empty() {
        apply_labels(&labels, titles);
    }
    // The feature hint rides its own pass, independent of whether any parser
    // produced labels (like bdmt): a jar-only disc still yields a hint. Wrapped
    // separately so a menu-walk fault can't lose an already-extracted hint.
    let hint = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        resolve_feature_hint(reader, udf, winner_hint, titles)
    }))
    .unwrap_or_else(|payload| {
        tracing::warn!(
            panic = %panic_message(payload.as_ref()),
            "feature-hint resolution panicked; no hint"
        );
        None
    });
    hint.filter(|h| !h.is_empty())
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
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    winner_hint: Option<FeaturePlaylistHint>,
    titles: &[DiscTitle],
) -> Option<FeaturePlaylistHint> {
    if let Some(hint) = winner_hint.filter(|h| !h.is_empty()) {
        return Some(hint);
    }
    // Reuse the scan's parsed playlists instead of re-reading them for Tier 2.
    let known: Vec<bdj_feature::PlaylistStat> = titles
        .iter()
        .map(|t| bdj_feature::PlaylistStat {
            id: t.playlist_id,
            secs: t.duration_secs as u64,
            audio: t
                .streams
                .iter()
                .filter(|s| matches!(s, crate::disc::Stream::Audio(a) if !a.secondary))
                .count(),
        })
        .collect();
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
pub(crate) const MIN_FEATURE_SECS: u64 = 60;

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

// Two codes of one language: ISO 639-2/B -> /T for the twenty languages that differ (MPLS keeps
// the raw /B code, vendor labels go through vocab::lang, /T), then withdrawn codes discs carry.
const ISO639_B_TO_T: [(&str, &str); 23] = [
    ("alb", "sqi"),
    ("arm", "hye"),
    ("baq", "eus"),
    ("bur", "mya"),
    ("chi", "zho"),
    ("cze", "ces"),
    ("dut", "nld"),
    ("fre", "fra"),
    ("geo", "kat"),
    ("ger", "deu"),
    ("gre", "ell"),
    ("ice", "isl"),
    ("mac", "mkd"),
    ("mao", "mri"),
    ("may", "msa"),
    ("per", "fas"),
    ("rum", "ron"),
    ("slo", "slk"),
    ("tib", "bod"),
    ("wel", "cym"),
    ("mol", "ron"),
    ("scc", "srp"),
    ("scr", "hrv"),
];

// One language of several that a general code covers, and that code: Mandarin and Cantonese of
// Chinese, Bokmal and Nynorsk of Norwegian. No synonyms: each is a language of its own.
const SPECIFIC_LANGUAGES: [(&str, &str); 4] = [
    ("cmn", "zho"),
    ("yue", "zho"),
    ("nob", "nor"),
    ("nno", "nor"),
];

fn lookup(table: &[(&str, &'static str)], code: &str) -> Option<&'static str> {
    table
        .iter()
        .find(|(from, _)| from.eq_ignore_ascii_case(code))
        .map(|&(_, to)| to)
}

// The /T code for a /B `code` (ASCII-case-insensitive), or `None` when the two agree.
pub(crate) fn iso639_b_to_t(code: &str) -> Option<&'static str> {
    lookup(&ISO639_B_TO_T, code)
}

#[cfg(test)]
fn to_iso639_t(code: &str) -> String {
    iso639_b_to_t(code).map_or_else(|| code.to_ascii_lowercase(), str::to_string)
}

// The general code of a language named by its own specific one (`yue` -> `zho`), else `None`.
fn general_language(code: &str) -> Option<&'static str> {
    lookup(&SPECIFIC_LANGUAGES, code)
}

// Whether `code` names one language of a general code's several, see [`SPECIFIC_LANGUAGES`].
pub(crate) fn is_specific_language(code: &str) -> bool {
    general_language(code).is_some()
}

// The same code, or two spellings of it. Allocation-free, as are the ones below (they run per
// slot per title).
fn same_code(a: &str, b: &str) -> bool {
    let (a, b) = (iso639_b_to_t(a).unwrap_or(a), iso639_b_to_t(b).unwrap_or(b));
    a.eq_ignore_ascii_case(b)
}

// The same code, or a specific language and its general code. Two specific languages of one
// general code never match.
pub(crate) fn same_language(a: &str, b: &str) -> bool {
    same_code(a, b)
        || general_language(a).is_some_and(|general| same_code(general, b))
        || general_language(b).is_some_and(|general| same_code(a, general))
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
    by_slot: std::collections::HashMap<(u8, u16), usize>,
    // Per type, the highest slot named, or 0. A list whose top slot is 9 describes a table
    // with at least nine slots, so a title with six streams cannot be that table.
    extent: [usize; 2],
}

impl<'a> VendorSlots<'a> {
    fn of(labels: &'a [StreamLabel]) -> Self {
        let mut by_slot = std::collections::HashMap::new();
        let mut extent = [0usize; 2];
        for (i, l) in labels.iter().enumerate() {
            if l.stream_id.is_none() {
                let tag = type_tag(l.stream_type);
                by_slot.entry((tag, l.stream_number)).or_insert(i);
                let top = &mut extent[tag as usize];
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
        self.by_slot.get(&(type_tag(stream_type), n)).copied()
    }

    fn label(&self, stream_type: StreamLabelType, n: u16) -> Option<&'a StreamLabel> {
        self.position(stream_type, n).map(|i| &self.labels[i])
    }
}

/// The (PID, language) of each stream of `stream_type` in the title, in
/// STN order — i.e. exactly the sequence `apply_labels` numbers against.
fn slots_of(title: &DiscTitle, stream_type: StreamLabelType) -> impl Iterator<Item = (u16, &str)> {
    title
        .streams
        .iter()
        .filter_map(move |s| match (s, stream_type) {
            (Stream::Audio(a), StreamLabelType::Audio) => Some((a.pid, a.language.as_str())),
            (Stream::Subtitle(s), StreamLabelType::Subtitle) => Some((s.pid, s.language.as_str())),
            _ => None,
        })
}

// Find the title the label list is actually describing, for one stream type: of the titles whose
// per-slot languages contradict the list nowhere, the one that confirms the most slots.
fn find_anchor(
    vendor: &VendorSlots<'_>,
    titles: &[DiscTitle],
    stream_type: StreamLabelType,
) -> Option<usize> {
    if vendor.by_slot.is_empty() {
        return None;
    }
    let extent = vendor.extent[type_tag(stream_type) as usize];
    // (slots confirmed, stream count, title index) — most confirmed wins, then
    // the longest table, then title order (which is duration-descending).
    let mut best: Option<(Confirmed, usize, usize)> = None;
    for (idx, title) in titles.iter().enumerate() {
        let n = slots_of(title, stream_type).count();
        if n < MIN_ANCHOR_STREAMS || n < extent {
            continue;
        }
        // A zero-confirmation title (e.g. all-empty label languages) proves nothing.
        let Some(score) = anchor_score(vendor, title, stream_type).filter(|s| s.any > 0) else {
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
    stream_type: StreamLabelType,
) -> Option<Confirmed> {
    let mut confirmed = Confirmed::default();
    for (i, (_, lang)) in slots_of(title, stream_type).enumerate() {
        let Some(l) = vendor.label(stream_type, slot_number(i + 1)) else {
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
    stream_type: StreamLabelType,
) -> Vec<usize> {
    let mut longest: Option<usize> = None;
    for (i, t) in titles.iter().enumerate() {
        if slots_of(t, stream_type).next().is_some()
            && longest.is_none_or(|l| t.duration_secs > titles[l].duration_secs)
        {
            longest = Some(i);
        }
    }
    let Some(longest) = longest.filter(|_| !vendor.by_slot.is_empty()) else {
        return Vec::new();
    };
    let extent = vendor.extent[type_tag(stream_type) as usize];
    // How many of the title's streams confirm the list; none for a table too short for it.
    let confirms = |i: usize| {
        let t = &titles[i];
        if slots_of(t, stream_type).count() < extent {
            0
        } else {
            anchor_score(vendor, t, stream_type).map_or(0, |s| s.any)
        }
    };
    let fits = confirms(longest);
    // A title this short is an extra, unless it proves more of the list than the longest one
    // (a menu loop can outlast the feature). It says nothing about other titles.
    let base = match find_anchor(vendor, titles, stream_type) {
        Some(a) if titles[a].duration_secs >= titles[longest].duration_secs / 2.0 => a,
        Some(a) if confirms(a) >= MIN_ANCHOR_STREAMS && confirms(a) > fits => return vec![a],
        _ if fits > 0 => longest,
        _ => return Vec::new(),
    };
    let half = titles[base].duration_secs / 2.0;
    let clips: std::collections::HashSet<&str> = titles[base]
        .clips
        .iter()
        .map(|c| c.clip_id.as_str())
        .collect();
    let more = titles.iter().enumerate().filter(|(i, t)| {
        *i != base
            && (t.duration_secs >= half
                || t.clips.iter().any(|c| clips.contains(c.clip_id.as_str())))
            && table(t).eq(table(&titles[base]))
    });
    std::iter::once(base).chain(more.map(|(i, _)| i)).collect()
}

// Apply a pre-extracted set of labels to titles' streams: 4 tiers, most certain first — a title
// the list describes, a PID such a title proved, StreamId, then language-checked ordinal.
pub(crate) fn apply_labels(labels: &[StreamLabel], titles: &mut [DiscTitle]) {
    use std::collections::HashMap;

    let vendor = VendorSlots::of(labels);
    // Clip id -> PID -> index into `labels`, harvested from the titles the list describes.
    // Keyed by the clip that carries the stream because a PID is only unique
    // within one clip: two unrelated .m2ts files both open their audio at 0x1100.
    let mut pids_by_clip: HashMap<String, HashMap<u16, usize>> = HashMap::new();
    let mut tables: [std::collections::HashSet<usize>; 2] = Default::default();
    for stream_type in [StreamLabelType::Audio, StreamLabelType::Subtitle] {
        for idx in tables_of(&vendor, titles, stream_type) {
            tables[type_tag(stream_type) as usize].insert(idx);
            let title = &titles[idx];
            let clips = mpls_universal::title_clips(title);
            for (i, (pid, _)) in slots_of(title, stream_type).enumerate() {
                let Some(pos) = vendor.position(stream_type, slot_number(i + 1)) else {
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
                slots = slots_of(title, stream_type).count(),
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
        let mut audio_idx = 0usize;
        let mut sub_idx = 0usize;
        // The clip that carries each of this title's streams. Unknown, no PID fact applies:
        // the stream falls to the language-checked ordinal.
        let clips = mpls_universal::title_clips(title);

        // Resolve one stream to (label, authoritative). Authoritative means the
        // label is known to belong to THIS stream rather than guessed onto it
        // (tiers 1-3 of the doc comment above); only tier 4, the bare ordinal, isn't.
        let resolve = |stream_type: StreamLabelType, nth: usize, pid: u16, lang: &str| {
            let idx = slot_number(nth);
            let clip = clips.as_ref().map(|c| c.clip(pid));
            if tables[type_tag(stream_type) as usize].contains(&title_idx)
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
                    audio_idx += 1;
                    if let Some((label, _authoritative)) =
                        resolve(StreamLabelType::Audio, audio_idx, a.pid, &a.language)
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
                        let codec_desc = if label.codec_hint.is_empty() && label.variant.is_empty()
                        {
                            // No codec hint — leave for fill_defaults.
                            std::borrow::Cow::Borrowed("")
                        } else if label.codec_hint.is_empty() {
                            // Only a variant.
                            generate_audio_label(&a.codec, channels, a.secondary)
                        } else if !codec_hint_consistent(&label.codec_hint, &a.codec) {
                            // Hint contradicts the stream (mis-bound / shuffled):
                            // derive from the stream itself.
                            generate_audio_label(&a.codec, channels, a.secondary)
                        } else if codec_hint_adds_detail(&label.codec_hint) {
                            // Consistent AND richer than the spec codec can express
                            // (e.g. "Dolby Atmos", "DTS:X") — keep the parser's hint.
                            std::borrow::Cow::Owned(label.codec_hint.clone())
                        } else {
                            // Consistent but a plain codec/channel restatement —
                            // normalize to the stream's own marketing descriptor so
                            // styling is uniform across tracks.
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
                    sub_idx += 1;
                    if let Some((label, authoritative)) =
                        resolve(StreamLabelType::Subtitle, sub_idx, s.pid, &s.language)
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

/// Fill in default labels for any streams that don't have one.
/// Runs after BD-J label extraction — fills gaps with codec + channel descriptions.
/// This is the central place for all fallback label generation.
pub fn fill_defaults(titles: &mut [crate::disc::DiscTitle]) {
    use crate::disc::Stream;

    for title in titles.iter_mut() {
        for stream in &mut title.streams {
            match stream {
                Stream::Audio(a) if a.label.is_empty() => {
                    a.label = generate_audio_label(&a.codec, &a.channels, a.secondary);
                }
                Stream::Video(v) if v.label.is_empty() => {
                    // Unknown resolution: pass (0, 0) so the label omits the
                    // resolution token rather than tagging it a fabricated
                    // 1080p.
                    let px = v.resolution.pixels().unwrap_or((0, 0));
                    v.label = generate_video_label(
                        &v.codec,
                        px,
                        v.resolution.is_interlaced(),
                        &v.hdr,
                        v.secondary,
                    );
                }
                _ => {}
            }
        }
    }
}

// Generated labels come from finite codec × layout × resolution × HDR tables, so each
// distinct text is leaked once into this table and shared by every stream naming it.
fn static_label(text: String) -> std::borrow::Cow<'static, str> {
    use std::collections::HashSet;
    use std::sync::{LazyLock, Mutex};
    static TABLE: LazyLock<Mutex<HashSet<&'static str>>> = LazyLock::new(Default::default);
    if text.is_empty() {
        return std::borrow::Cow::Borrowed("");
    }
    let mut table = TABLE.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(&known) = table.get(text.as_str()) {
        return std::borrow::Cow::Borrowed(known);
    }
    let leaked: &'static str = Box::leak(text.into_boxed_str());
    table.insert(leaked);
    std::borrow::Cow::Borrowed(leaked)
}

fn generate_video_label(
    codec: &crate::disc::Codec,
    pixels: (u32, u32),
    interlaced: bool,
    hdr: &crate::disc::HdrFormat,
    secondary: bool,
) -> std::borrow::Cow<'static, str> {
    static_label(video_label_text(codec, pixels, interlaced, hdr, secondary))
}

fn video_label_text(
    codec: &crate::disc::Codec,
    pixels: (u32, u32),
    interlaced: bool,
    hdr: &crate::disc::HdrFormat,
    secondary: bool,
) -> String {
    use crate::disc::HdrFormat;

    if secondary {
        // "Dolby Vision EL" is a brand identifier, not English prose, so the
        // library may emit it. Other "secondary video" wording is a CLI
        // concern — the library just leaves the label empty.
        return match hdr {
            HdrFormat::DolbyVision => "Dolby Vision EL".to_string(),
            _ => String::new(),
        };
    }

    let mut parts = Vec::new();

    // Codec
    parts.push(codec.name().to_string());

    // Resolution. Scan type (i/p) is honored for heights that can be
    // interlaced on disc (1080 and SD 576/480); 720/4K/8K are always
    // progressive.
    let (w, h) = pixels;
    let res = if w >= 7680 {
        "8K"
    } else if w >= 3840 {
        "4K"
    } else if w >= 1920 {
        if interlaced { "1080i" } else { "1080p" }
    } else if w >= 1280 {
        "720p"
    } else if h >= 576 {
        if interlaced { "576i" } else { "576p" }
    } else if h >= 480 {
        if interlaced { "480i" } else { "480p" }
    } else {
        ""
    };
    if !res.is_empty() {
        parts.push(res.into());
    }

    // HDR
    match hdr {
        HdrFormat::Sdr => {}
        _ => parts.push(hdr.name().to_string()),
    }

    parts.join(" ")
}

// A string searched ASCII-case-insensitively for lowercase needles, without a lowercased copy.
struct AsciiFolded<'a>(&'a str);

impl AsciiFolded<'_> {
    fn contains(&self, needle: &str) -> bool {
        self.0
            .as_bytes()
            .windows(needle.len())
            .any(|w| w.eq_ignore_ascii_case(needle.as_bytes()))
    }
}

// Does codec_hint name a codec consistent with the stream's actual codec (matched by family,
// e.g. Atmos on TrueHD)? Rejects shuffled-label mis-binds.
fn codec_hint_consistent(hint: &str, codec: &crate::disc::Codec) -> bool {
    use crate::disc::Codec;
    let h = AsciiFolded(hint);

    let says_truehd = h.contains("truehd") || h.contains("true hd");
    let says_ddp = h.contains("ac-3+")
        || h.contains("ac3+")
        || h.contains("e-ac-3")
        || h.contains("eac-3")
        || h.contains("eac3")
        || h.contains("digital plus")
        || h.contains("dd+");
    let says_ac3 =
        !says_ddp && (h.contains("ac-3") || h.contains("ac3") || h.contains("dolby digital"));
    let says_dts_ma = h.contains("master audio") || h.contains("hd ma");
    let says_dts_hr = h.contains("high resolution") || h.contains("hd hr");
    let says_dts = !says_dts_ma && !says_dts_hr && h.contains("dts");
    let says_lpcm = h.contains("pcm");
    let says_atmos = h.contains("atmos");
    // DTS:X is an object-audio extension carried on a DTS-HD MA (or HR) core,
    // as Atmos rides TrueHD/DD+. The spec Codec enum has no DtsX variant, so a correctly
    // authored hint must be judged consistent with its carrier, and with no other DTS stream.
    let says_dtsx = h.contains("dts:x") || h.contains("dts-x") || h.contains("dtsx");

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

/// Does the hint carry object-audio detail the spec codec can't express
/// (Atmos / DTS:X)? Such hints are kept verbatim; plain codec/channel hints are
/// normalized to the stream's own descriptor for uniform styling across tracks.
fn codec_hint_adds_detail(hint: &str) -> bool {
    let h = AsciiFolded(hint);
    h.contains("atmos") || h.contains("dts:x") || h.contains("dts-x") || h.contains("dtsx")
}

/// The friendly name of an audio track's codec and channels ("Dolby Digital 5.1", "DTS-HD
/// Master Audio 7.1"), as the library names a primary track whose disc gives no label of its own.
///
/// It is not told whether the track is secondary. A secondary [`Codec::DtsHdHr`] track is DTS
/// Express and is named so in [`AudioStream::label`](crate::disc::AudioStream::label); here it
/// gets the name of DTS-HD High Resolution.
pub fn audio_codec_label(
    codec: &crate::disc::Codec,
    channels: &crate::disc::AudioChannels,
) -> String {
    generate_audio_label(codec, channels, false).into_owned()
}

// The generated label, from the static label table: streams naming the same text share one
// copy. `secondary` only tells DTS Express (coding type 0xA2) from DTS-HD HR, whose codec it
// shares; that a track is secondary callers show from `AudioStream::secondary`.
pub(crate) fn generate_audio_label(
    codec: &crate::disc::Codec,
    channels: &crate::disc::AudioChannels,
    secondary: bool,
) -> std::borrow::Cow<'static, str> {
    static_label(generate_audio_label_inner(
        codec, channels, secondary, false,
    ))
}

// Atmos-aware variant of generate_audio_label: folds the object-audio marker into the codec
// brand (e.g. "Dolby TrueHD Atmos 7.1").
pub(crate) fn generate_audio_label_atmos(
    codec: &crate::disc::Codec,
    channels: &crate::disc::AudioChannels,
    secondary: bool,
) -> std::borrow::Cow<'static, str> {
    static_label(generate_audio_label_inner(codec, channels, secondary, true))
}

fn generate_audio_label_inner(
    codec: &crate::disc::Codec,
    channels: &crate::disc::AudioChannels,
    secondary: bool,
    atmos: bool,
) -> String {
    use crate::disc::{AudioChannels, Codec};

    // Full marketing names for disc audio codecs.
    // These are codec brand identifiers, not user-facing English prose.
    let base_name = match codec {
        Codec::TrueHd => "Dolby TrueHD",
        Codec::Ac3 => "Dolby Digital",
        Codec::Ac3Plus => "Dolby Digital Plus",
        Codec::DtsHdMa => "DTS-HD Master Audio",
        Codec::DtsHdHr if secondary => "DTS Express",
        Codec::DtsHdHr => "DTS-HD High Resolution",
        Codec::Dts => "DTS",
        Codec::Lpcm => "LPCM",
        Codec::Aac => "AAC",
        Codec::Mp2 => "MPEG Audio",
        Codec::Mp3 => "MP3",
        Codec::Flac => "FLAC",
        Codec::Opus => "Opus",
        _ => return String::new(),
    };

    // Atmos is an object-audio extension riding a lossless carrier (TrueHD or
    // DD+). Fold the marker into the brand name; "Atmos" is a label-layer
    // string, never asserted by the core parser.
    let codec_name = if atmos && matches!(codec, Codec::TrueHd | Codec::Ac3Plus) {
        std::borrow::Cow::Owned(format!("{base_name} Atmos"))
    } else {
        std::borrow::Cow::Borrowed(base_name)
    };

    // Channel layout
    let channel_str = match channels {
        AudioChannels::Mono => "1.0",
        AudioChannels::Stereo => "2.0",
        AudioChannels::Stereo21 => "2.1",
        AudioChannels::Surround30 => "3.0",
        AudioChannels::Surround31 => "3.1",
        AudioChannels::Quad => "4.0",
        AudioChannels::Surround41 => "4.1",
        AudioChannels::Surround50 => "5.0",
        AudioChannels::Surround51 => "5.1",
        AudioChannels::Surround60 => "6.0",
        AudioChannels::Surround61 => "6.1",
        AudioChannels::Surround70 => "7.0",
        AudioChannels::Surround71 => "7.1",
        AudioChannels::Unknown => "",
    };

    // The "(Secondary)" suffix is a CLI/UI concern — callers display it from
    // the AudioStream::secondary bool, not the library.
    if channel_str.is_empty() {
        codec_name.to_string()
    } else {
        format!("{} {}", codec_name, channel_str)
    }
}

// Longest text kept in one label field, in bytes: a real one is a few words.
const MAX_LABEL_TEXT: usize = 256;

// `s` cut to at most `max` bytes, between characters.
pub(crate) fn truncate_str(s: &str, max: usize) -> &str {
    let mut end = s.len().min(max);
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn cut_label(s: &str) -> &str {
    truncate_str(s, MAX_LABEL_TEXT)
}

/// Disc-authored label text, bounded and with control characters escaped: it reaches track
/// names, logs and terminals.
pub(crate) fn label_text(s: &str) -> String {
    let s = cut_label(s);
    if s.chars().any(char::is_control) {
        cut_label(&s.escape_debug().to_string()).to_string()
    } else {
        s.to_string()
    }
}

// Run one registry parser and make its text safe to show, whichever parser it is.
fn run_parser(parse: ParseFn, reader: &mut dyn SectorSource, udf: &UdfFs) -> Option<ParseResult> {
    let mut result = parse(reader, udf)?;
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

fn extract(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
) -> (Vec<StreamLabel>, Option<FeaturePlaylistHint>) {
    let mut candidates: Vec<(&'static str, ParseResult)> = Vec::new();
    let mut detected: Vec<&'static str> = Vec::new();
    for (name, detect, parse) in PARSERS {
        if !detect(reader, udf) {
            continue;
        }
        tracing::info!(parser = name, "label parser detected");
        detected.push(name);
        let Some(result) = run_parser(*parse, reader, udf) else {
            continue;
        };
        if result.labels.is_empty()
            && result
                .feature_playlist
                .as_ref()
                .is_none_or(|h| h.is_empty())
        {
            continue;
        }
        candidates.push((name, result));
    }
    // One tie-break rule, one implementation. `select_result` regression-tests a
    // past bug where the LAST equal-confidence parser won instead of the first.
    // Array order encodes trust (hand-vetted parsers before generic BD-J ones).
    let best = select_index(&candidates).map(|i| candidates.remove(i));
    let (_, evidence, mut labels, feature_playlist) = match best {
        Some((n, r)) => {
            tracing::info!(
                parser = n,
                confidence = ?r.confidence,
                label_count = r.labels.len(),
                "label parser selected",
            );
            (n, r.evidence, r.labels, r.feature_playlist)
        }
        None => {
            if detected.is_empty() {
                tracing::info!("no label parser matched");
            } else {
                tracing::info!(?detected, "label parsers detected but produced no labels");
            }
            return (Vec::new(), best_hint(&candidates));
        }
    };

    // The MPLS floor: framework parsers under-yield on multi-track discs, only
    // shipping editorial labels for "interesting" streams (Atmos, SDH). MPLS
    // names every stream a playlist references (parsed once, in the loop above).
    if floors_with_mpls(evidence)
        && let Some(floor) = structural_floor(&candidates)
    {
        merge_mpls_floor(&mut labels, &floor.labels);
    }

    // The feature hint is separate evidence: a parser that lost on labels may still name it.
    let hint = feature_playlist
        .filter(|h| !h.is_empty())
        .or_else(|| best_hint(&candidates));
    (labels, hint)
}

// The hint of the most confident candidate that has one, the first on a tie.
fn best_hint(candidates: &[(&'static str, ParseResult)]) -> Option<FeaturePlaylistHint> {
    candidates
        .iter()
        .enumerate()
        .filter(|(_, (_, r))| r.feature_playlist.as_ref().is_some_and(|h| !h.is_empty()))
        .max_by_key(|(i, (_, r))| (r.confidence, std::cmp::Reverse(*i)))
        .and_then(|(_, (_, r))| r.feature_playlist.clone())
}

// A result that only names the feature. `None` when its playlist is not on the disc: the hint
// would keep the menu walk from finding the right one.
fn hint_alone(udf: &UdfFs, hint: Option<FeaturePlaylistHint>) -> Option<ParseResult> {
    let hint = hint?;
    let file = hint.filename.as_deref()?;
    udf.find_dir("/BDMV/PLAYLIST")?
        .entries
        .iter()
        .find(|e| !e.is_dir && e.name.eq_ignore_ascii_case(file))?;
    let mut result = ParseResult::high(Vec::new());
    result.feature_playlist = Some(hint);
    Some(result)
}

/// Whether a chosen parser's labels get the MPLS floor merged in: every
/// non-structural result (a structural one IS the floor). Shared by `extract()`
/// and `analyze()` so the two merges cannot drift.
fn floors_with_mpls(evidence: EvidenceKind) -> bool {
    evidence != EvidenceKind::Structural
}

// The structural-evidence result among the parsed candidates, if any.
fn structural_floor<'a>(results: &'a [(&'static str, ParseResult)]) -> Option<&'a ParseResult> {
    results
        .iter()
        .map(|(_, r)| r)
        .find(|r| r.evidence == EvidenceKind::Structural)
}

// Merge the MPLS-derived floor into a framework list. Nothing is merged BY slot (the lists
// don't share a coordinate system); unnamed MPLS streams are appended by StreamId.
fn merge_mpls_floor(framework: &mut Vec<StreamLabel>, mpls: &[StreamLabel]) {
    use std::collections::HashSet;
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
    fn key(l: &StreamLabel) -> (u8, bool, u16, Option<(&str, u16)>) {
        let id = l.stream_id.as_ref();
        (
            type_tag(l.stream_type),
            id.is_some(),
            l.stream_number,
            id.map(|i| (i.clip_id.as_str(), i.pid)),
        )
    }
    labels.sort_by(|a, b| key(a).cmp(&key(b)));
}

/// Stable sort key for `StreamLabelType`. Audio < Subtitle so the
/// merged label list groups audios first then subtitles.
fn type_tag(t: StreamLabelType) -> u8 {
    match t {
        StreamLabelType::Audio => 0,
        StreamLabelType::Subtitle => 1,
    }
}

// Pick the winning parser result: highest Confidence among non-empty results, earliest array
// position wins ties (matches extract()'s scan).
fn select_result<'a>(
    results: &'a [(&'static str, ParseResult)],
) -> Option<&'a (&'static str, ParseResult)> {
    select_index(results).map(|i| &results[i])
}

// The index `select_result` picks, so `extract` can take the winner out instead of cloning it.
fn select_index(results: &[(&'static str, ParseResult)]) -> Option<usize> {
    results
        .iter()
        .enumerate()
        .filter(|(_, (_, r))| !r.labels.is_empty())
        .max_by_key(|(idx, (_, r))| (r.confidence, std::cmp::Reverse(*idx)))
        .map(|(idx, _)| idx)
}

/// Diagnostic introspection — returns the parser that matched, the
/// labels it emitted, and the inventory of files under `/BDMV/JAR/*/`
/// that the discriminators looked at. Intended for `freemkv-tools
/// labels-analyze` and corpus regression tooling, not production code
/// paths. The matching/parsing logic is identical to [`extract`]; only
/// the return shape is richer (includes confidence, all detected
/// parsers, and any parsers that produced empty results).
#[doc(hidden)]
pub fn analyze(reader: &mut dyn SectorSource, udf: &UdfFs) -> LabelAnalysis {
    jar::with_jar_cache(|| analyze_cached(reader, udf))
}

fn analyze_cached(reader: &mut dyn SectorSource, udf: &UdfFs) -> LabelAnalysis {
    let inventory = jar_inventory(udf);
    let mut parsers_detected: Vec<&'static str> = Vec::new();
    let mut all_results: Vec<(&'static str, ParseResult)> = Vec::new();

    for (name, detect, parse) in PARSERS {
        if !detect(reader, udf) {
            continue;
        }
        tracing::info!(parser = name, "label parser detected");
        parsers_detected.push(name);
        if let Some(r) = run_parser(*parse, reader, udf) {
            all_results.push((name, r));
        }
    }

    // Selection logic mirrors `extract`: highest confidence + non-empty,
    // with first-in-array-order winning on a confidence tie.
    let chosen = select_result(&all_results);

    let (parser, confidence, chosen_evidence, mut labels) = match chosen {
        Some((name, r)) => (
            Some(*name),
            Some(r.confidence),
            Some(r.evidence),
            r.labels.clone(),
        ),
        None => (None, None, None, Vec::new()),
    };

    // The MPLS floor: same merge as `extract()`. Skipped when MPLS was itself
    // the chosen parser (its labels ARE the labels).
    let gap_fill_added = if chosen_evidence.is_some_and(floors_with_mpls) {
        let before = labels.len();
        // The registry loop above already parsed MPLS; reuse that result.
        if let Some(floor) = structural_floor(&all_results) {
            merge_mpls_floor(&mut labels, &floor.labels);
        }
        labels.len().saturating_sub(before)
    } else {
        0
    };

    if parsers_detected.is_empty() {
        tracing::info!("no label parser matched");
    } else if parser.is_none() {
        tracing::info!(
            detected = ?parsers_detected,
            "label parsers detected but produced no labels"
        );
    }

    // bdmt runs independently of the parser registry: it's disc-level metadata
    // (localized titles, box-set position), not per-stream labels, so "highest
    // confidence wins" doesn't apply. Always run if detected, as a separate field.
    let disc_metadata = if bdmt::detect(udf) {
        bdmt::parse(reader, udf)
    } else {
        None
    };

    let chapter_summary = collect_chapter_summary(reader, udf);

    LabelAnalysis {
        parser,
        parsers_detected,
        confidence,
        jar_inventory: inventory,
        labels,
        disc_metadata,
        gap_fill_added,
        chapter_summary,
    }
}

// Scan /BDMV/PLAYLIST/*.mpls for a chapter-count + duration row per playlist, sorted by
// filename. Unparseable/markless entries silently dropped.
fn collect_chapter_summary(reader: &mut dyn SectorSource, udf: &UdfFs) -> Vec<ChapterSummary> {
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
        let duration_secs = playlist.duration_ticks() as f64 / crate::disc::MPLS_TICKS_PER_SEC;
        out.push(ChapterSummary {
            playlist: entry.name.clone(),
            chapter_count,
            duration_secs,
        });
    }
    out
}

/// Result of [`analyze`].
#[doc(hidden)]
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
    /// Disc-level metadata from `/BDMV/META/DL/bdmt_*.xml` if present.
    /// Localized title names, descriptions, box-set position. Orthogonal
    /// to per-stream labels; populated independently from the parser
    /// registry.
    pub disc_metadata: Option<bdmt::DiscMetadata>,
    /// Number of MPLS-derived floor labels merged on top of the framework parser's output: one
    /// per `(clip, PID)` a playlist lists and no framework label names by its `stream_id`. A
    /// label that names only an STN slot names no stream, so its stream is counted too. 0 when
    /// MPLS itself was the chosen parser or gave nothing. Diagnostic for the labels-analyze tool.
    pub gap_fill_added: usize,
    /// Per-playlist chapter summary rows ([`ChapterSummary`]): playlist filename,
    /// chapter count, duration in seconds.
    /// Sourced from MPLS PlaylistMark entries with `mark_type == 1`
    /// (chapter entries). Ordered by playlist filename. Empty if no
    /// MPLS files have parseable marks, or the disc isn't Blu-ray.
    pub chapter_summary: Vec<ChapterSummary>,
}

/// One row of the per-playlist chapter summary in `LabelAnalysis`.
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct ChapterSummary {
    pub playlist: String,
    pub chapter_count: usize,
    pub duration_secs: f64,
}

// List filenames under any /BDMV/JAR/<x>/ subdirectory, deduped and sorted (empty if none).
// pub(crate) so filename parsers can scan menu-asset names without a reader.
pub(crate) fn jar_inventory(udf: &UdfFs) -> Vec<String> {
    let Some(jar_dir) = udf.find_dir("/BDMV/JAR") else {
        return Vec::new();
    };
    jar_inventory_from(&jar_dir.entries)
}

// Body of jar_inventory, unit-testable without a UdfFs. Uses a BTreeSet (not Vec::contains)
// since entry names are attacker-controlled disc data.
fn jar_inventory_from(entries: &[crate::udf::DirEntry]) -> Vec<String> {
    let mut out: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
    for entry in entries {
        if entry.is_dir {
            for child in &entry.entries {
                if !child.is_dir {
                    out.insert(child.name.as_str());
                }
            }
        }
    }
    out.into_iter().map(str::to_string).collect()
}

// ── Shared helpers ─────────────────────────────────────────────────────────

// Cap on the bytes one label pass reads of a folder's files: a real disc's playlists, clip
// infos, BD-J objects or title files are a few hundred KB, 64 MiB at the very most.
const MAX_PASS_READ_BYTES: u64 = 512 * 1024 * 1024;

/// What one label pass may still read of a folder's files, `None` once that has run out: the
/// names of a crafted folder can all lead to one large file.
pub(crate) struct ReadBudget(Option<u64>);

impl ReadBudget {
    pub(crate) fn new() -> Self {
        ReadBudget(Some(MAX_PASS_READ_BYTES))
    }

    /// The file of `entry`, read whole. `None`, logged once, when the budget has run out.
    pub(crate) fn read(
        &mut self,
        reader: &mut dyn SectorSource,
        udf: &UdfFs,
        entry: &crate::udf::DirEntry,
    ) -> Option<crate::error::Result<Vec<u8>>> {
        let left = self.0?;
        // A file over the cap is refused unread: it costs its File Entry only, so a damaged size
        // does not end the pass.
        let whole = entry.size <= crate::udf::MAX_FILE_BYTES;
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
        Some(udf.read_entry_limited(reader, entry, limit))
    }
}

// Whether `name` ends with `ext` (lower case), in any case: discs use both. Compared on a
// lowercased copy, never by slicing: UDF names are lossily decoded, so the cut may fall inside
// a multi-byte replacement char.
fn has_extension(name: &str, ext: &str) -> bool {
    name.to_ascii_lowercase().ends_with(ext)
}

fn is_file(e: &crate::udf::DirEntry, ext: &str) -> bool {
    !e.is_dir && has_extension(&e.name, ext)
}

/// The `*<ext>` files directly under `dir`, in directory order; none when there is no such folder.
pub(crate) fn dir_files<'a>(
    udf: &'a UdfFs,
    dir: &str,
    ext: &'a str,
) -> impl Iterator<Item = &'a crate::udf::DirEntry> + use<'a> {
    udf.find_dir(dir)
        .into_iter()
        .flat_map(|d| &d.entries)
        .filter(move |e| is_file(e, ext))
}

/// Check if a file exists in any BDMV/JAR subdirectory.
pub(crate) fn jar_file_exists(udf: &UdfFs, filename: &str) -> bool {
    jar_files(udf, filename).next().is_some()
}

// Every BDMV/JAR subdirectory holding a file `filename`, with that file, in directory order.
fn jar_files<'a>(
    udf: &'a UdfFs,
    filename: &'a str,
) -> impl Iterator<Item = (&'a crate::udf::DirEntry, &'a crate::udf::DirEntry)> {
    udf.find_dir("/BDMV/JAR")
        .into_iter()
        .flat_map(|jar_dir| &jar_dir.entries)
        .filter(|e| e.is_dir)
        .filter_map(move |dir| {
            let named =
                |c: &&crate::udf::DirEntry| !c.is_dir && c.name.eq_ignore_ascii_case(filename);
            Some((dir, dir.entries.iter().find(named)?))
        })
}

/// The files the labels read from a BDMV/JAR subdirectory (`read_jar_file`, Deluxe's
/// `config.xml`): the scan's metadata prefetch loads these and none of the subdirectory's
/// image assets. A name missing here still reads, unprefetched.
pub(crate) const JAR_DIR_FILES: &[&str] = &[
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
pub(crate) fn read_jar_file(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    filename: &str,
) -> Option<Vec<u8>> {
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
                tracing::warn!(file = ?path, error_code = e.code(), "label manifest cannot be read");
                lost = true;
            }
        }
    }
    if lost && matches!(filename, "playlists.xml" | "dcx.xml") {
        jar::note_manifest_lost();
    }
    None
}

/// A manifest's text. One that is not UTF-8 is read as ISO-8859-1, the encoding of Java
/// `.properties` files: every byte is a character, so no key or language code is lost.
pub(crate) fn manifest_text(data: Vec<u8>, file: &str) -> String {
    String::from_utf8(data).unwrap_or_else(|e| {
        tracing::warn!(file, "label manifest is not UTF-8; read as ISO-8859-1");
        e.into_bytes().into_iter().map(char::from).collect()
    })
}

// ── Registry-level tests ────────────────────────────────────────────────────

#[cfg(test)]
#[path = "mod_registry_tests.rs"]
mod registry_tests;

// ── MPLS floor merge tests ─────────────────────────────────────────────────

#[cfg(test)]
#[path = "mod_gap_fill_tests.rs"]
mod gap_fill_tests;

// ── apply() integration tests ──────────────────────────────────────────────
// End-to-end coverage for apply_labels + fill_defaults without needing a
// SectorSource / UdfFs. Synthetic DiscTitle + StreamLabel inputs.

#[cfg(test)]
#[path = "mod_apply_tests.rs"]
mod apply_tests;

// ── merge_mpls_floor and label sorting ────────────────────────────────────

#[cfg(test)]
#[path = "mod_fill_gaps_sort_tests.rs"]
mod fill_gaps_sort_tests;

// ── CLPI and MPLS fixtures (shared with the audit, label and disc tests) ────

#[cfg(test)]
#[path = "mod_clpi_orphan_tests.rs"]
pub(crate) mod clpi_orphan_tests;

// ── apply(): independent feature-hint pass (issue #45 menu-walk) ─────────────

#[cfg(test)]
#[path = "mod_feature_hint_pass_tests.rs"]
mod feature_hint_pass_tests;

// ── Label text tables, ordering, and extraction ───────────────────────────

#[cfg(test)]
#[path = "mod_label_table_tests.rs"]
mod label_table_tests;

// ── Read budgets of the label passes ──────────────────────────────────────

#[cfg(test)]
#[path = "mod_read_budget_tests.rs"]
mod read_budget_tests;
