//! Deluxe BD-J framework — `com/bydeluxe/bluray/` package signature.
//!
//! Detected on discs whose `/BDMV/JAR/<x>.jar` contains a
//! `com/bydeluxe/` directory entry.
//!
//! Stream labels are ordinal references into enum classes obfuscated per-disc, so parsing
//! matches each enum's `<clinit>` shape rather than class names.
//!
//! The binding class builds one wrapper per playlist: its first int is the playlist number,
//! and each stream's first int is its STN slot there. Labels bind to that playlist's streams.

use super::class_reader::{
    AASTORE, ACONST_NULL, ALOAD, ALOAD_3, ANEWARRAY, ARRAYLENGTH, ASTORE, ASTORE_3, ATHROW, BIPUSH,
    CHECKCAST, ClassFile, CodeAttribute, ConstantPool, CpInfo, D2L, DALOAD, DCMPG, DCONST_0,
    DCONST_1, DLOAD, DLOAD_0, DLOAD_3, DNEG, DREM, DUP, DUP_X1, DUP_X2, DUP2, DUP2_X1, DUP2_X2,
    F2D, F2L, FCONST_0, FCONST_2, FLOAD, GETFIELD, GETSTATIC, GOTO, GOTO_W, I2D, I2L, I2S, IADD,
    IALOAD, IASTORE, ICONST_0, ICONST_1, ICONST_2, ICONST_3, ICONST_4, ICONST_5, ICONST_M1,
    IF_ACMPNE, IF_ICMPEQ, IFEQ, IFLE, IFNONNULL, IFNULL, IINC, ILOAD, INEG, INSTANCEOF,
    INVOKEINTERFACE, INVOKESPECIAL, INVOKESTATIC, INVOKEVIRTUAL, IRETURN, ISHL, ISTORE,
    Instruction, L2D, LALOAD, LCMP, LCONST_0, LCONST_1, LDC, LDC_W, LDC2_W, LLOAD, LLOAD_0,
    LLOAD_3, LOOKUPSWITCH, LXOR, MONITORENTER, MONITOREXIT, MULTIANEWARRAY, NEW, NEWARRAY, NOP,
    POP, POP2, PUTFIELD, PUTSTATIC, RETURN, SALOAD, SASTORE, SIPUSH, SWAP, TABLESWITCH, WIDE,
};
use super::{LabelPurpose, ParseResult, StreamLabel, StreamLabelType, jar, vocab};
use crate::sector::SectorSource;
use crate::udf::UdfFs;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::rc::Rc;

pub fn detect(reader: &mut dyn SectorSource, udf: &UdfFs) -> bool {
    // Real signal is `com/bydeluxe/` in a jar's central directory: a cheap
    // scan, no bytecode walk, so this parser claims only Deluxe discs.
    // `parse()` repeats the check.
    jar::any_jar_has_prefix(reader, udf, jar::DELUXE_PREFIX)
}

pub fn parse(reader: &mut dyn SectorSource, udf: &UdfFs) -> Option<ParseResult> {
    // One inflate budget for every sweep over every jar this parse opens.
    parse_with_budget(reader, udf, jar::PARSE_INFLATE_BUDGET)
}

fn parse_with_budget(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    mut budget: u64,
) -> Option<ParseResult> {
    // Per-studio dispatch signal: Deluxe authored the framework for several
    // studios, each shipping `/BDMV/JAR/<n>/config.xml` naming the studio.
    // Matching below is studio-agnostic, so this is informational only (logged).
    let studio = detect_studio(reader, udf);

    // A jar that decodes may still give no usable label: the walk then goes on with the next one.
    let mut tried: HashSet<String> = HashSet::new();
    // A jar, or a class in one, could not be read: it may have held the list the labels should
    // come from.
    let mut unread = super::clpi_audit::list_cut(udf, "/BDMV/JAR");
    let mut reads = super::ReadBudget::new();
    for round in 0..MAX_RATED_JARS {
        let done = tried.clone();
        let skip = |name: &str| done.contains(name);
        let found = jar::for_each_jar_with(
            reader,
            udf,
            jar::DELUXE_PREFIX,
            &skip,
            |entry_name, archive| {
                tried.insert(entry_name.to_string());
                let Some(archive) = archive else {
                    unread = true;
                    return None;
                };
                if !jar::has_path_prefix(archive, jar::DELUXE_PREFIX) {
                    return None;
                }

                // Phase A — master enums (Language / Purpose / VideoFormat / Region / Studio).
                // Its sweep is kept: Phases C and D reuse the classes, never re-inflating.
                let mut kept = None;
                let enums = identify_master_enums_in(
                    &mut Classes::Keep(&mut *archive, &mut kept),
                    &mut budget,
                );
                let sweep = kept?;
                // Also when this jar is rejected below: such a class may have held its list.
                unread |= sweep.unusable() > 0;
                let mut classes = Classes::Kept(&sweep);
                if enums.is_empty() {
                    tracing::info!(
                        jar = ?entry_name,
                        "deluxe: com/bydeluxe/ present but no master enum fingerprint matched"
                    );
                    return None;
                }
                for (label, m) in &enums {
                    tracing::info!(
                        jar = ?entry_name,
                        enum = %label,
                        class = ?m.class_name,
                        count = m.values.len(),
                        "deluxe master enum identified",
                    );
                }

                // Build a fast-lookup table for Phase D's bytecode decoder.
                let master_table = MasterEnumTable::from(&enums);

                // Phase C — find ALL binding-class candidates (audio + subtitle often
                // split across two classes on Deluxe). Each gets its own `<clinit>`
                // walk; constructions union into a single stream list.
                let binding_classes = find_binding_classes_in(
                    &mut classes,
                    &master_table.class_name_set(),
                    master_table.language_class(),
                    &mut budget,
                );
                if binding_classes.is_empty() {
                    tracing::info!(
                        jar = ?entry_name,
                        "deluxe: no binding class found (no class has enough getstatic refs to master enums)"
                    );
                    return None;
                }
                for (name, count) in &binding_classes {
                    tracing::info!(
                        jar = ?entry_name,
                        binding_class = ?name,
                        getstatic_count = count,
                        "deluxe binding class candidate",
                    );
                }

                // Phase D — decode each binding class's <clinit>.
                let mut streams: Vec<Construction> = Vec::new();
                let mut arrays: Vec<Vec<usize>> = Vec::new();
                let mut titles: Vec<TitleTables> = Vec::new();
                let mut drift = 0usize;
                let mut cut = false;
                for (name, _) in &binding_classes {
                    // Cross-class union is bounded by the same cap as each walk.
                    let room = MAX_CONSTRUCTIONS.saturating_sub(streams.len());
                    if room == 0 {
                        cut = true;
                        break;
                    }
                    let mut decoded =
                        decode_binding_in(&mut classes, name, &master_table, &mut budget);
                    drift = drift.saturating_add(decoded.drift);
                    cut |= decoded.cut || decoded.constructions.len() > room;
                    // Each walk numbers its own constructions and arrays: move both past the union.
                    let (built, made) = (streams.len(), arrays.len());
                    arrays.extend(decoded.arrays.into_iter().map(|a| {
                        a.into_iter()
                            .map(|i| i.saturating_add(built))
                            .collect::<Vec<_>>()
                    }));
                    for mut title in decoded.titles {
                        if titles.len() >= MAX_TITLES {
                            cut = true;
                            break;
                        }
                        for id in &mut title.arrays {
                            *id += made;
                        }
                        titles.push(title);
                    }
                    decoded.constructions.truncate(room);
                    streams.extend(decoded.constructions);
                }
                if streams.is_empty() {
                    tracing::info!(
                        jar = ?entry_name,
                        "deluxe: binding classes found but produced 0 decoded streams"
                    );
                    return None;
                }

                let running = interpret(&streams, &slot_kinds(&streams), &master_table);
                if running.labels.is_empty() {
                    tracing::warn!(
                        jar = ?entry_name,
                        streams = streams.len(),
                        drift,
                        "deluxe: no binding resolved a language; no labels from this jar"
                    );
                    return None;
                }
                Some(Found {
                    jar: entry_name.to_string(),
                    streams,
                    arrays,
                    titles,
                    master: master_table,
                    running,
                    drift,
                    lost: sweep.unusable(),
                    cut,
                })
            },
        )?;
        let jar = found.jar.clone();
        let Some(mut result) = rate(reader, udf, &mut reads, found, studio.as_deref(), budget)
        else {
            continue;
        };
        // A rejected jar showed that the disc has several stream lists: of a later jar only the
        // labels bound to a playlist of this disc count, for a bare slot may be another title's.
        if round > 0 {
            let all = result.labels.len();
            result.labels.retain(|l| l.stream_id.is_some());
            let dropped = all - result.labels.len();
            if dropped > 0 {
                tracing::warn!(
                    jar = ?jar,
                    dropped,
                    kept = result.labels.len(),
                    "deluxe: labels of a later jar that name no playlist of this disc are not used"
                );
            }
        }
        if !result.labels.is_empty() {
            if unread && result.confidence > super::Confidence::Medium {
                tracing::warn!(
                    "deluxe: a jar or a class in one could not be read; labels may be incomplete"
                );
                result.confidence = super::Confidence::Medium;
            }
            return Some(result);
        }
    }
    None
}

// What one jar's walk found, before the disc's playlists are read.
struct Found {
    jar: String,
    streams: Vec<Construction>,
    arrays: Vec<Vec<usize>>,
    titles: Vec<TitleTables>,
    master: MasterEnumTable,
    /// The union of `streams` read as one list.
    running: Interpreted,
    drift: usize,
    lost: usize,
    /// Whether a cap dropped some of the list.
    cut: bool,
}

// Binds the title lists to their playlists and rates the result.
fn rate(
    reader: &mut dyn SectorSource,
    udf: &UdfFs,
    reads: &mut super::ReadBudget,
    found: Found,
    studio: Option<&str>,
    budget: u64,
) -> Option<ParseResult> {
    let (mut labels, exact, covered) = title_labels(
        &found.streams,
        &found.arrays,
        &found.titles,
        &found.master,
        |id| super::mpls_universal::playlist_slots(reader, udf, reads, id),
    );
    // A type no title lists keeps the list the whole walk gives.
    labels.extend(running_labels(found.running, covered));
    if labels.is_empty() {
        tracing::warn!(
            jar = ?found.jar,
            streams = found.streams.len(),
            drift = found.drift,
            "deluxe: no label could be tied to a stream list"
        );
        return None;
    }
    tracing::info!(
        jar = ?found.jar,
        studio = ?studio,
        audio = labels.iter().filter(|l| l.stream_type == StreamLabelType::Audio).count(),
        subtitle = labels.iter().filter(|l| l.stream_type == StreamLabelType::Subtitle).count(),
        "deluxe emitted labels",
    );
    // High only when the symbolic walk stayed in sync and no sweep was cut
    // short: drift can bind a label to the wrong STN slot.
    if found.drift > 0 || budget == 0 {
        tracing::warn!(
            jar = ?found.jar,
            drift = found.drift,
            budget_spent = budget == 0,
            "deluxe: bytecode decode was not exact, labels downgraded to low confidence"
        );
        return Some(ParseResult::low(labels));
    }
    if found.lost > 0 || found.cut {
        tracing::warn!(
            jar = ?found.jar,
            lost = found.lost,
            cut = found.cut,
            "deluxe: unreadable classes or more bindings than are kept; labels may be incomplete"
        );
        return Some(ParseResult::medium(labels));
    }
    // With no Purpose enum, a stream's constant from some other enum may well have stated one.
    let unread_purpose = !found.master.by_kind.contains_key("Purpose")
        && found.streams.iter().any(|c| {
            let language = |a| {
                matches!(
                    a,
                    &StackVal::EnumRef {
                        kind: "Language",
                        ..
                    }
                )
            };
            c.args.iter().any(language) && c.args.iter().any(|a| matches!(a, StackVal::Unknown))
        });
    if unread_purpose {
        tracing::warn!(
            jar = ?found.jar,
            "deluxe: no purpose enum found; commentary and descriptive tracks are not marked"
        );
    }
    if !exact || unread_purpose {
        return Some(ParseResult::medium(labels));
    }
    Some(ParseResult::high(labels))
}

// Bounds on the config.xml files read for the studio, which is only logged: a real one is
// small.
const MAX_STUDIO_CONFIGS: usize = 64;
const MAX_STUDIO_CONFIG_BYTES: u64 = 256 * 1024;

// Reads the studio id from a Deluxe disc's config.xml (`<TitleConfig
// studio="uni"...>`), scanning numbered /BDMV/JAR/ subdirs. Returns the
// lowercased studio token, or None if no config.xml names one.
fn detect_studio(reader: &mut dyn SectorSource, udf: &UdfFs) -> Option<String> {
    let dir = udf.find_dir("/BDMV/JAR")?;
    dir.entries
        .iter()
        .filter(|e| e.is_dir)
        .filter_map(|e| {
            let config = e
                .entries
                .iter()
                .find(|c| !c.is_dir && c.name.eq_ignore_ascii_case("config.xml"))?;
            (config.size <= MAX_STUDIO_CONFIG_BYTES).then_some((&e.name, config.size as usize))
        })
        .take(MAX_STUDIO_CONFIGS)
        .find_map(|(name, size)| {
            let path = format!("/BDMV/JAR/{name}/config.xml");
            // No more than the stated size is read, whatever its extents cover.
            let bytes = udf.read_file_prefix(reader, &path, size).ok()?;
            parse_studio_attr(&bytes)
        })
}

// studio="..." from config.xml via a tolerant tag scan: a WHOLE attribute name in a
// tag, outside any closed quoted value. A bad candidate (unterminated, empty, too
// long) is skipped so a later well-formed `studio="..."` is still found.
fn parse_studio_attr(xml: &[u8]) -> Option<String> {
    let text = std::str::from_utf8(xml).ok()?;
    let bytes = text.as_bytes();
    let mut in_tag = false;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'<' => in_tag = true,
            b'>' => in_tag = false,
            // A closed quoted value is opaque; an unterminated quote is ignored.
            q @ (b'"' | b'\'') if in_tag => {
                if let Some(close) = bytes[i + 1..].iter().position(|&b| b == q) {
                    i += close + 2;
                    continue;
                }
            }
            b's' if in_tag && bytes[i..].starts_with(b"studio") => {
                let boundary =
                    i == 0 || matches!(bytes[i - 1], b' ' | b'\t' | b'\r' | b'\n' | b'/');
                if boundary && let Some(val) = studio_value(&text[i + "studio".len()..]) {
                    return Some(val);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

// The value of a `studio` attribute given the text after its name: `= "value"`
// (either quote), trimmed, 1..=32 bytes, lower-cased. None when malformed.
fn studio_value(after_name: &str) -> Option<String> {
    const MAX_STUDIO_LEN: usize = 32;
    let rest = after_name.trim_start().strip_prefix('=')?.trim_start();
    let quote = *rest.as_bytes().first()?;
    if quote != b'"' && quote != b'\'' {
        return None;
    }
    let rest = &rest[1..];
    let val = rest[..rest.find(quote as char)?].trim();
    (!val.is_empty() && val.len() <= MAX_STUDIO_LEN).then(|| val.to_ascii_lowercase())
}

/// One identified master enum class.
#[derive(Debug)]
pub(crate) struct MasterEnum {
    /// JVM internal name (`be`, `com/x/Lang`); the jar entry name only for a class without one.
    pub class_name: String,
    /// Ordinal → string-value mapping, in declaration order (the `ldc`
    /// operands of each enum constant's construction).
    pub values: Vec<String>,
    /// Ordinal → static-field name, in declaration order (the `putstatic`
    /// target that stores each enum constant). These are the obfuscated
    /// names (`a`, `b`, `c`, …) that the binding class references via
    /// `getstatic`, so Phase D resolves a `getstatic <enum>.<field>` by
    /// looking the field name up here. Empty when the class stores no constant
    /// in a field of its own type, or when the pool cap dropped the names. The
    /// resolver then keys on `values`, and a reference that misses counts as drift.
    pub fields: Vec<String>,
    /// Other fields of the enum's type that copy a constant (`DEFAULT = ENGLISH`): name, ordinal.
    pub aliases: Vec<(String, u16)>,
}

// Fingerprint to identify a master enum class: matches if its first N ldcs
// equal `prefix` and total ldc count is near `expected_count` (see
// LDC_COUNT_TOLERANCE). Class names are obfuscated per disc; shape is stable.
struct Fingerprint {
    label: &'static str,
    prefix: &'static [&'static str],
    expected_count: usize,
    /// Half-width of the accepted count window around `expected_count`.
    /// The ordered `prefix` is the real discriminator (three or four exact
    /// display strings in declaration order is not something a non-enum
    /// class reproduces), so the count check only guards against a wildly
    /// different class; the window is per-fingerprint because studios ship
    /// different-sized enums (Universal's Language enum has 65 values,
    /// Disney/Warner's has 70).
    count_tolerance: usize,
}

const FINGERPRINTS: &[Fingerprint] = &[
    Fingerprint {
        label: "Language",
        prefix: &["English", "French", "Spanish", "Dutch"],
        expected_count: 70,
        // Universal = 65, Disney/Warner = 70; widen to span both plus drift.
        count_tolerance: 8,
    },
    Fingerprint {
        label: "Purpose",
        prefix: &["Normal", "Commentary", "PiP", "Trivia"],
        expected_count: 8,
        count_tolerance: LDC_COUNT_TOLERANCE,
    },
    Fingerprint {
        label: "VideoFormat",
        prefix: &["HD", "HDR10 Plus", "HD Dolby"],
        expected_count: 7,
        count_tolerance: LDC_COUNT_TOLERANCE,
    },
    Fingerprint {
        label: "Region",
        prefix: &["USA_D1", "LIC1", "LIC2", "LIC3"],
        expected_count: 22,
        count_tolerance: LDC_COUNT_TOLERANCE,
    },
    Fingerprint {
        label: "Studio",
        prefix: &["Disney", "Marvel", "Pixar"],
        expected_count: 6,
        count_tolerance: LDC_COUNT_TOLERANCE,
    },
];

/// Allow per-version drift in enum size (e.g. one disc had 22 regions,
/// a future build might add one). Matching is still anchored on the
/// prefix, so a count mismatch within tolerance is informative-but-OK.
const LDC_COUNT_TOLERANCE: usize = 4;

// Cap on `ldc` operands retained per class by clinit_ldc_strings. The bound must be on
// decompressed work, not disc-file size (deflate can inflate a small crafted class).
const MAX_CLINIT_LDC_STRINGS: usize = 4096;

// Companion byte cap for MAX_CLINIT_LDC_STRINGS: guards against repeated ldc of one huge Utf8
// constant (up to 64 KiB each).
const MAX_CLINIT_LDC_BYTES: usize = 256 * 1024;

// Aggregate companion to MAX_CLINIT_LDC_BYTES: bounds retention across ALL classes at once, not
// just per class.
const MAX_CANDIDATE_TOTAL_BYTES: usize = 16 * 1024 * 1024;

// Entry-count companion to MAX_CANDIDATE_TOTAL_BYTES, guarding per-entry HashMap/String
// overhead the byte budget alone doesn't count.
const MAX_CANDIDATE_CLASSES: usize = 65536;

// Longest class or field name the decoder handles, and longest method descriptor. Real ones
// are tens of bytes; the format allows 64 KiB, which every instruction could repeat.
const MAX_NAME_BYTES: usize = 256;
const MAX_DESCRIPTOR_BYTES: usize = 4096;

// JVMS §4.3.3: a method takes at most 255 arguments.
const MAX_CTOR_ARGS: usize = 255;

// The class initialiser. A class has one (JVMS §4.6); a crafted second one is not read.
fn clinit(class: &ClassFile) -> Option<CodeAttribute<'_>> {
    let m = class
        .methods
        .iter()
        .find(|m| class.member_name(m) == Some("<clinit>"))?;
    m.code(&class.constant_pool)
}

/// The Phase A candidate pool: every class's retained `<clinit>` ldc strings,
/// bounded in aggregate by [`MAX_CANDIDATE_TOTAL_BYTES`] and
/// [`MAX_CANDIDATE_CLASSES`].
#[derive(Default)]
struct CandidatePool {
    /// Ordered, NOT a HashMap: `identify_master_enums_in` iterates this to pick a
    /// fingerprint's best match, and its tie-break only prefers an exact ldc
    /// count over an inexact one. Two candidates that are both inexact but
    /// within `LDC_COUNT_TOLERANCE` are therefore decided by iteration order —
    /// which for a `HashMap` is seeded per process, so the same disc could
    /// resolve a different master enum on a second run and emit different
    /// labels for unchanged input.
    by_class: BTreeMap<String, Vec<String>>,
    /// `putstatic` field names of fingerprint-matching classes (Phase D's ordinals).
    fields: HashMap<String, EnumFields>,
    /// Retained bytes: class names plus every retained string and its handle.
    bytes: usize,
}

impl CandidatePool {
    /// Retain `ldcs` under `class_name` if both aggregate budgets allow it.
    /// Returns false when the entry was rejected (pool full).
    fn insert(&mut self, class_name: &str, ldcs: Vec<String>) -> bool {
        let cost = class_name
            .len()
            .saturating_add(ldcs.len() * size_of::<String>())
            .saturating_add(ldcs.iter().map(String::len).sum::<usize>());
        if self.by_class.len() >= MAX_CANDIDATE_CLASSES
            || self.bytes.saturating_add(cost) > MAX_CANDIDATE_TOTAL_BYTES
        {
            return false;
        }
        self.bytes += cost;
        self.by_class.insert(class_name.to_string(), ldcs);
        true
    }

    /// Retain `fields` for an already-inserted class, within the byte budget.
    /// Returns false when they were rejected (pool full).
    fn insert_fields(&mut self, class_name: &str, fields: EnumFields) -> bool {
        let (names, aliases) = &fields;
        let cost = names.len() * size_of::<String>()
            + names.iter().map(String::len).sum::<usize>()
            + aliases.len() * size_of::<(String, u16)>()
            + aliases.iter().map(|a| a.0.len()).sum::<usize>();
        if self.bytes.saturating_add(cost) > MAX_CANDIDATE_TOTAL_BYTES {
            return false;
        }
        self.bytes += cost;
        self.fields.insert(class_name.to_string(), fields);
        true
    }
}

// [`identify_master_enums_in`] over a jar.
#[cfg(test)]
fn identify_master_enums(
    archive: &mut jar::Jar,
    budget: &mut u64,
) -> Vec<(&'static str, MasterEnum)> {
    identify_master_enums_in(&mut Classes::Jar(archive), budget)
}

/// The `.class` entries a Deluxe phase walks: a jar swept fresh, a jar swept while the
/// sweep is kept (Phase A), or the kept sweep (Phases C and D), so each class of the
/// jar is inflated once per parse. Budget charges are the same either way.
enum Classes<'a, 'r> {
    #[cfg(test)]
    Jar(&'a mut jar::Jar),
    Keep(&'a mut jar::DiscJar<'r>, &'a mut Option<jar::ClassSweep>),
    Kept(&'a jar::ClassSweep),
}

impl Classes<'_, '_> {
    fn for_each(&mut self, budget: &mut u64, f: impl FnMut(&str, &ClassFile)) {
        match self {
            #[cfg(test)]
            Classes::Jar(a) => jar::for_each_class_budgeted(&mut **a, budget, f),
            Classes::Keep(a, kept) => **kept = Some(jar::ClassSweep::record(&mut **a, budget, f)),
            Classes::Kept(s) => s.for_each(budget, f),
        }
    }

    fn try_class<R>(
        &mut self,
        name: &str,
        budget: &mut u64,
        f: impl FnMut(&ClassFile) -> Option<R>,
    ) -> Option<R> {
        match self {
            #[cfg(test)]
            Classes::Jar(a) => jar::try_class_budgeted(&mut **a, name, budget, f),
            Classes::Keep(_, Some(kept)) => kept.try_class(name, budget, f),
            Classes::Keep(_, None) => None,
            Classes::Kept(s) => s.try_class(name, budget, f),
        }
    }
}

// Counts a dropped class and keeps the first name, short: it is the disc's own.
fn note_drop(seen: &mut (usize, String), name: &str) {
    if seen.0 == 0 {
        seen.1 = super::label_text(name).chars().take(64).collect();
    }
    seen.0 += 1;
}

/// Phase A. Walk every `.class`, identify the master enums by `<clinit>` ldc-sequence
/// fingerprint. Returns a vector of `(label, MasterEnum)`: at most one match per
/// fingerprint label.
fn identify_master_enums_in(
    classes: &mut Classes<'_, '_>,
    budget: &mut u64,
) -> Vec<(&'static str, MasterEnum)> {
    // First pass: collect the `<clinit>` strings of every class that fits a fingerprint, keyed
    // by the JVM INTERNAL name (`this_class`), not the zip entry name — binding classes
    // reference enum constants as `getstatic <internal>.f`.
    let mut pool = CandidatePool::default();
    let (mut dropped, mut no_fields) = ((0usize, String::new()), (0usize, String::new()));
    classes.for_each(budget, |zip_name, class| {
        let Some(ldcs) = clinit_ldc_strings(class) else {
            return;
        };
        if !FINGERPRINTS.iter().any(|fp| fp_matches(fp, &ldcs)) {
            return;
        }
        let key = class.this_class_name().unwrap_or(zip_name);
        if pool.insert(key, ldcs) {
            if !pool.insert_fields(key, clinit_enum_fields(class)) {
                note_drop(&mut no_fields, key);
            }
        } else {
            note_drop(&mut dropped, key);
        }
    });
    let (count, first) = no_fields;
    if count > 0 {
        tracing::warn!(
            classes = count,
            first = %first,
            bytes = pool.bytes,
            "deluxe: candidate pool cap hit, enum field names dropped; \
             getstatic references to this enum may not resolve"
        );
    }
    let (count, first) = dropped;
    if count > 0 {
        tracing::warn!(
            classes = count,
            first = %first,
            bytes = pool.bytes,
            "deluxe: candidate pool aggregate cap hit, dropping class"
        );
    }
    let candidates = pool.by_class;
    let mut fields_by_class = pool.fields;

    // Second pass: match each fingerprint against the candidate pool.
    let mut out = Vec::new();
    for fp in FINGERPRINTS {
        let mut best: Option<(String, Vec<String>)> = None;
        for (name, ldcs) in &candidates {
            if !fp_matches(fp, ldcs) {
                continue;
            }
            let count = ldcs.len();
            // Prefer exact-count match; otherwise first hit wins.
            match &best {
                None => best = Some((name.clone(), ldcs.clone())),
                Some((_, prev)) => {
                    if count == fp.expected_count && prev.len() != fp.expected_count {
                        best = Some((name.clone(), ldcs.clone()));
                    }
                }
            }
        }
        if let Some((class_name, values)) = best {
            out.push((fp.label, class_name, values));
        }
    }
    out.into_iter()
        .map(|(label, class_name, values)| {
            let (fields, aliases) = fields_by_class.remove(&class_name).unwrap_or_default();
            (
                label,
                MasterEnum {
                    class_name,
                    values,
                    fields,
                    aliases,
                },
            )
        })
        .collect()
}

// The constants' field names by ordinal, and the aliases: see `MasterEnum`.
type EnumFields = (Vec<String>, Vec<(String, u16)>);

// Ordinal -> putstatic field-name mapping (mirrors clinit_ldc_strings' ordinal -> value), so
// MasterEnumTable can resolve a binding class's `getstatic E.<field>` back to an ordinal.
fn clinit_enum_fields(class: &super::class_reader::ClassFile) -> EnumFields {
    let (mut names, mut aliases) = EnumFields::default();
    let mut out_bytes = 0usize;
    let Some(self_name) = class.this_class_name() else {
        return EnumFields::default();
    };
    if self_name.len() > MAX_NAME_BYTES {
        return EnumFields::default();
    }
    let self_descriptor = format!("L{self_name};");
    let Some(code) = clinit(class) else {
        return EnumFields::default();
    };
    let mut ordinals: HashMap<&str, u16> = HashMap::new();
    // The constant the instruction just before pushed.
    let mut pushed: Option<u16> = None;
    // Whether the instruction just before pushed a null.
    let mut after_null = false;
    for insn in code.instructions() {
        let copied = pushed.take();
        let null = std::mem::replace(&mut after_null, insn.opcode == ACONST_NULL);
        if insn.opcode != GETSTATIC && insn.opcode != PUTSTATIC {
            continue;
        }
        let Some(member) = insn
            .cp_index()
            .and_then(|i| class.constant_pool.member_ref(i))
        else {
            continue;
        };
        // Only the enum's own singleton fields (`Lself;` typed, owned by
        // this class) — skip auxiliary statics (`$VALUES` arrays, counters).
        if member.class_name.len() > MAX_NAME_BYTES
            || member.class_name != self_name
            || member.descriptor != self_descriptor
        {
            continue;
        }
        let short = member.name.len() <= MAX_NAME_BYTES;
        if insn.opcode == GETSTATIC {
            pushed = if short {
                ordinals.get(member.name).copied()
            } else {
                None
            };
            continue;
        }
        // `static Lang current = null;`: a field that holds no constant takes no ordinal.
        if null {
            continue;
        }
        // Cap retained bytes too, not just the count — a CONSTANT_Utf8 name
        // is an attacker-controlled u2 length (JVMS 4.4.7), like the sibling
        // `clinit_ldc_strings` guards with MAX_CLINIT_LDC_BYTES.
        if names.len() + aliases.len() >= MAX_CLINIT_LDC_STRINGS
            || out_bytes.saturating_add(member.name.len()) > MAX_CLINIT_LDC_BYTES
        {
            break;
        }
        out_bytes += member.name.len();
        match copied {
            Some(ordinal) => {
                if short {
                    ordinals.insert(member.name, ordinal);
                }
                aliases.push((member.name.to_string(), ordinal));
            }
            None => {
                if short {
                    ordinals.insert(member.name, names.len() as u16);
                }
                names.push(member.name.to_string());
            }
        }
    }
    (names, aliases)
}

#[cfg(test)]
fn clinit_enum_field_names(class: &super::class_reader::ClassFile) -> Vec<String> {
    clinit_enum_fields(class).0
}

/// Every ldc/ldc_w String/Utf8 operand of the class's `<clinit>`, in order; None without one.
/// Stops at MAX_CLINIT_LDC_STRINGS / MAX_CLINIT_LDC_BYTES, which no real enum reaches.
fn clinit_ldc_strings(class: &super::class_reader::ClassFile) -> Option<Vec<String>> {
    let code = clinit(class)?;
    let mut out: Vec<String> = Vec::new();
    let mut out_bytes = 0usize;
    for insn in code.instructions() {
        if insn.opcode != LDC && insn.opcode != LDC_W {
            continue;
        }
        let Some(idx) = insn.cp_index() else {
            continue;
        };
        let resolved = match class.constant_pool.get(idx) {
            Some(CpInfo::String { string_index }) => {
                class.constant_pool.utf8(*string_index).map(str::to_string)
            }
            Some(CpInfo::Utf8(s)) => Some(s.clone()),
            _ => None,
        };
        if let Some(s) = resolved {
            if out.len() >= MAX_CLINIT_LDC_STRINGS
                || out_bytes.saturating_add(s.len()) > MAX_CLINIT_LDC_BYTES
            {
                tracing::debug!(
                    class = ?class.this_class_name().unwrap_or(""),
                    strings = out.len(),
                    bytes = out_bytes,
                    "deluxe: clinit ldc collection hit cap, truncating"
                );
                break;
            }
            out_bytes += s.len();
            out.push(s);
        }
    }
    Some(out)
}

// Whether a class's `<clinit>` ldc strings fit a fingerprint (prefix and count window).
fn fp_matches(fp: &Fingerprint, ldcs: &[String]) -> bool {
    ldcs_match_prefix(ldcs, fp.prefix)
        && ldcs.len().abs_diff(fp.expected_count) <= fp.count_tolerance
}

/// True if the first `prefix.len()` entries of `ldcs` match `prefix`
/// exactly. Case-sensitive (enum names are stable strings, not free
/// text).
fn ldcs_match_prefix(ldcs: &[String], prefix: &[&str]) -> bool {
    if ldcs.len() < prefix.len() {
        return false;
    }
    ldcs.iter()
        .zip(prefix.iter())
        .all(|(got, want)| got == want)
}

// ── Phase C: find the binding class ─────────────────────────────────────────

// Finds binding-class candidates by getstatic-count to the master enums.
// Some discs split the table across audio/subtitle classes, hence top-K.
#[cfg(test)]
fn find_binding_classes(
    archive: &mut jar::Jar,
    master_enum_classes: &HashSet<&str>,
    budget: &mut u64,
) -> Vec<(String, usize)> {
    let language = master_enum_classes
        .iter()
        .find(|c| c.contains("Lang"))
        .copied()
        .unwrap_or_default();
    find_binding_classes_in(
        &mut Classes::Jar(archive),
        master_enum_classes,
        language,
        budget,
    )
}

fn find_binding_classes_in(
    classes: &mut Classes<'_, '_>,
    master_enum_classes: &HashSet<&str>,
    language: &str,
    budget: &mut u64,
) -> Vec<(String, usize)> {
    const MIN_GETSTATIC: usize = 4;
    // `(entry name, getstatic count, audio CodingTypes, lists subtitles, builds enum objects)`.
    let mut candidates: Vec<(String, usize, usize, bool, bool)> = Vec::new();
    classes.for_each(budget, |class_name, class| {
        // A master enum's own <clinit> reads every constant into $VALUES; it is not a binding.
        if class
            .this_class_name()
            .is_some_and(|n| master_enum_classes.contains(n))
        {
            return;
        }
        let count = count_master_enum_getstatic(class, master_enum_classes);
        if count >= MIN_GETSTATIC {
            let (audio, subtitles, objects) = lists(class, master_enum_classes, language);
            candidates.push((class_name.to_string(), count, audio, subtitles, objects));
        }
    });
    candidates.sort_by_key(|c| std::cmp::Reverse(c.1));
    // Anything well below the top candidate is noise: keep at most 4 with at least 40% of its
    // count. The two rescues below may each add one class, so at most 6 are decoded.
    let Some(top) = candidates.first().map(|c| c.1) else {
        return Vec::new();
    };
    let keep = candidates
        .iter()
        .take(4)
        .take_while(|c| c.1 >= (top * 2) / 5) // 40%
        .count();
    let mut dropped = candidates.split_off(keep);
    // A disc with many subtitles and few audios: the audio table is small, not noise.
    if !candidates.iter().any(|c| c.2 > 0)
        && let Some(i) = dropped.iter().position(|c| c.2 > 0)
    {
        candidates.push(dropped.remove(i));
    }
    // And the mirror: many audios and few subtitles. A class known to list subtitles goes first;
    // any other is a guess, not made when a kept class builds enum objects of its own.
    if candidates.iter().any(|c| c.2 > 0) && !candidates.iter().any(|c| c.3) {
        let guess = !candidates.iter().any(|c| c.4);
        let known = dropped.iter().position(|c| c.2 == 0 && c.3);
        if let Some(i) = known.or_else(|| dropped.iter().position(|c| guess && c.2 == 0)) {
            candidates.push(dropped.remove(i));
        }
    }
    for (class, count, ..) in &dropped {
        tracing::debug!(class = ?class, count, "deluxe: class below the binding cut, not read");
    }
    candidates
        .into_iter()
        .map(|(name, n, ..)| (name, n))
        .collect()
}

// How many constructor descriptors `lists` has read on this thread.
#[cfg(test)]
thread_local! {
    static DESCRIPTORS_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// How many labels `title_labels` has bound on this thread.
#[cfg(test)]
thread_local! {
    static LABELS_BOUND: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// What this class's `<clinit>` states it lists: its audio `CodingType` reads, whether it lists
// subtitles (a subtitle `CodingType`, a constructor taking a Language and no `CodingType`, or a
// Language constant beside a null one), and whether it builds an object from any master enum.
fn lists(
    class: &ClassFile,
    master_enum_classes: &HashSet<&str>,
    language: &str,
) -> (usize, bool, bool) {
    let (mut audio, mut subtitles, mut objects) = (0, false, false);
    let Some(code) = clinit(class) else {
        return (audio, subtitles, objects);
    };
    // By descriptor: whether it takes both a Language and a CodingType.
    let mut judged: HashMap<*const u8, bool> = HashMap::new();
    // Since the last `new` or `<init>`: a null was pushed, a CodingType constant was read, a
    // Language constant was read.
    let (mut null, mut coded, mut spoken) = (false, false, false);
    for insn in code.instructions() {
        match insn.opcode {
            NEW => {
                (null, coded, spoken) = (false, false, false);
                continue;
            }
            ACONST_NULL => {
                null = true;
                continue;
            }
            GETSTATIC | INVOKESPECIAL => {}
            _ => continue,
        }
        let Some(member) = insn
            .cp_index()
            .and_then(|i| class.constant_pool.member_ref(i))
        else {
            continue;
        };
        if insn.opcode == GETSTATIC {
            spoken |= member.class_name.len() <= MAX_NAME_BYTES && member.class_name == language;
            if member.class_name == BD_CODING_TYPE_CLASS {
                coded = true;
                if member.name.len() <= MAX_NAME_BYTES {
                    match coding_slot(member.name) {
                        Some(CodingSlot::Audio) => audio += 1,
                        Some(CodingSlot::Subtitle) => subtitles = true,
                        _ => {}
                    }
                }
            }
        } else if member.name == "<init>" {
            let untyped = null && !coded && spoken;
            (null, coded, spoken) = (false, false, false);
            if subtitles || member.descriptor.len() > MAX_DESCRIPTOR_BYTES {
                continue;
            }
            // Each descriptor is read once: any number of instructions can name the same one.
            let takes_both = *judged.entry(member.descriptor.as_ptr()).or_insert_with(|| {
                // Tests count the descriptors read.
                #[cfg(test)]
                DESCRIPTORS_READ.with(|n| n.set(n.get() + 1));
                if member.descriptor.contains('[') {
                    return false;
                }
                let coding = member.descriptor.contains(BD_CODING_TYPE_CLASS);
                let mut takes_language = false;
                // Each `L<class>;` parameter of the descriptor.
                let parameters = member.descriptor.split(';');
                for (_, class) in parameters.filter_map(|p| p.split_once('L')) {
                    takes_language |= class == language;
                    objects |= !coding && master_enum_classes.contains(class);
                }
                subtitles |= takes_language && !coding;
                takes_language && coding
            });
            // A language with `null` in the CodingType's place is a subtitle, as `interpret`
            // reads it.
            subtitles |= untyped && takes_both;
        }
    }
    (audio, subtitles, objects)
}

/// Count `getstatic` instructions in this class's `<clinit>` whose
/// owning class is in `master_enum_classes`. Used by Phase C to find
/// the binding class.
fn count_master_enum_getstatic(class: &ClassFile, master_enum_classes: &HashSet<&str>) -> usize {
    let mut count = 0usize;
    let Some(code) = clinit(class) else {
        return count;
    };
    for insn in code.instructions() {
        if insn.opcode != GETSTATIC {
            continue;
        }
        let Some(idx) = insn.cp_index() else {
            continue;
        };
        let Some(member) = class.constant_pool.member_ref(idx) else {
            continue;
        };
        if member.class_name.len() <= MAX_NAME_BYTES
            && master_enum_classes.contains(member.class_name)
        {
            count += 1;
        }
    }
    count
}

// ── Phase D: bytecode-level decoder for the binding class ───────────────────

/// One construction observed in the binding class's `<clinit>`:
/// `new BindingType; dup; ... args ...; invokespecial BindingType.<init>(...)V`.
/// `args` are the symbolic stack values popped at the invokespecial.
#[derive(Debug, Clone)]
pub(crate) struct Construction {
    pub binding_type: String,
    pub args: Vec<StackVal>,
}

/// One title wrapper: the playlist it names and the arrays its constructor took.
#[derive(Debug, Clone)]
pub(crate) struct TitleTables {
    pub playlist: u32,
    pub arrays: Vec<usize>,
}

// Cap on the title wrappers kept, and on the arrays of one: real discs have tens and four.
const MAX_TITLES: usize = 1024;
const MAX_TITLE_ARRAYS: usize = 8;
// Cap on the Deluxe jars whose labels are rated against the playlists: real discs have one or two.
const MAX_RATED_JARS: usize = 8;

/// Symbolic-stack value during binding `<clinit>` walking.
#[derive(Debug, Clone)]
pub(crate) enum StackVal {
    Int(i32),
    /// Reference to a master-enum value: (enum kind, ordinal).
    EnumRef {
        kind: &'static str,
        ordinal: u16,
    },
    // Reference to org.bluray.ti.CodingType; field name (e.g.
    // DOLBY_AC3_AUDIO) is the codec id — NOT a Deluxe-internal enum, read
    // straight from the binding constructor's getstatic operand.
    CodingType(Rc<str>),
    /// An uninitialized `new` object — popped by the matching
    /// invokespecial.
    NewObj(Rc<str>),
    /// An object whose constructor ran: index into the walk's constructions.
    Built(usize),
    /// A reference array made here: index into the walk's arrays.
    Array(usize),
    /// Anything we can't model — stack effect tracked but content
    /// opaque. Lets the walker stay in sync past loads/computed
    /// values it doesn't understand.
    Unknown,
    /// `aconst_null`: where a CodingType could go, it states "not audio".
    Null,
    /// An opaque long or double: one value, two stack words (JVMS §2.11.1).
    Wide,
}

impl StackVal {
    // Stack words this value occupies.
    fn words(&self) -> usize {
        if matches!(self, StackVal::Wide) { 2 } else { 1 }
    }

    // Opaque value of a field descriptor type.
    fn of_type(descriptor: &str) -> Self {
        if matches!(descriptor, "J" | "D") {
            StackVal::Wide
        } else {
            StackVal::Unknown
        }
    }
}

/// Fully-qualified class name of the BD-J spec codec enum that
/// Deluxe constructors reference directly.
const BD_CODING_TYPE_CLASS: &str = "org/bluray/ti/CodingType";

// Cap on Constructions retained from a binding `<clinit>` walk (also bounds
// decode_binding_class's per-class union and parse's cross-class union).
const MAX_CONSTRUCTIONS: usize = 4096;

/// Result of walking a binding class's `<clinit>`.
#[derive(Debug, Default)]
pub(crate) struct Decoded {
    /// One per `new X / invokespecial X.<init>` sequence, in bytecode order.
    pub constructions: Vec<Construction>,
    /// Per array, the constructions stored into it, in index order; `usize::MAX` for anything else.
    /// A gap after the first stored element is one `usize::MAX`; one before it is not shown.
    pub arrays: Vec<Vec<usize>>,
    /// The title wrappers, in bytecode order.
    pub titles: Vec<TitleTables>,
    /// Events where the symbolic stack lost sync with the real one.
    pub drift: usize,
    /// Whether a cap dropped a stream or a title.
    pub cut: bool,
}

/// Phase D entry point: fetch the named binding class from `archive` and run the
/// bytecode walker against its `<clinit>`.
#[cfg(test)]
fn decode_binding(
    archive: &mut jar::Jar,
    binding_class_name: &str,
    master: &MasterEnumTable,
    budget: &mut u64,
) -> Decoded {
    decode_binding_in(
        &mut Classes::Jar(archive),
        binding_class_name,
        master,
        budget,
    )
}

fn decode_binding_in(
    classes: &mut Classes<'_, '_>,
    binding_class_name: &str,
    master: &MasterEnumTable,
    budget: &mut u64,
) -> Decoded {
    // Fetched by entry name: the classes ahead of it in the jar are not inflated or
    // parsed, so they do not spend the shared budget.
    classes
        .try_class(binding_class_name, budget, |class| {
            Some(decode_binding_class(class, master))
        })
        .unwrap_or_default()
}

// The elements of an array in index order, one `usize::MAX` for each gap after the first. One
// for a whole gap: a crafted index can be anything.
fn in_index_order(stored: BTreeMap<u32, usize>) -> Vec<usize> {
    let mut out = Vec::with_capacity(stored.len());
    let mut next: Option<u32> = None;
    for (at, item) in stored {
        if next.is_some_and(|n| n != at) {
            out.push(usize::MAX);
        }
        out.push(item);
        next = at.checked_add(1);
    }
    out
}

/// Walk the class's `<clinit>` with the symbolic stack machine.
pub(crate) fn decode_binding_class(class: &ClassFile, master: &MasterEnumTable) -> Decoded {
    let Some(code) = clinit(class) else {
        return Decoded::default();
    };
    let mut ctx = BindingDecoder::new(&class.constant_pool, master);
    ctx.run(&code);
    Decoded {
        constructions: ctx.constructions,
        arrays: ctx.arrays.into_iter().map(in_index_order).collect(),
        titles: ctx.titles,
        drift: ctx.drift,
        cut: ctx.cut,
    }
}

/// Tracks the symbolic stack as the walker advances through `<clinit>`.
/// `constructions` accumulates each completed `new X; ... invokespecial X.<init>`.
struct BindingDecoder<'a> {
    pool: &'a ConstantPool,
    master: &'a MasterEnumTable,
    stack: Vec<StackVal>,
    /// Depth limit for `stack`, taken from the Code attribute's own `max_stack`
    /// in [`run`](Self::run). Zero until then.
    max_stack: usize,
    constructions: Vec<Construction>,
    /// Per array, the construction stored at each index (see [`Decoded::arrays`]).
    arrays: Vec<BTreeMap<u32, usize>>,
    /// Static fields holding one of `arrays`, by class and field name.
    statics: HashMap<(&'a str, &'a str), usize>,
    titles: Vec<TitleTables>,
    /// Count of events where the symbolic stack lost sync (see [`Decoded::drift`]).
    drift: usize,
    /// See [`Decoded::cut`].
    cut: bool,
}

impl<'a> BindingDecoder<'a> {
    fn new(pool: &'a ConstantPool, master: &'a MasterEnumTable) -> Self {
        Self {
            pool,
            master,
            stack: Vec::new(),
            max_stack: 0,
            constructions: Vec::new(),
            arrays: Vec::new(),
            statics: HashMap::new(),
            titles: Vec::new(),
            drift: 0,
            cut: false,
        }
    }

    /// Run the walker over the given Code attribute. On exit the
    /// `constructions` field holds the result.
    pub(crate) fn run(&mut self, code: &CodeAttribute<'_>) {
        self.max_stack = code.max_stack as usize;
        let mut end = 0;
        for insn in code.instructions() {
            end = insn.pc + 1 + insn.operands.len();
            self.step(insn);
        }
        // The iterator stops at an opcode it cannot size: the rest is never decoded.
        if end < code.code.len() {
            self.drift = self.drift.saturating_add(1);
            tracing::debug!(pc = end, "deluxe: undecodable opcode ends the walk early");
        }
    }

    // The symbolic stack no longer matches the real one at `insn`.
    fn lost_sync(&mut self, insn: &Instruction<'_>) {
        self.drift = self.drift.saturating_add(1);
        tracing::debug!(
            pc = insn.pc,
            opcode = insn.opcode,
            "deluxe: symbolic stack drift"
        );
    }

    // A `<init>` of `class` whose operands were lost: record an argless construction so the
    // binding still takes its STN slot (numbering stays aligned); it resolves no label.
    fn placeholder(&mut self, class: &str, is_container: bool) {
        if is_container {
            return;
        }
        if self.constructions.len() >= MAX_CONSTRUCTIONS {
            self.cut = true;
            return;
        }
        self.constructions.push(Construction {
            binding_type: if class.len() <= MAX_NAME_BYTES {
                class.to_string()
            } else {
                String::new()
            },
            args: Vec::new(),
        });
    }

    // A title wrapper was built: keep the playlist it names (its first int) and its arrays.
    fn title(&mut self, args: &[StackVal]) {
        let playlist = args
            .iter()
            .find_map(|a| match a {
                StackVal::Int(n) => Some(*n),
                _ => None,
            })
            .and_then(|n| u32::try_from(n).ok())
            .filter(|&n| n <= 99_999);
        let mut arrays: Vec<usize> = args
            .iter()
            .filter_map(|a| match a {
                StackVal::Array(array) => Some(*array),
                _ => None,
            })
            .collect();
        if let Some(playlist) = playlist
            && !arrays.is_empty()
        {
            self.cut |= arrays.len() > MAX_TITLE_ARRAYS;
            arrays.truncate(MAX_TITLE_ARRAYS);
            if self.titles.len() < MAX_TITLES {
                self.titles.push(TitleTables { playlist, arrays });
            } else {
                self.cut = true;
            }
        }
    }

    // Pushes onto the symbolic stack, honouring the declared max_stack: JVMS 4.7.3 forbids
    // exceeding it, so a push past it means unverifiable bytecode. Bounds the decoder against a
    // crafted class.
    fn push(&mut self, val: StackVal) {
        if self.stack.len() >= self.max_stack {
            self.drift = self.drift.saturating_add(1);
            return;
        }
        self.stack.push(val);
    }

    // Pops `n` values of any category; on underflow resyncs on an empty stack.
    fn pop_values(&mut self, insn: &Instruction<'_>, n: usize) {
        match self.stack.len().checked_sub(n) {
            Some(keep) => self.stack.truncate(keep),
            None => {
                self.lost_sync(insn);
                self.stack.clear();
            }
        }
    }

    // Pops whole values totalling exactly `n` stack words (top last). None, after a
    // resync, on underflow or when that would split a long/double (JVMS §2.11.1).
    fn take_words(&mut self, insn: &Instruction<'_>, n: usize) -> Option<Vec<StackVal>> {
        let (mut at, mut got) = (self.stack.len(), 0);
        while got < n && at > 0 {
            at -= 1;
            got += self.stack[at].words();
        }
        if got != n {
            self.lost_sync(insn);
            self.stack.clear();
            return None;
        }
        Some(self.stack.split_off(at))
    }

    // dup, dup_x1/x2, dup2, dup2_x1/x2: copy the top `n` words beneath the next `m`.
    fn dup_under(&mut self, insn: &Instruction<'_>, n: usize, m: usize) {
        let Some(top) = self.take_words(insn, n) else {
            return;
        };
        let Some(under) = self.take_words(insn, m) else {
            return;
        };
        for v in top.clone().into_iter().chain(under).chain(top) {
            self.push(v);
        }
    }

    // Pops `n` operands and pushes one result, a long/double when `wide`.
    fn op(&mut self, insn: &Instruction<'_>, n: usize, wide: bool) {
        self.pop_values(insn, n);
        self.push(if wide {
            StackVal::Wide
        } else {
            StackVal::Unknown
        });
    }

    fn step(&mut self, insn: Instruction<'_>) {
        let insn = &insn;
        match insn.opcode {
            // Push small int constants.
            ICONST_M1 => self.push(StackVal::Int(-1)),
            ICONST_0 => self.push(StackVal::Int(0)),
            ICONST_1 => self.push(StackVal::Int(1)),
            ICONST_2 => self.push(StackVal::Int(2)),
            ICONST_3 => self.push(StackVal::Int(3)),
            ICONST_4 => self.push(StackVal::Int(4)),
            ICONST_5 => self.push(StackVal::Int(5)),
            BIPUSH => {
                if let Some(b) = insn.operand_u8() {
                    self.push(StackVal::Int(b as i8 as i32));
                } else {
                    self.push(StackVal::Unknown);
                }
            }
            SIPUSH => {
                if let Some(w) = insn.operand_u16() {
                    self.push(StackVal::Int(w as i16 as i32));
                } else {
                    self.push(StackVal::Unknown);
                }
            }
            LCONST_0 | LCONST_1 | DCONST_0 | DCONST_1 | LDC2_W => self.push(StackVal::Wide),
            ACONST_NULL => self.push(StackVal::Null),
            FCONST_0..=FCONST_2 => self.push(StackVal::Unknown),
            // ldc/ldc_w: push Int when the operand is an Integer
            // constant; otherwise push Unknown (we don't care about
            // Strings here — labels come via getstatic, not ldc).
            LDC | LDC_W => {
                let v = insn
                    .cp_index()
                    .and_then(|i| match self.pool.get(i) {
                        Some(CpInfo::Integer(n)) => Some(StackVal::Int(*n)),
                        _ => None,
                    })
                    .unwrap_or(StackVal::Unknown);
                self.push(v);
            }
            // Local loads and stores (the long/double loads first).
            LLOAD | DLOAD | LLOAD_0..=LLOAD_3 | DLOAD_0..=DLOAD_3 => self.push(StackVal::Wide),
            ILOAD..=ALOAD_3 => self.push(StackVal::Unknown),
            ISTORE..=ASTORE_3 => self.pop_values(insn, 1),
            WIDE => match insn.operand_u8() {
                Some(LLOAD | DLOAD) => self.push(StackVal::Wide),
                Some(ILOAD | FLOAD | ALOAD) => self.push(StackVal::Unknown),
                Some(ISTORE..=ASTORE) => self.pop_values(insn, 1),
                Some(IINC) => {}
                _ => self.lost_sync(insn),
            },
            // Array loads pop (arrayref, index); stores also pop the value.
            LALOAD | DALOAD => self.op(insn, 2, true),
            IALOAD..=SALOAD => self.op(insn, 2, false),
            AASTORE => {
                if let [.., StackVal::Array(array), index, value] = self.stack.as_slice() {
                    let item = match value {
                        StackVal::Built(i) => *i,
                        _ => usize::MAX,
                    };
                    let stores = &mut self.arrays[*array];
                    // An index the walk does not know is taken for the one after the highest stored.
                    let next = stores
                        .last_key_value()
                        .map_or(0, |(&at, _)| at.saturating_add(1));
                    let at = match index {
                        StackVal::Int(n) => u32::try_from(*n).unwrap_or(next),
                        _ => next,
                    };
                    stores.insert(at, item);
                }
                self.pop_values(insn, 3);
            }
            IASTORE..=SASTORE => self.pop_values(insn, 3),
            // new X — push an uninit-object marker. The matching
            // invokespecial will consume this + the args and emit a
            // Construction.
            NEW => {
                let class_name = insn
                    .cp_index()
                    .and_then(|i| self.pool.class_name(i))
                    .filter(|n| n.len() <= MAX_NAME_BYTES)
                    .unwrap_or("");
                // Rc: `dup` copies the handle. An over-long name is kept as "": no binding
                // has one.
                self.push(StackVal::NewObj(class_name.into()));
            }
            // Word-level stack ops (a long/double is one two-word value).
            POP => drop(self.take_words(insn, 1)),
            POP2 => drop(self.take_words(insn, 2)),
            DUP => self.dup_under(insn, 1, 0),
            DUP_X1 => self.dup_under(insn, 1, 1),
            DUP_X2 => self.dup_under(insn, 1, 2),
            DUP2 => self.dup_under(insn, 2, 0),
            DUP2_X1 => self.dup_under(insn, 2, 1),
            DUP2_X2 => self.dup_under(insn, 2, 2),
            SWAP => {
                if let Some(a) = self.take_words(insn, 1)
                    && let Some(b) = self.take_words(insn, 1)
                {
                    for v in a.into_iter().chain(b) {
                        self.push(v);
                    }
                }
            }
            // Arithmetic: in 0x60..=0x83 the long/double forms are the odd opcodes.
            IADD..=DREM | ISHL..=LXOR => self.op(insn, 2, insn.opcode % 2 == 1),
            INEG..=DNEG => self.op(insn, 1, insn.opcode % 2 == 1),
            IINC => {}
            I2L | I2D | L2D | F2L | F2D | D2L => self.op(insn, 1, true),
            I2L..=I2S => self.op(insn, 1, false),
            LCMP..=DCMPG => self.op(insn, 2, false),
            // Conditional branches pop their operands; the walk stays linear.
            IFEQ..=IFLE | IFNULL | IFNONNULL | TABLESWITCH | LOOKUPSWITCH => {
                self.pop_values(insn, 1)
            }
            IF_ICMPEQ..=IF_ACMPNE => self.pop_values(insn, 2),
            MONITORENTER | MONITOREXIT => self.pop_values(insn, 1),
            // getstatic Y.Z — if Y is one of our master enum classes,
            // resolve Z to an ordinal and push an EnumRef. Otherwise
            // push an opaque value so we stay in sync.
            GETSTATIC => {
                let pool = self.pool;
                let Some(m) = insn.cp_index().and_then(|i| pool.member_ref(i)) else {
                    self.lost_sync(insn);
                    self.push(StackVal::Unknown);
                    return;
                };
                let val = if m.class_name == BD_CODING_TYPE_CLASS && m.name.len() <= MAX_NAME_BYTES
                {
                    StackVal::CodingType(m.name.into())
                } else if m.class_name == BD_CODING_TYPE_CLASS {
                    self.lost_sync(insn);
                    StackVal::Unknown
                } else if let Some((kind, ordinal)) = self.master.resolve(m.class_name, m.name) {
                    // No text for it: the enum's fields and texts do not line up.
                    if matches!(kind, "Language" | "Purpose")
                        && self.master.value(kind, ordinal).is_none()
                    {
                        self.lost_sync(insn);
                    }
                    StackVal::EnumRef { kind, ordinal }
                } else if m.descriptor.starts_with('[')
                    && m.class_name.len() <= MAX_NAME_BYTES
                    && m.name.len() <= MAX_NAME_BYTES
                    && let Some(&array) = self.statics.get(&(m.class_name, m.name))
                {
                    StackVal::Array(array)
                } else {
                    if m.descriptor.starts_with('L') && self.master.names_streams(m.class_name) {
                        self.lost_sync(insn);
                    }
                    StackVal::of_type(m.descriptor)
                };
                self.push(val);
            }
            PUTSTATIC => {
                let pool = self.pool;
                if let Some(&StackVal::Array(array)) = self.stack.last()
                    && let Some(m) = insn.cp_index().and_then(|i| pool.member_ref(i))
                    && m.class_name.len() <= MAX_NAME_BYTES
                    && m.name.len() <= MAX_NAME_BYTES
                {
                    self.statics.insert((m.class_name, m.name), array);
                }
                self.pop_values(insn, 1);
            }
            GETFIELD => {
                let Some(m) = insn.cp_index().and_then(|i| self.pool.member_ref(i)) else {
                    self.lost_sync(insn);
                    return self.op(insn, 1, false);
                };
                self.pop_values(insn, 1);
                self.push(StackVal::of_type(m.descriptor));
            }
            PUTFIELD => self.pop_values(insn, 2),
            // invokespecial X.<init>(...) — pop args per descriptor. If the
            // object underneath the args is a NewObj of class X (set by an
            // earlier `new X / dup`), emit a Construction.
            INVOKESPECIAL => {
                let Some(member) = insn.cp_index().and_then(|i| self.pool.member_ref(i)) else {
                    self.lost_sync(insn);
                    return;
                };
                if member.descriptor.len() > MAX_DESCRIPTOR_BYTES {
                    self.lost_sync(insn);
                    self.stack.clear();
                    if member.name == "<init>" {
                        self.placeholder(member.class_name, false);
                    } else {
                        self.push(StackVal::Unknown);
                    }
                    return;
                }
                let arg_count = parse_method_arg_count(member.descriptor);
                let is_init = member.name == "<init>";
                // A per-stream binding ctor takes only scalars/enum refs, never an
                // array; a ctor with an array param is a container/title wrapper and
                // must not be recorded as a stream binding (stack still unwinds below).
                let is_container = member.descriptor.contains('[');
                if self.stack.len() < arg_count + 1 {
                    // Underflow: resync on an empty stack, keep the binding's slot.
                    self.lost_sync(insn);
                    self.stack.clear();
                    if is_init {
                        self.placeholder(member.class_name, is_container);
                    }
                    return;
                }
                let mut args: Vec<StackVal> = self.stack.split_off(self.stack.len() - arg_count);
                if args.len() > MAX_CTOR_ARGS {
                    args.truncate(MAX_CTOR_ARGS);
                    args.shrink_to_fit();
                    self.lost_sync(insn);
                }
                // Underneath the args: the object the constructor
                // operates on. For our pattern it's NewObj(X).
                match self.stack.pop() {
                    Some(StackVal::NewObj(name)) if is_init && *name == *member.class_name => {
                        // Bounded by MAX_CONSTRUCTIONS: an unbounded push here
                        // is ~1 GiB reachable from a crafted `<clinit>`.
                        if is_container {
                            self.title(&args);
                        } else if self.constructions.len() < MAX_CONSTRUCTIONS {
                            let index = self.constructions.len();
                            self.constructions.push(Construction {
                                binding_type: name.to_string(),
                                args,
                            });
                            // The `dup` under the arguments is the object just built.
                            if let Some(top) = self.stack.last_mut()
                                && matches!(top, StackVal::NewObj(n) if *n == name)
                            {
                                *top = StackVal::Built(index);
                            }
                        } else {
                            self.cut = true;
                        }
                    }
                    // `<clinit>` has no `this`: an `<init>` receiver that is not the
                    // matching `new` means the args popped are not this call's.
                    _ if is_init => {
                        self.lost_sync(insn);
                        self.placeholder(member.class_name, is_container);
                    }
                    _ => self.push_return(member.descriptor),
                }
            }
            // invokevirtual / invokestatic / invokeinterface — pop
            // args per descriptor (plus the receiver), push the return value.
            INVOKEVIRTUAL | INVOKESTATIC | INVOKEINTERFACE => {
                let Some(member) = insn.cp_index().and_then(|i| self.pool.member_ref(i)) else {
                    self.lost_sync(insn);
                    return;
                };
                if member.descriptor.len() > MAX_DESCRIPTOR_BYTES {
                    self.lost_sync(insn);
                    self.stack.clear();
                    self.push(StackVal::Unknown);
                    return;
                }
                let receiver = usize::from(insn.opcode != INVOKESTATIC);
                self.pop_values(insn, parse_method_arg_count(member.descriptor) + receiver);
                self.push_return(member.descriptor);
            }
            // anewarray / newarray / arraylength / instanceof: pop 1, push a ref or int.
            ANEWARRAY => {
                self.pop_values(insn, 1);
                self.arrays.push(BTreeMap::new());
                self.push(StackVal::Array(self.arrays.len() - 1));
            }
            NEWARRAY | ARRAYLENGTH | INSTANCEOF => self.op(insn, 1, false),
            MULTIANEWARRAY => {
                let dims = insn.operands.get(2).copied().unwrap_or(0);
                self.op(insn, dims as usize, false);
            }
            // checkcast leaves the (same) reference on the stack.
            CHECKCAST => {
                if self.stack.is_empty() {
                    self.lost_sync(insn);
                }
            }
            // Unconditional transfer. The walk is linear, so a value the target would merge is
            // lost here and its use shows up as drift.
            GOTO | GOTO_W | IRETURN..=RETURN | ATHROW => self.stack.clear(),
            NOP => {}
            // Unmodelled (jsr/ret, invokedynamic, reserved): stack effect unknown, so the
            // walk is no longer exact.
            _ => self.lost_sync(insn),
        }
    }

    // Pushes a method descriptor's return value (nothing for void).
    fn push_return(&mut self, descriptor: &str) {
        match descriptor.rsplit_once(')') {
            Some((_, "V")) => {}
            Some((_, ret)) => self.push(StackVal::of_type(ret)),
            None => self.push(StackVal::Unknown),
        }
    }
}

// Counts argument values in a JVMS descriptor like `(IILjava/lang/String;LFoo;)V`.
// One per field descriptor: a long/double arg is one (two-word) `StackVal::Wide`.
fn parse_method_arg_count(descriptor: &str) -> usize {
    let bytes = descriptor.as_bytes();
    let mut i = 1; // skip leading '('
    let mut count = 0;
    while i < bytes.len() && bytes[i] != b')' {
        match bytes[i] {
            b'[' => {
                // array — consume the '[' and continue (the element
                // descriptor follows).
                i += 1;
                continue;
            }
            b'L' => {
                // reference type — skip to ';'.
                while i < bytes.len() && bytes[i] != b';' {
                    i += 1;
                }
                i += 1; // skip the ';'
                count += 1;
            }
            b'B' | b'C' | b'D' | b'F' | b'I' | b'J' | b'S' | b'Z' => {
                i += 1;
                count += 1;
            }
            _ => {
                // Malformed — best-effort, stop.
                break;
            }
        }
    }
    count
}

// ── Master enum lookup table ────────────────────────────────────────────────

/// Fast-lookup form of Phase A's master enum identifications. Built
/// once per disc, consumed by Phase D's getstatic resolver.
pub(crate) struct MasterEnumTable {
    /// class_name → (kind, field_name → ordinal).
    by_class: HashMap<String, (&'static str, HashMap<String, u16>)>,
    /// kind → ordinal-indexed string values.
    by_kind: HashMap<&'static str, Vec<String>>,
}

impl MasterEnumTable {
    pub(crate) fn from(enums: &[(&'static str, MasterEnum)]) -> Self {
        let mut by_class = HashMap::new();
        let mut by_kind = HashMap::new();
        for (kind, m) in enums {
            // Binding classes use obfuscated field names (`getstatic <enum>.a`), so the resolver
            // keys on the captured `putstatic` names (`m.fields`). An enum with none captured
            // (see [`MasterEnum::fields`]) falls back to its values.
            let keys: &[String] = if m.fields.is_empty() {
                &m.values
            } else {
                &m.fields
            };
            let mut field_map: HashMap<String, u16> = keys
                .iter()
                .enumerate()
                .map(|(i, v)| (v.clone(), i as u16))
                .collect();
            field_map.extend(m.aliases.iter().cloned());
            by_class.insert(m.class_name.clone(), (*kind, field_map));
            by_kind.insert(*kind, m.values.clone());
        }
        MasterEnumTable { by_class, by_kind }
    }

    // Whether `class` is a master enum that names a stream's language or purpose.
    fn names_streams(&self, class: &str) -> bool {
        class.len() <= MAX_NAME_BYTES
            && self
                .by_class
                .get(class)
                .is_some_and(|(kind, _)| matches!(*kind, "Language" | "Purpose"))
    }

    // The class of the Language enum, or "" when none was found.
    fn language_class(&self) -> &str {
        let found = self
            .by_class
            .iter()
            .find(|(_, (kind, _))| *kind == "Language");
        found.map_or("", |(class, _)| class.as_str())
    }

    fn class_name_set(&self) -> HashSet<&str> {
        self.by_class.keys().map(String::as_str).collect()
    }

    /// Resolve a `getstatic <class>.<field>` to (kind, ordinal). The
    /// kind is one of "Language", "Purpose", "VideoFormat", "Region",
    /// "Studio" (per the FINGERPRINTS table).
    pub(crate) fn resolve(
        &self,
        class_name: &str,
        field_name: &str,
    ) -> Option<(&'static str, u16)> {
        if class_name.len() > MAX_NAME_BYTES || field_name.len() > MAX_NAME_BYTES {
            return None;
        }
        let (kind, fields) = self.by_class.get(class_name)?;
        let ordinal = fields.get(field_name).copied()?;
        Some((*kind, ordinal))
    }

    /// Resolve (kind, ordinal) → value string.
    pub(crate) fn value(&self, kind: &str, ordinal: u16) -> Option<&str> {
        self.by_kind
            .get(kind)?
            .get(ordinal as usize)
            .map(String::as_str)
    }
}

// ── interpret: Constructions → StreamLabels ─────────────────────────────────

#[cfg(test)]
fn interpret_streams(constructions: &[Construction], master: &MasterEnumTable) -> Vec<StreamLabel> {
    let kinds = slot_kinds(constructions);
    interpret(constructions, &kinds, master)
        .labels
        .into_iter()
        .map(|(label, _)| label)
        .collect()
}

// One list of constructions read as streams.
#[derive(Default)]
struct Interpreted {
    /// The labels, numbered in list order, each with the first int its constructor took.
    labels: Vec<(StreamLabel, Option<i32>)>,
    /// Per type (audio, subtitle): the first int of every labelled stream, and of each stream
    /// without a label that states a slot.
    stated: [Vec<Option<i32>>; 2],
    /// Slots taken per type (audio, subtitle), by streams without a label too.
    taken: [u16; 2],
}

// The highest slot a stream can state: an STN table counts a type's primary and secondary
// streams in one byte each. A larger first int is no slot.
const MAX_STN_SLOT: u16 = 2 * 255;

// The STN slot a stream's first int states, if it can be one.
fn slot_of(n: Option<i32>) -> Option<u16> {
    u16::try_from(n?)
        .ok()
        .filter(|n| (1..=MAX_STN_SLOT).contains(n))
}

// Whether every stream of a list states a slot and no two the same, in whatever order.
fn states_slots(stated: &[Option<i32>]) -> bool {
    let mut seen = HashSet::new();
    stated
        .iter()
        .all(|&n| slot_of(n).is_some_and(|n| seen.insert(n)))
}

// `label`, moved to the slot its stream states when its list is numbered by slots.
fn at_slot((mut label, n): (StreamLabel, Option<i32>), stated: bool) -> StreamLabel {
    if stated && let Some(slot) = slot_of(n) {
        label.stream_number = slot;
    }
    label
}

// Converts one list of per-construction tuples into StreamLabels numbered in list order
// (args identified by TYPE not position).
fn interpret<'c>(
    constructions: impl IntoIterator<Item = &'c Construction>,
    slot_kinds: &HashMap<&str, Option<StreamLabelType>>,
    master: &MasterEnumTable,
) -> Interpreted {
    let mut audio_idx: u16 = 0;
    let mut sub_idx: u16 = 0;
    let mut out = Interpreted::default();

    for c in constructions {
        let mut lang_ord: Option<u16> = None;
        let mut purpose_ord: Option<u16> = None;
        let mut coding_type: Option<String> = None;
        let mut slot: Option<CodingSlot> = None;
        let mut unknown_coding: Option<String> = None;
        let mut stream_idx_hint: Option<i32> = None;
        for arg in &c.args {
            match arg {
                StackVal::EnumRef { kind, ordinal } => match *kind {
                    "Language" => lang_ord = lang_ord.or(Some(*ordinal)),
                    "Purpose" => purpose_ord = purpose_ord.or(Some(*ordinal)),
                    _ => {}
                },
                StackVal::CodingType(name) if slot.is_none() => {
                    slot = coding_slot(name);
                    if slot == Some(CodingSlot::Audio) {
                        coding_type = Some(name.to_string());
                    } else if slot.is_none() {
                        unknown_coding = Some(name.to_string());
                    }
                }
                StackVal::Int(n) => {
                    stream_idx_hint = stream_idx_hint.or(Some(*n));
                }
                _ => {}
            }
        }

        // Interactive graphics / video: numbered in neither the audio nor the PG list.
        if slot == Some(CodingSlot::NoSlot) {
            continue;
        }
        let Some(lang_ord) = lang_ord else {
            // A recognisable stream binding still occupies its STN slot and must
            // advance the counter, or renumbering skews every surviving label.
            let kind = slot_kind(c, slot, slot_kinds).or_else(|| {
                // A type that builds both lists: `null` for the CodingType says which.
                let both = slot_kinds.get(c.binding_type.as_str()) == Some(&None);
                (both && unknown_coding.is_none() && passes_null(c))
                    .then_some(StreamLabelType::Subtitle)
            });
            // None: not a stream binding (`new StringBuilder` and friends): no slot.
            if let Some(kind) = kind {
                let index = match kind {
                    StreamLabelType::Audio => &mut audio_idx,
                    StreamLabelType::Subtitle => &mut sub_idx,
                };
                // Saturating is safe here: no label is produced.
                *index = index.saturating_add(1);
                // An int that is no slot (0 on an "off" entry) says nothing of the numbering.
                if slot_of(stream_idx_hint).is_some() {
                    out.stated[usize::from(super::type_tag(kind))].push(stream_idx_hint);
                }
            }
            continue;
        };

        // A CodingType decides the list. Without one, `null` in its place says "not audio",
        // and a binding that states neither takes its list from its siblings.
        let kind = match slot {
            Some(CodingSlot::Audio) => StreamLabelType::Audio,
            Some(_) => StreamLabelType::Subtitle,
            None if unknown_coding.is_none() && passes_null(c) => StreamLabelType::Subtitle,
            None => slot_kind(c, None, slot_kinds).unwrap_or(StreamLabelType::Subtitle),
        };
        // An unrecognised CodingType of an audio list keeps its name as the codec hint.
        if kind == StreamLabelType::Audio && coding_type.is_none() {
            coding_type = unknown_coding;
        }

        let codec_hint = coding_type
            .as_deref()
            .map(coding_type_to_codec_hint)
            .map(super::label_text)
            .unwrap_or_default();

        // Neither `+= 1` nor `saturating_add` is correct: saturation caused a
        // non-terminating loop in `criterion` and would peg every overflowing
        // stream at the SAME number. Exhausting the 1-based u16 space stops emission.
        let (stream_type, stream_number) = if kind == StreamLabelType::Audio {
            let Some(n) = audio_idx.checked_add(1) else {
                tracing::warn!(
                    emitted = out.labels.len(),
                    "deluxe: audio stream-number space exhausted; truncating labels"
                );
                break;
            };
            audio_idx = n;
            (StreamLabelType::Audio, audio_idx)
        } else {
            let Some(n) = sub_idx.checked_add(1) else {
                tracing::warn!(
                    emitted = out.labels.len(),
                    "deluxe: subtitle stream-number space exhausted; truncating labels"
                );
                break;
            };
            sub_idx = n;
            (StreamLabelType::Subtitle, sub_idx)
        };

        // Resolve language ordinal → enum value string via master
        // table; then route through vocab::lang for ISO code + variant.
        let lang_value = super::label_text(master.value("Language", lang_ord).unwrap_or(""));
        let (language, variant) = match vocab::lang(&lang_value) {
            Some(li) => (li.code.to_string(), li.variant.to_string()),
            // An unmapped name is not a code: the label keeps it as its name only.
            None => (String::new(), String::new()),
        };

        let purpose = match purpose_ord {
            Some(o) => match master.value("Purpose", o) {
                Some(n) if n.eq_ignore_ascii_case("NoForcedDescriptive") => {
                    LabelPurpose::Descriptive
                }
                Some(n) => vocab::purpose(super::cut_label(n)),
                None => deluxe_purpose_to_label(o),
            },
            None => LabelPurpose::Normal,
        };
        // No Purpose value states a qualifier: SDH and RNIB are Language values ("English SDH").
        let qualifier = vocab::qualifier(&lang_value);

        let label = StreamLabel {
            stream_id: None,
            stream_number,
            stream_type,
            language,
            name: lang_value,
            purpose,
            qualifier,
            codec_hint,
            variant,
        };
        out.stated[usize::from(super::type_tag(stream_type))].push(stream_idx_hint);
        out.labels.push((label, stream_idx_hint));
    }

    out.taken = [audio_idx, sub_idx];
    out
}

// One stored array read as a stream list.
struct Table {
    kind: StreamLabelType,
    labels: Vec<StreamLabel>,
}

// What one stored array is when read as a stream list.
enum Listed {
    Streams(Table),
    /// No element is a labelled stream: some other array.
    Other,
    /// It holds labelled streams of these types (audio, subtitle), but of both or in slots that
    /// are not known. `empty`: an element is missing and no stream can be it, so list order is
    /// no numbering either.
    Unbound {
        types: [bool; 2],
        empty: bool,
    },
}

// Per construction, the streams of each type built before it that no array holds: only such a
// one can be an element the walk could not name.
fn loose_before(
    streams: &[Construction],
    arrays: &[Vec<usize>],
    slot_kinds: &HashMap<&str, Option<StreamLabelType>>,
    master: &MasterEnumTable,
) -> Vec<[usize; 2]> {
    let mut held = vec![false; streams.len()];
    for &i in arrays.iter().flatten() {
        if let Some(h) = held.get_mut(i) {
            *h = true;
        }
    }
    let mut before = [0usize; 2];
    let mut out = Vec::with_capacity(streams.len());
    for (c, held) in streams.iter().zip(held) {
        out.push(before);
        if !held {
            let taken = interpret([c], slot_kinds, master).taken;
            before = [0, 1].map(|t: usize| before[t] + usize::from(taken[t]));
        }
    }
    out
}

// The stream list `array` holds, numbered by the slots its streams state when each states its
// own; else by position, which needs every element.
fn table_of(
    array: &[usize],
    streams: &[Construction],
    slot_kinds: &HashMap<&str, Option<StreamLabelType>>,
    master: &MasterEnumTable,
    loose: &[[usize; 2]],
) -> Listed {
    let items = array.iter().filter_map(|&i| streams.get(i));
    let Interpreted { labels, .. } = interpret(items, slot_kinds, master);
    let Some(kind) = labels.first().map(|(l, _)| l.stream_type) else {
        return Listed::Other;
    };
    if labels.iter().any(|(l, _)| l.stream_type != kind) {
        return Listed::Unbound {
            types: [true, true],
            empty: false,
        };
    }
    // Labelled streams only: one without a label may repeat a labelled slot.
    let stated: Vec<Option<i32>> = labels.iter().map(|&(_, n)| n).collect();
    let stated = states_slots(&stated);
    let missing = |i: &usize| *i >= streams.len();
    if !stated && array.iter().any(missing) {
        // A stream built between its neighbours, or ahead of the first, may be the element the
        // walk could not name. With none there the element is empty.
        let tag = usize::from(super::type_tag(kind));
        let built = |i: usize| loose.get(i).map_or(0, |n| n[tag]);
        // Ahead of the first stream a subtitle list may hold its "off" entry, which takes no slot.
        let (mut from, mut counts) = (0usize, kind == StreamLabelType::Audio);
        let (mut gap, mut empty) = (false, false);
        for i in array {
            if missing(i) {
                gap = counts;
            } else {
                empty |= gap && built(*i) <= from;
                (from, gap, counts) = (built(*i), false, true);
            }
        }
        let types = [0, 1].map(|t: usize| t == tag);
        return Listed::Unbound { types, empty };
    }
    let mut labels: Vec<StreamLabel> = labels.into_iter().map(|l| at_slot(l, stated)).collect();
    // Two titles may store one list in different orders.
    labels.sort_by_key(|l| l.stream_number);
    Listed::Streams(Table { kind, labels })
}

fn same_label(a: &StreamLabel, b: &StreamLabel) -> bool {
    a.language == b.language
        && a.purpose == b.purpose
        && a.qualifier == b.qualifier
        && a.variant == b.variant
}

type Slots = Vec<(StreamLabelType, super::StreamId, String)>;

// The labels the title wrappers give, each bound to its slot of its title's playlist, plus
// unbound the list every title agrees on. Also whether every list read against a playlist fitted
// it and each type's had one that did, and which types a title had a list for, usable or not.
fn title_labels(
    streams: &[Construction],
    arrays: &[Vec<usize>],
    titles: &[TitleTables],
    master: &MasterEnumTable,
    mut slots_of: impl FnMut(u32) -> Option<Slots>,
) -> (Vec<StreamLabel>, bool, [bool; 2]) {
    let kinds = slot_kinds(streams);
    let loose = loose_before(streams, arrays, &kinds, master);
    let mut tables: BTreeMap<usize, Listed> = BTreeMap::new();
    for &id in titles.iter().flat_map(|t| &t.arrays) {
        tables.entry(id).or_insert_with(|| {
            arrays.get(id).map_or(Listed::Other, |a| {
                table_of(a, streams, &kinds, master, &loose)
            })
        });
    }
    let mut sorted: Vec<&TitleTables> = titles.iter().collect();
    sorted.sort_by_key(|t| t.playlist);

    let mut exact = true;
    let mut unbound = 0usize;
    let mut used: [Vec<usize>; 2] = Default::default();
    let mut unplaced = [false; 2];
    let mut bound: BTreeMap<(u8, String, u16), Option<StreamLabel>> = BTreeMap::new();
    // The last playlist asked for, its slots split by type.
    let mut last: Option<(u32, Option<[Slots; 2]>)> = None;
    // The (playlist, array) pairs bound: a repeat changes nothing.
    let mut done: HashSet<(u32, usize)> = HashSet::new();
    for title in sorted {
        if last.as_ref().is_none_or(|(id, _)| *id != title.playlist) {
            let split = slots_of(title.playlist).map(|slots| {
                let (audio, subtitle): (Slots, Slots) = slots
                    .into_iter()
                    .partition(|s| s.0 == StreamLabelType::Audio);
                [audio, subtitle]
            });
            last = Some((title.playlist, split));
        }
        let own = last.as_ref().and_then(|(_, split)| split.as_ref());
        for &id in &title.arrays {
            if !done.insert((title.playlist, id)) {
                continue;
            }
            let table = match tables.get(&id) {
                Some(Listed::Streams(table)) => table,
                Some(Listed::Unbound { types, empty }) => {
                    unbound += 1;
                    if *empty {
                        unplaced = [0, 1].map(|t: usize| unplaced[t] || types[t]);
                        exact = false;
                    }
                    continue;
                }
                _ => continue,
            };
            let tag = usize::from(super::type_tag(table.kind));
            used[tag].push(id);
            let Some(own) = own else {
                continue;
            };
            let own = &own[tag];
            let slot = |l: &StreamLabel| {
                let index = usize::from(l.stream_number).checked_sub(1);
                index.and_then(|i| own.get(i))
            };
            let fits =
                table.labels.iter().all(|l| {
                    slot(l).is_some_and(|s| super::languages_compatible(&l.language, &s.2))
                }) && table
                    .labels
                    .iter()
                    .any(|l| slot(l).is_some_and(|s| super::languages_agree(&l.language, &s.2)));
            if !fits {
                exact = false;
                tracing::debug!(
                    playlist = title.playlist,
                    "deluxe: a title's list does not fit its playlist; not bound"
                );
                continue;
            }
            for label in &table.labels {
                #[cfg(test)]
                LABELS_BOUND.with(|n| n.set(n.get() + 1));
                let Some((_, stream, _)) = slot(label) else {
                    continue;
                };
                let tag = super::type_tag(table.kind);
                let key = (tag, stream.clip_id.clone(), stream.pid);
                let full = bound.len() >= MAX_CONSTRUCTIONS;
                match bound.entry(key) {
                    Entry::Vacant(e) => {
                        if !full {
                            let mut label = label.clone();
                            label.stream_id = Some(stream.clone());
                            e.insert(Some(label));
                        } else {
                            exact = false;
                        }
                    }
                    Entry::Occupied(mut e) => {
                        if e.get().as_ref().is_some_and(|b| !same_label(b, label)) {
                            e.insert(None);
                        }
                    }
                }
            }
        }
    }

    if unbound > 0 {
        tracing::info!(
            unbound,
            "deluxe: a title's array is not one stream list; not bound to its playlist"
        );
    }

    // Many titles can share one array: compare it once.
    for ids in &mut used {
        ids.sort_unstable();
        ids.dedup();
    }
    // The types a title lists in an array that could not be read, and in no other that could: it
    // did not agree with the rest.
    let mut apart = [false; 2];
    for title in titles {
        let (mut read, mut unread) = ([false; 2], [false; 2]);
        for id in &title.arrays {
            match tables.get(id) {
                Some(Listed::Streams(t)) => read[usize::from(super::type_tag(t.kind))] = true,
                Some(Listed::Unbound { types, .. }) => {
                    unread = [0, 1].map(|t: usize| unread[t] || types[t]);
                }
                _ => {}
            }
        }
        apart = [0, 1].map(|t: usize| apart[t] || (unread[t] && !read[t]));
    }

    let covered = [0, 1].map(|t: usize| unplaced[t] || !used[t].is_empty());
    let has_bound = [0u8, 1].map(|tag| bound.iter().any(|(k, v)| k.0 == tag && v.is_some()));
    let mut out: Vec<StreamLabel> = bound.into_values().flatten().collect();
    for ((ids, has_bound), apart) in used.iter().zip(has_bound).zip(apart) {
        let mut lists = ids.iter().filter_map(|id| match tables.get(id) {
            Some(Listed::Streams(t)) => Some(t),
            _ => None,
        });
        let Some(first) = lists.next() else {
            continue;
        };
        let unanimous = !apart
            && lists.all(|t| {
                t.labels.len() == first.labels.len()
                    && t.labels
                        .iter()
                        .zip(&first.labels)
                        .all(|(a, b)| a.stream_number == b.stream_number && same_label(a, b))
            });
        if unanimous {
            // Nothing of it was bound: no playlist of this disc has confirmed the list.
            exact &= has_bound;
            out.extend(first.labels.iter().cloned());
        } else if !has_bound {
            exact = false;
            tracing::warn!(
                "deluxe: several titles and none names a playlist of this disc; no labels for this type"
            );
        }
    }
    (out, exact, covered)
}

// The labels of the types no title lists (`covered` has the others), from the union of every
// construction: by the slot each stream states, else in list order. Several lists run together
// are left out: their numbering names no stream.
fn running_labels(running: Interpreted, covered: [bool; 2]) -> Vec<StreamLabel> {
    let Interpreted { labels, stated, .. } = running;
    // Labelled streams only, as in `table_of`: one without a label may repeat a labelled slot.
    let slots = [StreamLabelType::Audio, StreamLabelType::Subtitle].map(|kind| {
        let of_kind = labels.iter().filter(|(l, _)| l.stream_type == kind);
        states_slots(&of_kind.map(|&(_, n)| n).collect::<Vec<_>>())
    });
    let mixed = [0, 1].map(|t: usize| !covered[t] && !slots[t] && several_lists(&stated[t]));
    if mixed[0] || mixed[1] {
        tracing::warn!(
            audio = mixed[0],
            subtitle = mixed[1],
            "deluxe: several stream lists and no title to tell them apart; not labelled"
        );
    }
    labels
        .into_iter()
        .filter_map(|l| {
            let tag = usize::from(super::type_tag(l.0.stream_type));
            (!covered[tag] && !mixed[tag]).then(|| at_slot(l, slots[tag]))
        })
        .collect()
}

// Whether the slots stated are those of several lists: each starts at slot 1 and ascends, with
// or without gaps. Any other order is not taken for slots.
fn several_lists(stated: &[Option<i32>]) -> bool {
    let (mut runs, mut long, mut previous) = (0usize, false, 0i32);
    for &n in stated {
        let Some(n) = n else {
            return false;
        };
        if n == 1 {
            runs += 1;
        } else if runs > 0 && n > previous {
            long = true;
        } else {
            return false;
        }
        previous = n;
    }
    runs > 1 && long
}

// Whether a construction passes `null`, as a subtitle binding may where a CodingType goes.
fn passes_null(c: &Construction) -> bool {
    c.args.iter().any(|a| matches!(a, StackVal::Null))
}

// Which stream list each binding type enumerates, learned from the constructions that DID
// resolve a language; a type that resolved as both kinds is left out (no consistent answer).
// A binding that states neither list counts as subtitles only when no sibling states one.
fn slot_kinds(constructions: &[Construction]) -> HashMap<&str, Option<StreamLabelType>> {
    let mut kinds: HashMap<&str, Option<StreamLabelType>> = HashMap::new();
    let mut untyped: Vec<&str> = Vec::new();
    for c in constructions {
        let mut has_lang = false;
        let mut slot = None;
        let mut unknown = false;
        for arg in &c.args {
            match arg {
                StackVal::EnumRef {
                    kind: "Language", ..
                } => has_lang = true,
                StackVal::CodingType(n) if slot.is_none() => {
                    slot = coding_slot(n);
                    unknown |= slot.is_none();
                }
                _ => {}
            }
        }
        // An unrecognised CodingType name says nothing about the list: not recorded.
        if !has_lang || slot == Some(CodingSlot::NoSlot) || (slot.is_none() && unknown) {
            continue;
        }
        let kind = match slot {
            Some(CodingSlot::Audio) => StreamLabelType::Audio,
            None if !passes_null(c) => {
                untyped.push(c.binding_type.as_str());
                continue;
            }
            _ => StreamLabelType::Subtitle,
        };
        kinds
            .entry(c.binding_type.as_str())
            .and_modify(|e| {
                if *e != Some(kind) {
                    *e = None;
                }
            })
            .or_insert(Some(kind));
    }
    for binding_type in untyped {
        kinds
            .entry(binding_type)
            .or_insert(Some(StreamLabelType::Subtitle));
    }
    kinds
}

// The stream list an unresolved construction occupies a slot in, or None if
// not a stream binding. A recognised CodingType arg is decisive; otherwise
// falls back to what the binding type's resolved siblings showed.
fn slot_kind(
    c: &Construction,
    slot: Option<CodingSlot>,
    slot_kinds: &HashMap<&str, Option<StreamLabelType>>,
) -> Option<StreamLabelType> {
    match slot {
        Some(CodingSlot::Audio) => Some(StreamLabelType::Audio),
        Some(CodingSlot::Subtitle) => Some(StreamLabelType::Subtitle),
        Some(CodingSlot::NoSlot) => None,
        None => slot_kinds.get(c.binding_type.as_str()).copied().flatten(),
    }
}

/// STN list a BD-J `CodingType` stream is numbered in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CodingSlot {
    Audio,
    Subtitle,
    /// Interactive graphics or video: no audio or PG slot.
    NoSlot,
}

// Classifies an org.bluray.ti.CodingType field name; None for an unrecognised one.
fn coding_slot(name: &str) -> Option<CodingSlot> {
    match name {
        "PRESENTATION_GRAPHICS" | "TEXT_SUBTITLE" => Some(CodingSlot::Subtitle),
        "INTERACTIVE_GRAPHICS" => Some(CodingSlot::NoSlot),
        n if n.ends_with("_VIDEO") => Some(CodingSlot::NoSlot),
        n if n.ends_with("_AUDIO") || n.contains("_AUDIO_") => Some(CodingSlot::Audio),
        _ => None,
    }
}

// Maps an org.bluray.ti.CodingType field name (from getstatic operands on
// Deluxe binding classes) to a human-readable codec hint. Unknown field
// names pass through unchanged so unfamiliar codecs still surface something.
fn coding_type_to_codec_hint(field: &str) -> &str {
    match field {
        // Lossless / hi-res.
        "DOLBY_LOSSLESS_AUDIO" => "Dolby TrueHD",
        "DTS_HD_AUDIO_XLL" => "DTS-HD Master Audio",
        "LPCM_AUDIO" => "LPCM",
        // Dolby family.
        "DOLBY_AC3_AUDIO" => "Dolby Digital",
        "DOLBY_DIGITAL_PLUS_AUDIO" => "Dolby Digital Plus",
        // DTS family.
        "DTS_AUDIO" => "DTS",
        "DTS_HD_AUDIO" => "DTS-HD",
        "DTS_HD_AUDIO_EXCEPT_XLL" => "DTS-HD HR",
        "DTS_HD_AUDIO_LBR" => "DTS Express",
        "DRA_AUDIO" | "DRA_EXTENSION_AUDIO" => "DRA",
        // Unknown / future — pass through verbatim so the operator
        // can see what the disc actually authored.
        _ => field,
    }
}

// Purpose by ordinal, for an enum whose names were not read: 0=Normal, 1=Commentary, 2=PiP,
// 3=Trivia, 4=Descriptive, 5=Score, 6=NoForced, 7=NoForcedDescriptive.
fn deluxe_purpose_to_label(ordinal: u16) -> LabelPurpose {
    match ordinal {
        0 => LabelPurpose::Normal,
        1 => LabelPurpose::Commentary,
        2 => LabelPurpose::Normal, // PiP — picture in picture, treated as Normal
        3 => LabelPurpose::Normal, // Trivia — bonus, treated as Normal
        4 => LabelPurpose::Descriptive,
        5 => LabelPurpose::Score,
        6 => LabelPurpose::Normal, // NoForced — semantic unclear; treat as Normal
        7 => LabelPurpose::Descriptive, // NoForcedDescriptive
        _ => LabelPurpose::Normal,
    }
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "deluxe_tests.rs"]
mod tests;
