//! Deluxe BD-J framework: a disc whose `/BDMV/JAR/<x>.jar` holds a `com/bydeluxe/` directory.
//!
//! The menu binds each stream to constants of enum classes. Class and field names are
//! obfuscated per disc, so an enum is told by the strings its `<clinit>` loads.
//!
//! The binding class builds one wrapper per playlist: its first int is the playlist number,
//! and each stream's first int is its STN slot there. Labels bind to that playlist's streams.

use super::class_reader::{
    AASTORE, ACONST_NULL, ALOAD, ALOAD_3, ANEWARRAY, ARRAYLENGTH, ASTORE, ASTORE_3, ATHROW, BIPUSH,
    CHECKCAST, ClassFile, CodeAttribute, ConstantPool, CpInfo, D2L, DALOAD, DCMPG, DCONST_0,
    DCONST_1, DLOAD, DLOAD_0, DLOAD_3, DNEG, DREM, DUP, DUP_X1, DUP_X2, DUP2, DUP2_X1, DUP2_X2,
    F2D, F2L, FCONST_0, FCONST_2, FLOAD, GETFIELD, GETSTATIC, GOTO, GOTO_W, I2D, I2L, I2S, IADD,
    IALOAD, IASTORE, ICONST_0, ICONST_5, ICONST_M1, IF_ACMPNE, IF_ICMPEQ, IFEQ, IFLE, IFNONNULL,
    IFNULL, IINC, ILOAD, INEG, INSTANCEOF, INVOKEINTERFACE, INVOKESPECIAL, INVOKESTATIC,
    INVOKEVIRTUAL, IRETURN, ISHL, ISTORE, Instruction, L2D, LALOAD, LCMP, LCONST_0, LCONST_1, LDC,
    LDC_W, LDC2_W, LLOAD, LLOAD_0, LLOAD_3, LOOKUPSWITCH, LXOR, MONITORENTER, MONITOREXIT,
    MULTIANEWARRAY, MemberRef, NEW, NEWARRAY, NOP, POP, POP2, PUTFIELD, PUTSTATIC, RETURN, SALOAD,
    SASTORE, SIPUSH, SWAP, TABLESWITCH, WIDE,
};
use super::{LabelPurpose, LabelQualifier, ParseResult, StreamLabel, StreamLabelType, jar, vocab};
use crate::mpls::Playlists;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::rc::Rc;
use udf::{SectorRead, UdfFs};

pub fn detect(reader: &mut dyn SectorRead, udf: &UdfFs) -> bool {
    jar::any_jar_has_prefix(reader, udf, jar::DELUXE_PREFIX)
}

pub fn parse(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    playlists: &Playlists,
) -> Option<ParseResult> {
    // One inflate budget for every sweep over every jar this parse opens.
    parse_with_budget(reader, udf, playlists, jar::PARSE_INFLATE_BUDGET)
}

// Cap on the Deluxe jars whose labels are rated against the playlists: real discs have one or two.
const MAX_RATED_JARS: usize = 8;

fn parse_with_budget(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    playlists: &Playlists,
    mut budget: u64,
) -> Option<ParseResult> {
    // A jar that decodes may still give no usable label: the walk then goes on with the next one.
    let mut tried: HashSet<String> = HashSet::new();
    // A jar, or a class in one, could not be read: it may have held the list the labels should
    // come from.
    let mut unread = super::list_cut(udf, "/BDMV/JAR");
    let mut reads = super::ReadBudget::new();
    for round in 0..MAX_RATED_JARS {
        let done = tried.clone();
        let skip = |name: &str| done.contains(name);
        let found =
            jar::for_each_jar_with(reader, udf, jar::DELUXE_PREFIX, &skip, |name, archive| {
                tried.insert(name.to_string());
                let Some(archive) = archive else {
                    unread = true;
                    return None;
                };
                if !jar::has_path_prefix(archive, jar::DELUXE_PREFIX) {
                    return None;
                }
                read_jar(name, archive, &mut budget, &mut unread)
            })?;
        let jar = found.jar.clone();
        let Some(mut result) = rate(reader, udf, playlists, &mut reads, found, budget) else {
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
                    ?jar,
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
    // The loop has ended at its limit: with no jar left it returns.
    let unseen = |name: &str| {
        !tried.contains(name) && jar::known_to_hold(name, jar::DELUXE_PREFIX) != Some(false)
    };
    if super::dir_files(udf, "/BDMV/JAR", ".jar").any(|e| unseen(&e.name)) {
        tracing::warn!("deluxe: too many jars without usable labels; further jars are not read");
    }
    None
}

// What one jar's walk found, before the disc's playlists are read.
struct Found {
    jar: String,
    decoded: Decoded,
    master: MasterEnumTable,
    /// Every construction read as one list.
    running: Interpreted,
}

// Finds the master enums of one jar, then the classes that bind streams to them, and decodes
// those as one list: a disc may split its audio and its subtitles over two classes.
fn read_jar(
    name: &str,
    archive: &mut jar::DiscJar<'_>,
    budget: &mut u64,
    unread: &mut bool,
) -> Option<Found> {
    let (enums, sweep) = identify_master_enums(archive, budget);
    // Also when this jar is rejected below: such a class may have held its list.
    *unread |= sweep.unusable() > 0;
    if enums.is_empty() {
        tracing::info!(jar = ?name, "deluxe: no class is a known enum; no labels from this jar");
        return None;
    }
    let master = MasterEnumTable::from(&enums);
    let binding_classes = find_binding_classes(&sweep, &master, budget);
    let mut decoded = Decoded::default();
    for class_name in &binding_classes {
        if decoded.constructions.len() >= MAX_CONSTRUCTIONS {
            decoded.cut = true;
            break;
        }
        // Fetched by name, so the classes ahead of it in the jar spend none of the budget.
        sweep.try_class(class_name, budget, |class| {
            decoded = decode_binding_class(class, &master, std::mem::take(&mut decoded));
            Some(())
        });
    }
    let streams = &decoded.constructions;
    let running = interpret(streams, &slot_kinds(streams), &master);
    let enums: Vec<_> = enums
        .iter()
        .map(|(kind, m)| (kind, &m.class_name, m.values.len()))
        .collect();
    tracing::info!(
        jar = ?name,
        ?enums,
        ?binding_classes,
        streams = streams.len(),
        drift = decoded.drift,
        labels = running.labels.len(),
        "deluxe: jar decoded"
    );
    if running.labels.is_empty() {
        tracing::warn!(
            jar = ?name,
            "deluxe: no binding resolved a language; no labels from this jar"
        );
        return None;
    }
    Some(Found {
        jar: name.to_string(),
        decoded,
        master,
        running,
    })
}

// Binds the title lists to their playlists and rates the result.
fn rate(
    reader: &mut dyn SectorRead,
    udf: &UdfFs,
    playlists: &Playlists,
    reads: &mut super::ReadBudget,
    found: Found,
    budget: u64,
) -> Option<ParseResult> {
    let Found {
        jar,
        decoded,
        master,
        running,
    } = found;
    let (mut labels, exact, covered) = title_labels(&decoded, &master, |id| {
        super::mpls_universal::playlist_slots(reader, udf, reads, playlists, id)
    });
    // A type no title lists keeps the list the whole walk gives.
    labels.extend(running_labels(running, covered));
    if labels.is_empty() {
        tracing::warn!(?jar, "deluxe: no label could be tied to a stream list");
        return None;
    }
    // Drift can bind a label to the wrong STN slot, and a spent budget may have cut a sweep.
    if decoded.drift > 0 || budget == 0 {
        tracing::warn!(
            ?jar,
            drift = decoded.drift,
            budget_spent = budget == 0,
            "deluxe: bytecode decode was not exact, labels downgraded to low confidence"
        );
        return Some(ParseResult::low(labels));
    }
    if decoded.cut {
        tracing::warn!(
            ?jar,
            "deluxe: more bindings than are kept; labels may be incomplete"
        );
        return Some(ParseResult::medium(labels));
    }
    // With no Purpose enum, a stream's constant from some other enum may well have stated one.
    let unread_purpose = !master.by_kind.contains_key("Purpose")
        && (decoded.constructions.iter().map(Construction::facts))
            .any(|f| f.language.is_some() && f.opaque);
    if unread_purpose {
        tracing::warn!(
            ?jar,
            "deluxe: no purpose enum found; commentary and descriptive tracks are not marked"
        );
    }
    if !exact || unread_purpose {
        return Some(ParseResult::medium(labels));
    }
    Some(ParseResult::high(labels))
}

// ── The master enums ────────────────────────────────────────────────────────

/// One identified master enum class.
#[derive(Debug)]
pub(crate) struct MasterEnum {
    /// JVM internal name (`be`, `com/x/Lang`); the jar entry name only for a class without one.
    class_name: String,
    /// The constants' texts, by ordinal.
    values: Vec<String>,
    /// The ordinal of each static field that holds a constant, copies (`DEFAULT = ENGLISH`)
    /// included. Empty when the class keeps none in a field of its own type.
    fields: HashMap<String, u16>,
}

// What tells a master enum: the first strings its `<clinit>` loads, and about how many it loads.
// The strings are the real test; the count only refuses a wildly different class.
struct Fingerprint {
    label: &'static str,
    prefix: &'static [&'static str],
    expected_count: usize,
    count_tolerance: usize,
}

const FINGERPRINTS: &[Fingerprint] = &[
    Fingerprint {
        label: "Language",
        prefix: &["English", "French", "Spanish", "Dutch"],
        // Universal has 65, Disney and Warner 70.
        expected_count: 70,
        count_tolerance: 8,
    },
    Fingerprint {
        label: "Purpose",
        prefix: &["Normal", "Commentary", "PiP", "Trivia"],
        expected_count: 8,
        count_tolerance: 4,
    },
    Fingerprint {
        label: "VideoFormat",
        prefix: &["HD", "HDR10 Plus", "HD Dolby"],
        expected_count: 7,
        count_tolerance: 4,
    },
    Fingerprint {
        label: "Region",
        prefix: &["USA_D1", "LIC1", "LIC2", "LIC3"],
        expected_count: 22,
        count_tolerance: 4,
    },
    Fingerprint {
        label: "Studio",
        prefix: &["Disney", "Marvel", "Pixar"],
        expected_count: 6,
        count_tolerance: 4,
    },
];

impl Fingerprint {
    fn matches(&self, strings: &[&str]) -> bool {
        strings.starts_with(self.prefix)
            && strings.len().abs_diff(self.expected_count) <= self.count_tolerance
    }
}

// Longest class or field name the decoder handles, and longest method descriptor. Real ones
// are tens of bytes; the format allows 64 KiB, which every instruction could repeat.
const MAX_NAME_BYTES: usize = 256;
const MAX_DESCRIPTOR_BYTES: usize = 4096;

// JVMS §4.3.3: a method takes at most 255 arguments.
const MAX_CTOR_ARGS: usize = 255;

// The field or method an instruction names.
fn member<'p>(pool: &'p ConstantPool, insn: &Instruction<'_>) -> Option<MemberRef<'p>> {
    pool.member_ref(insn.cp_index()?)
}

// Whether both names of `m` are short enough to look up.
fn has_short_names(m: &MemberRef<'_>) -> bool {
    m.class_name.len() <= MAX_NAME_BYTES && m.name.len() <= MAX_NAME_BYTES
}

// The class initialiser. A class has one (JVMS §4.6); a crafted second one is not read.
fn clinit(class: &ClassFile) -> Option<CodeAttribute<'_>> {
    let mut methods = class.methods.iter();
    let clinit = methods.find(|m| class.member_name(m) == Some("<clinit>"))?;
    clinit.code()
}

// Walks every `.class` for the master enums: at most one per fingerprint, which no two share.
// The sweep is returned too: the later phases read its classes instead of inflating them again.
fn identify_master_enums(
    archive: &mut jar::DiscJar<'_>,
    budget: &mut u64,
) -> (Vec<(&'static str, MasterEnum)>, jar::ClassSweep) {
    let mut best: [Option<MasterEnum>; FINGERPRINTS.len()] = Default::default();
    let sweep = jar::ClassSweep::record(archive, budget, |entry_name, class| {
        let strings = clinit_strings(class);
        let Some(i) = FINGERPRINTS.iter().position(|fp| fp.matches(&strings)) else {
            return;
        };
        // A binding class names the enum by its internal name, not by its jar entry.
        let class_name = class.this_class_name().unwrap_or(entry_name);
        // An exact count wins, then the first class name, so every run picks the same class.
        let exact = FINGERPRINTS[i].expected_count;
        let rank = (strings.len() != exact, class_name);
        let held = best[i].as_ref();
        if held.is_some_and(|b| (b.values.len() != exact, b.class_name.as_str()) < rank) {
            return;
        }
        best[i] = Some(MasterEnum {
            class_name: class_name.to_string(),
            // Cut: every `ldc` of a crafted class can name one string of 64 KiB.
            values: strings
                .iter()
                .map(|s| super::cut_label(s).to_string())
                .collect(),
            fields: clinit_enum_fields(class),
        });
    });
    let found = FINGERPRINTS.iter().zip(best);
    let enums = found.filter_map(|(fp, best)| Some((fp.label, best?)));
    (enums.collect(), sweep)
}

// Every string the class's `<clinit>` loads, in order.
fn clinit_strings(class: &ClassFile) -> Vec<&str> {
    let pool = &class.constant_pool;
    let Some(code) = clinit(class) else {
        return Vec::new();
    };
    code.instructions()
        .filter(|insn| matches!(insn.opcode, LDC | LDC_W))
        .filter_map(|insn| match pool.get(insn.cp_index()?)? {
            CpInfo::String { string_index } => pool.utf8(*string_index),
            CpInfo::Utf8(s) => Some(s.as_str()),
            _ => None,
        })
        .collect()
}

// The ordinal of each constant by the field it is stored in: see `MasterEnum::fields`.
fn clinit_enum_fields(class: &ClassFile) -> HashMap<String, u16> {
    let mut fields: HashMap<&str, u16> = HashMap::new();
    let self_name = class.this_class_name();
    let self_name = self_name.filter(|name| name.len() <= MAX_NAME_BYTES);
    let Some((self_name, code)) = self_name.zip(clinit(class)) else {
        return HashMap::new();
    };
    let self_descriptor = format!("L{self_name};");
    let mut constants = 0u16;
    // The ordinal of the constant the instruction just before left on the stack, and whether that
    // instruction was a null or a `dup`.
    let (mut pushed, mut after_null, mut after_dup) = (None, false, false);
    for insn in code.instructions() {
        let copied = pushed.take();
        let null = std::mem::replace(&mut after_null, insn.opcode == ACONST_NULL);
        let dup = std::mem::replace(&mut after_dup, insn.opcode == DUP);
        if insn.opcode == DUP {
            pushed = copied;
        }
        if insn.opcode != GETSTATIC && insn.opcode != PUTSTATIC {
            continue;
        }
        // Only fields of the enum's own type, not its `$VALUES` array or its counters.
        let Some(member) = member(&class.constant_pool, &insn)
            .filter(|m| m.class_name == self_name && m.descriptor == self_descriptor)
        else {
            continue;
        };
        // No reference to an over-long name resolves: it only takes its ordinal.
        let name = if has_short_names(&member) {
            member.name
        } else {
            ""
        };
        if insn.opcode == GETSTATIC {
            pushed = fields.get(name).copied();
        } else if let Some(ordinal) = copied.or((!null).then_some(constants)) {
            // A field that holds no constant (`static Lang current = null;`) takes no ordinal.
            constants += u16::from(copied.is_none());
            fields.insert(name, ordinal);
            pushed = dup.then_some(ordinal);
        }
    }
    fields
        .into_iter()
        .map(|(name, ordinal)| (name.to_string(), ordinal))
        .collect()
}

// ── The binding classes ─────────────────────────────────────────────────────

// What a class's `<clinit>` states it lists.
#[derive(Default)]
struct Lists {
    /// It reads an audio `CodingType`.
    audio: bool,
    /// It reads a subtitle `CodingType`, calls a constructor that takes a Language and no
    /// `CodingType`, or passes a Language and a null where one takes both.
    subtitles: bool,
    /// It calls a constructor that takes a master enum and no `CodingType`.
    objects: bool,
}

// The jar entry names of the classes that bind streams: those that read the most master enum
// constants.
fn find_binding_classes(
    sweep: &jar::ClassSweep,
    master: &MasterEnumTable,
    budget: &mut u64,
) -> Vec<String> {
    const MIN_GETSTATIC: usize = 4;
    let mut candidates: Vec<(String, usize, Lists)> = Vec::new();
    sweep.for_each(budget, |name, class| {
        // A master enum's own <clinit> reads every constant into $VALUES; it is not a binding.
        let own = class.this_class_name();
        if own.is_some_and(|n| master.by_class.contains_key(n)) {
            return;
        }
        let count = count_master_enum_getstatic(class, master);
        if count >= MIN_GETSTATIC {
            candidates.push((name.to_string(), count, lists(class, master)));
        }
    });
    candidates.sort_by_key(|c| std::cmp::Reverse(c.1));
    // Anything well below the top candidate is noise: keep at most 4 with at least 40% of its
    // count. The two rescues below may each add one class, so at most 6 are decoded.
    let top = candidates.first().map_or(0, |c| c.1);
    let keep = candidates
        .iter()
        .take(4)
        .take_while(|c| c.1 >= (top * 2) / 5) // 40%
        .count();
    let mut dropped = candidates.split_off(keep);
    // A disc with many subtitles and few audios: the audio table is small, not noise.
    if !candidates.iter().any(|c| c.2.audio)
        && let Some(i) = dropped.iter().position(|c| c.2.audio)
    {
        candidates.push(dropped.remove(i));
    }
    // And the mirror: many audios and few subtitles. A class known to list subtitles goes first;
    // any other is a guess, not made when a kept class builds enum objects of its own.
    if candidates.iter().any(|c| c.2.audio) && !candidates.iter().any(|c| c.2.subtitles) {
        let guess = !candidates.iter().any(|c| c.2.objects);
        let known = dropped.iter().position(|c| !c.2.audio && c.2.subtitles);
        if let Some(i) = known.or_else(|| dropped.iter().position(|c| guess && !c.2.audio)) {
            candidates.push(dropped.remove(i));
        }
    }
    for (class, count, _) in &dropped {
        tracing::debug!(
            ?class,
            count,
            "deluxe: class below the binding cut, not read"
        );
    }
    candidates.into_iter().map(|c| c.0).collect()
}

// How many constructor descriptors `lists` has read on this thread.
#[cfg(test)]
thread_local! {
    static DESCRIPTORS_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn lists(class: &ClassFile, master: &MasterEnumTable) -> Lists {
    let mut out = Lists::default();
    let Some(code) = clinit(class) else {
        return out;
    };
    let language = master.language_class();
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
        let Some(member) = member(&class.constant_pool, &insn) else {
            continue;
        };
        if insn.opcode == GETSTATIC {
            spoken |= member.class_name.len() <= MAX_NAME_BYTES && member.class_name == language;
            if member.class_name == BD_CODING_TYPE_CLASS {
                coded = true;
                if has_short_names(&member) {
                    let slot = coding_slot(member.name);
                    out.audio |= slot == Some(CodingSlot::Audio);
                    out.subtitles |= slot == Some(CodingSlot::Subtitle);
                }
            }
        } else if member.name == "<init>" {
            let untyped = null && !coded && spoken;
            (null, coded, spoken) = (false, false, false);
            if out.subtitles || member.descriptor.len() > MAX_DESCRIPTOR_BYTES {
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
                    out.objects |= !coding && master.by_class.contains_key(class);
                }
                out.subtitles |= takes_language && !coding;
                takes_language && coding
            });
            // A language with `null` in the CodingType's place is a subtitle, as `interpret`
            // reads it.
            out.subtitles |= untyped && takes_both;
        }
    }
    out
}

// The master enum constants this class's `<clinit>` reads.
fn count_master_enum_getstatic(class: &ClassFile, master: &MasterEnumTable) -> usize {
    let Some(code) = clinit(class) else {
        return 0;
    };
    code.instructions()
        .filter(|insn| insn.opcode == GETSTATIC)
        .filter_map(|insn| member(&class.constant_pool, &insn))
        .filter(|m| m.class_name.len() <= MAX_NAME_BYTES)
        .filter(|m| master.by_class.contains_key(m.class_name))
        .count()
}

// ── The symbolic walk of a binding class ────────────────────────────────────

/// An object the `<clinit>` built: its class and the values its constructor took.
#[derive(Debug, Clone)]
pub(crate) struct Construction {
    binding_type: String,
    args: Vec<StackVal>,
}

// What a construction's arguments state, each told by its TYPE, not its position.
#[derive(Default)]
struct Facts<'c> {
    /// The first Language and the first Purpose constant, by ordinal.
    language: Option<u16>,
    purpose: Option<u16>,
    /// The first int.
    index: Option<i32>,
    /// The first CodingType with a known slot, and that slot; else the last one's name alone.
    coding: Option<&'c str>,
    slot: Option<CodingSlot>,
    /// Whether it passes `null`, and a value the walk could not read.
    null: bool,
    opaque: bool,
}

impl Construction {
    fn facts(&self) -> Facts<'_> {
        let mut f = Facts::default();
        for arg in &self.args {
            match arg {
                StackVal::EnumRef { kind, ordinal } => match *kind {
                    "Language" => f.language = f.language.or(Some(*ordinal)),
                    "Purpose" => f.purpose = f.purpose.or(Some(*ordinal)),
                    _ => {}
                },
                StackVal::CodingType(name) if f.slot.is_none() => {
                    f.slot = coding_slot(name);
                    f.coding = Some(name);
                }
                StackVal::Int(n) => f.index = f.index.or(Some(*n)),
                StackVal::Null => f.null = true,
                StackVal::Unknown => f.opaque = true,
                _ => {}
            }
        }
        f
    }
}

impl Facts<'_> {
    // `null` where a CodingType goes says "not audio".
    fn not_audio(&self) -> bool {
        self.coding.is_none() && self.null
    }
}

/// One title wrapper: the playlist it names and the arrays its constructor took.
#[derive(Debug)]
struct TitleTables {
    playlist: u32,
    arrays: Vec<usize>,
}

// Cap on the title wrappers kept, and on the arrays of one: real discs have tens and four.
const MAX_TITLES: usize = 1024;
const MAX_TITLE_ARRAYS: usize = 8;

/// A value on the symbolic stack.
#[derive(Debug, Clone)]
enum StackVal {
    Int(i32),
    /// A master enum constant.
    EnumRef {
        kind: &'static str,
        ordinal: u16,
    },
    /// A constant of `org.bluray.ti.CodingType`, whose field name is the codec.
    CodingType(Rc<str>),
    /// A `new` object whose constructor has not run.
    NewObj(Rc<str>),
    /// An object whose constructor ran: index into the constructions.
    Built(usize),
    /// A reference array made here: index into the walk's arrays.
    Array(usize),
    /// Any other value.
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

    fn opaque(wide: bool) -> Self {
        if wide {
            StackVal::Wide
        } else {
            StackVal::Unknown
        }
    }

    // Opaque value of a field descriptor type.
    fn of_type(descriptor: &str) -> Self {
        Self::opaque(matches!(descriptor, "J" | "D"))
    }
}

// The BD-J codec enum, which the constructors take directly.
const BD_CODING_TYPE_CLASS: &str = "org/bluray/ti/CodingType";

// Cap on the constructions kept of one jar, and on the streams bound.
const MAX_CONSTRUCTIONS: usize = 4096;

/// What the `<clinit>` of a jar's binding classes built.
#[derive(Debug, Default)]
pub(crate) struct Decoded {
    /// In bytecode order.
    pub constructions: Vec<Construction>,
    /// Per array, the constructions stored into it, in index order; `usize::MAX` for anything else.
    /// A gap after the first stored element is one `usize::MAX`; one before it is not shown.
    arrays: Vec<Vec<usize>>,
    /// In bytecode order.
    titles: Vec<TitleTables>,
    /// Events where the symbolic stack lost sync with the real one.
    pub drift: usize,
    /// Whether a cap dropped a stream or a title.
    cut: bool,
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

/// Walks the class's `<clinit>` and adds what it builds to `so_far`.
pub(crate) fn decode_binding_class(
    class: &ClassFile,
    master: &MasterEnumTable,
    so_far: Decoded,
) -> Decoded {
    let Some(code) = clinit(class) else {
        return so_far;
    };
    let mut decoder = BindingDecoder::new(&class.constant_pool, master, code.max_stack, so_far);
    decoder.run(&code);
    let mut out = decoder.out;
    out.arrays
        .extend(decoder.arrays.into_iter().map(in_index_order));
    out
}

// The symbolic stack machine over one `<clinit>`.
struct BindingDecoder<'a> {
    pool: &'a ConstantPool,
    master: &'a MasterEnumTable,
    stack: Vec<StackVal>,
    /// The Code attribute's own limit for `stack`.
    max_stack: usize,
    /// Per array made here, the construction stored at each index (see [`Decoded::arrays`]).
    arrays: Vec<BTreeMap<u32, usize>>,
    /// Static fields holding one of `arrays`, by class and field name.
    statics: HashMap<(&'a str, &'a str), usize>,
    /// Everything decoded so far; its `arrays` are those of the classes before this one.
    out: Decoded,
}

impl<'a> BindingDecoder<'a> {
    fn new(
        pool: &'a ConstantPool,
        master: &'a MasterEnumTable,
        max_stack: u16,
        so_far: Decoded,
    ) -> Self {
        Self {
            pool,
            master,
            stack: Vec::new(),
            max_stack: usize::from(max_stack),
            arrays: Vec::new(),
            statics: HashMap::new(),
            out: so_far,
        }
    }

    fn run(&mut self, code: &CodeAttribute<'_>) {
        let mut end = 0;
        for insn in code.instructions() {
            end = insn.pc + 1 + insn.operands.len();
            self.step(&insn);
        }
        // The iterator stops at an opcode it cannot size: the rest is never decoded.
        if end < code.code.len() {
            self.out.drift += 1;
            tracing::debug!(pc = end, "deluxe: undecodable opcode ends the walk early");
        }
    }

    // The symbolic stack no longer matches the real one at `insn`.
    fn lost_sync(&mut self, insn: &Instruction<'_>) {
        self.out.drift += 1;
        tracing::debug!(
            pc = insn.pc,
            opcode = insn.opcode,
            "deluxe: symbolic stack drift"
        );
    }

    // Keeps a construction and returns its index, unless the cap is reached.
    fn construct(&mut self, class: &str, args: Vec<StackVal>) -> Option<usize> {
        let index = self.out.constructions.len();
        if index >= MAX_CONSTRUCTIONS {
            self.out.cut = true;
            return None;
        }
        self.out.constructions.push(Construction {
            binding_type: class.to_string(),
            args,
        });
        Some(index)
    }

    // A `<init>` of `class` whose operands were lost: an argless construction, so the binding
    // still takes its STN slot (numbering stays aligned); it resolves no label.
    fn placeholder(&mut self, class: &str) {
        let short = class.len() <= MAX_NAME_BYTES;
        self.construct(if short { class } else { "" }, Vec::new());
    }

    // A title wrapper was built: keep the playlist it names (its first int) and its arrays.
    fn title(&mut self, args: &[StackVal]) {
        let first_int = args.iter().find_map(|a| match a {
            StackVal::Int(n) => Some(*n),
            _ => None,
        });
        let playlist = first_int.and_then(|n| u32::try_from(n).ok());
        let before = self.out.arrays.len();
        let mut arrays: Vec<usize> = args
            .iter()
            .filter_map(|a| match a {
                StackVal::Array(array) => Some(before + array),
                _ => None,
            })
            .collect();
        if let Some(playlist) = playlist.filter(|&n| n <= 99_999)
            && !arrays.is_empty()
        {
            self.out.cut |= arrays.len() > MAX_TITLE_ARRAYS || self.out.titles.len() >= MAX_TITLES;
            arrays.truncate(MAX_TITLE_ARRAYS);
            if self.out.titles.len() < MAX_TITLES {
                self.out.titles.push(TitleTables { playlist, arrays });
            }
        }
    }

    // JVMS §4.7.3 forbids a stack deeper than the declared max_stack: such bytecode is crafted.
    fn push(&mut self, val: StackVal) {
        if self.stack.len() < self.max_stack {
            self.stack.push(val);
        } else {
            self.out.drift += 1;
        }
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
        if let Some(top) = self.take_words(insn, n)
            && let Some(under) = self.take_words(insn, m)
        {
            for v in top.clone().into_iter().chain(under).chain(top) {
                self.push(v);
            }
        }
    }

    // Pops `n` operands and pushes one result, a long/double when `wide`.
    fn op(&mut self, insn: &Instruction<'_>, n: usize, wide: bool) {
        self.pop_values(insn, n);
        self.push(StackVal::opaque(wide));
    }

    fn step(&mut self, insn: &Instruction<'_>) {
        match insn.opcode {
            ICONST_M1..=ICONST_5 => {
                let n = i32::from(insn.opcode) - i32::from(ICONST_0);
                self.push(StackVal::Int(n));
            }
            BIPUSH | SIPUSH => {
                let n = match insn.opcode {
                    BIPUSH => insn.operand_u8().map(|b| i32::from(b as i8)),
                    _ => insn.operand_u16().map(|w| i32::from(w as i16)),
                };
                self.push(n.map_or(StackVal::Unknown, StackVal::Int));
            }
            LCONST_0 | LCONST_1 | DCONST_0 | DCONST_1 | LDC2_W => self.push(StackVal::Wide),
            ACONST_NULL => self.push(StackVal::Null),
            FCONST_0..=FCONST_2 => self.push(StackVal::Unknown),
            LDC | LDC_W => {
                let constant = insn.cp_index().and_then(|i| self.pool.get(i));
                self.push(match constant {
                    Some(CpInfo::Integer(n)) => StackVal::Int(*n),
                    _ => StackVal::Unknown,
                });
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
            I2L | I2D | L2D | F2L | F2D | D2L => self.op(insn, 1, true),
            I2L..=I2S => self.op(insn, 1, false),
            LCMP..=DCMPG => self.op(insn, 2, false),
            // Conditional branches pop their operands; the walk stays linear.
            IFEQ..=IFLE | IFNULL | IFNONNULL | TABLESWITCH | LOOKUPSWITCH => {
                self.pop_values(insn, 1)
            }
            IF_ICMPEQ..=IF_ACMPNE => self.pop_values(insn, 2),
            MONITORENTER | MONITOREXIT => self.pop_values(insn, 1),
            GETSTATIC => {
                let Some(m) = member(self.pool, insn) else {
                    self.lost_sync(insn);
                    self.push(StackVal::Unknown);
                    return;
                };
                let short = has_short_names(&m);
                let val = if m.class_name == BD_CODING_TYPE_CLASS && short {
                    StackVal::CodingType(m.name.into())
                } else if m.class_name == BD_CODING_TYPE_CLASS {
                    self.lost_sync(insn);
                    StackVal::Unknown
                } else if let Some((kind, ordinal)) = self.master.resolve(&m) {
                    // No text for it: the enum's fields and texts do not line up.
                    if matches!(kind, "Language" | "Purpose")
                        && self.master.value(kind, ordinal).is_none()
                    {
                        self.lost_sync(insn);
                    }
                    StackVal::EnumRef { kind, ordinal }
                } else if m.descriptor.starts_with('[')
                    && short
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
                if let Some(&StackVal::Array(array)) = self.stack.last()
                    && let Some(m) = member(self.pool, insn)
                    && has_short_names(&m)
                {
                    self.statics.insert((m.class_name, m.name), array);
                }
                self.pop_values(insn, 1);
            }
            GETFIELD => {
                let field = member(self.pool, insn);
                if field.is_none() {
                    self.lost_sync(insn);
                }
                self.pop_values(insn, 1);
                self.push(field.map_or(StackVal::Unknown, |m| StackVal::of_type(m.descriptor)));
            }
            PUTFIELD => self.pop_values(insn, 2),
            INVOKESPECIAL => self.invoke_special(insn),
            INVOKEVIRTUAL | INVOKESTATIC | INVOKEINTERFACE => {
                let Some(member) = member(self.pool, insn) else {
                    return self.lost_sync(insn);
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
            ANEWARRAY => {
                self.pop_values(insn, 1);
                self.arrays.push(BTreeMap::new());
                self.push(StackVal::Array(self.arrays.len() - 1));
            }
            NEWARRAY | ARRAYLENGTH | INSTANCEOF => self.op(insn, 1, false),
            MULTIANEWARRAY => {
                let dims = insn.operands.get(2).copied().unwrap_or(0);
                self.op(insn, usize::from(dims), false);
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
            NOP | IINC => {}
            // Unmodelled (jsr/ret, invokedynamic, reserved): stack effect unknown, so the
            // walk is no longer exact.
            _ => self.lost_sync(insn),
        }
    }

    // `new X; dup; <args>; invokespecial X.<init>` is a construction; any other target a call.
    fn invoke_special(&mut self, insn: &Instruction<'_>) {
        let Some(member) = member(self.pool, insn) else {
            return self.lost_sync(insn);
        };
        let is_init = member.name == "<init>";
        if member.descriptor.len() > MAX_DESCRIPTOR_BYTES {
            self.lost_sync(insn);
            self.stack.clear();
            if is_init {
                self.placeholder(member.class_name);
            } else {
                self.push(StackVal::Unknown);
            }
            return;
        }
        // A stream's constructor takes only scalars and enum constants: one that takes an array
        // builds a container or a title wrapper, which has no STN slot.
        let is_container = member.descriptor.contains('[');
        let arg_count = parse_method_arg_count(member.descriptor);
        let Some(receiver_at) = self.stack.len().checked_sub(arg_count + 1) else {
            self.lost_sync(insn);
            self.stack.clear();
            if is_init && !is_container {
                self.placeholder(member.class_name);
            }
            return;
        };
        let mut args = self.stack.split_off(receiver_at + 1);
        if args.len() > MAX_CTOR_ARGS {
            args.truncate(MAX_CTOR_ARGS);
            args.shrink_to_fit();
            self.lost_sync(insn);
        }
        match self.stack.pop() {
            Some(StackVal::NewObj(name)) if is_init && *name == *member.class_name => {
                if is_container {
                    self.title(&args);
                } else if let Some(index) = self.construct(&name, args)
                    && let Some(top) = self.stack.last_mut()
                    && matches!(top, StackVal::NewObj(n) if *n == name)
                {
                    // The `dup` under the arguments is the object just built.
                    *top = StackVal::Built(index);
                }
            }
            // `<clinit>` has no `this`: an `<init>` receiver that is not the matching `new`
            // means the args popped are not this call's.
            _ if is_init => {
                self.lost_sync(insn);
                if !is_container {
                    self.placeholder(member.class_name);
                }
            }
            _ => self.push_return(member.descriptor),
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
    // Skip the leading '('.
    let mut types = descriptor.as_bytes().get(1..).unwrap_or_default();
    let mut count = 0;
    loop {
        match types {
            // An array: its element descriptor follows and is what counts.
            [b'[', rest @ ..] => types = rest,
            // A reference type ends at its ';'.
            [b'L', rest @ ..] => {
                let end = rest.iter().position(|&b| b == b';');
                types = &rest[end.map_or(rest.len(), |at| at + 1)..];
                count += 1;
            }
            [b'B' | b'C' | b'D' | b'F' | b'I' | b'J' | b'S' | b'Z', ..] => {
                types = &types[1..];
                count += 1;
            }
            // The ')' or the end; a malformed descriptor counts up to its fault.
            _ => return count,
        }
    }
}

/// The master enums of a jar, for lookup.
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
            // An enum that keeps no constant in a field of its own type goes by its texts.
            let fields = if m.fields.is_empty() {
                m.values.iter().cloned().zip(0..).collect()
            } else {
                m.fields.clone()
            };
            by_class.insert(m.class_name.clone(), (*kind, fields));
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

    // The kind and ordinal of the constant a `getstatic` names.
    fn resolve(&self, field: &MemberRef<'_>) -> Option<(&'static str, u16)> {
        if !has_short_names(field) {
            return None;
        }
        let (kind, fields) = self.by_class.get(field.class_name)?;
        Some((*kind, *fields.get(field.name)?))
    }

    // The text of a constant.
    fn value(&self, kind: &str, ordinal: u16) -> Option<&str> {
        let values = self.by_kind.get(kind)?;
        values.get(usize::from(ordinal)).map(String::as_str)
    }
}

// ── Constructions → StreamLabels ────────────────────────────────────────────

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
fn states_slots(mut stated: impl Iterator<Item = Option<i32>>) -> bool {
    let mut seen = HashSet::new();
    stated.all(|n| slot_of(n).is_some_and(|n| seen.insert(n)))
}

// `label`, moved to the slot its stream states when its list is numbered by slots.
fn at_slot((mut label, n): (StreamLabel, Option<i32>), stated: bool) -> StreamLabel {
    if stated && let Some(slot) = slot_of(n) {
        label.stream_number = slot;
    }
    label
}

// Reads one list of constructions as streams, numbered in list order.
fn interpret<'c>(
    constructions: impl IntoIterator<Item = &'c Construction>,
    slot_kinds: &HashMap<&str, Option<StreamLabelType>>,
    master: &MasterEnumTable,
) -> Interpreted {
    let mut out = Interpreted::default();
    for c in constructions {
        let f = c.facts();
        let siblings = slot_kinds.get(c.binding_type.as_str()).copied();
        // A CodingType decides the list; without one, the binding type's resolved siblings do.
        let stated = match f.slot {
            // Interactive graphics / video: numbered in neither the audio nor the PG list.
            Some(CodingSlot::NoSlot) => continue,
            Some(CodingSlot::Audio) => Some(StreamLabelType::Audio),
            Some(CodingSlot::Subtitle) => Some(StreamLabelType::Subtitle),
            None => siblings.flatten(),
        };
        let Some(language) = f.language else {
            // A recognisable stream binding still occupies its STN slot and must
            // advance the counter, or renumbering skews every surviving label.
            // A type that builds both lists: `null` for the CodingType says which.
            let both = siblings == Some(None) && f.not_audio();
            // None: not a stream binding (`new StringBuilder` and friends): no slot.
            if let Some(kind) = stated.or(both.then_some(StreamLabelType::Subtitle)) {
                out.taken[kind as usize] += 1;
                // An int that is no slot (0 on an "off" entry) says nothing of the numbering.
                if slot_of(f.index).is_some() {
                    out.stated[kind as usize].push(f.index);
                }
            }
            continue;
        };

        // A binding whose `null` says "not audio" does not take its list from its siblings.
        let stream_type = match f.slot {
            None if f.not_audio() => StreamLabelType::Subtitle,
            _ => stated.unwrap_or(StreamLabelType::Subtitle),
        };
        // An unrecognised CodingType of an audio list keeps its name as the codec hint.
        let codec_hint = (f.coding)
            .filter(|_| stream_type == StreamLabelType::Audio)
            .map(coding_type_to_codec_hint)
            .map(super::label_text)
            .unwrap_or_default();
        // No overflow: all streams are at most MAX_CONSTRUCTIONS, and an array has fewer
        // elements than a `<clinit>` has bytes (JVMS §4.7.3).
        out.taken[stream_type as usize] += 1;

        let name = super::label_text(master.value("Language", language).unwrap_or(""));
        // An unmapped name is not a code: the label keeps it as its name only.
        let (code, variant) = vocab::lang(&name).map_or(("", ""), |l| (l.code, l.variant));
        let label = StreamLabel {
            purpose: f.purpose.map_or(LabelPurpose::Normal, |o| {
                purpose_of(master.value("Purpose", o), o)
            }),
            // No Purpose value states a qualifier: SDH and RNIB are Language values
            // ("English SDH").
            qualifier: vocab::qualifier(&name),
            name,
            codec_hint,
            variant: variant.to_string(),
            ..StreamLabel::slot(stream_type, out.taken[stream_type as usize], code)
        };
        out.stated[stream_type as usize].push(f.index);
        out.labels.push((label, f.index));
    }
    out
}

// What one stored array is when read as a stream list.
enum Listed {
    /// Its labels, at least one and all of one type, by slot.
    Streams(Vec<StreamLabel>),
    /// No element is a labelled stream: some other array.
    Other,
    /// It holds labelled streams of these types (audio, subtitle), but of both or in slots that
    /// are not known. `empty`: an element is missing and no stream can be it, so list order is
    /// no numbering either.
    Unbound { types: [bool; 2], empty: bool },
}

// Per construction, the streams of each type built before it that no array holds: only such a
// one can be an element the walk could not name.
fn loose_before(
    decoded: &Decoded,
    slot_kinds: &HashMap<&str, Option<StreamLabelType>>,
    master: &MasterEnumTable,
) -> Vec<[usize; 2]> {
    let mut held = vec![false; decoded.constructions.len()];
    for &i in decoded.arrays.iter().flatten() {
        if let Some(h) = held.get_mut(i) {
            *h = true;
        }
    }
    let mut before = [0usize; 2];
    let mut out = Vec::with_capacity(held.len());
    for (c, held) in decoded.constructions.iter().zip(held) {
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
    let labels = interpret(items, slot_kinds, master).labels;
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
    let stated = states_slots(labels.iter().map(|&(_, n)| n));
    let missing = |i: usize| i >= streams.len();
    if !stated && array.iter().any(|&i| missing(i)) {
        // A stream built between its neighbours, or ahead of the first, may be the element the
        // walk could not name. With none there the element is empty.
        let built = |i: usize| loose[i][kind as usize];
        // Ahead of the first stream a subtitle list may hold its "off" entry, which takes no slot.
        let (mut from, mut counts) = (0usize, kind == StreamLabelType::Audio);
        let (mut gap, mut empty) = (false, false);
        for &i in array {
            if missing(i) {
                gap = counts;
            } else {
                empty |= gap && built(i) <= from;
                (from, gap, counts) = (built(i), false, true);
            }
        }
        let types = [0, 1].map(|t: usize| t == kind as usize);
        return Listed::Unbound { types, empty };
    }
    let mut labels: Vec<StreamLabel> = labels.into_iter().map(|l| at_slot(l, stated)).collect();
    // Two titles may store one list in different orders.
    labels.sort_by_key(|l| l.stream_number);
    Listed::Streams(labels)
}

// What a label says of its stream.
fn meaning(l: &StreamLabel) -> (&str, &str, LabelPurpose, LabelQualifier) {
    (&l.language, &l.variant, l.purpose, l.qualifier)
}

// Per type, whether either pair has it.
fn either(a: [bool; 2], b: [bool; 2]) -> [bool; 2] {
    [a[0] || b[0], a[1] || b[1]]
}

type Slots = Vec<(StreamLabelType, super::StreamId, String)>;

// The labels of the title wrappers, each bound to its slot of its title's playlist, plus unbound the
// list every title agrees on. Also whether all lists read against a playlist fitted it, one of each
// type at least, and the types the running list may not stand in for.
fn title_labels(
    decoded: &Decoded,
    master: &MasterEnumTable,
    mut slots_of: impl FnMut(u32) -> Option<Slots>,
) -> (Vec<StreamLabel>, bool, [bool; 2]) {
    let streams = &decoded.constructions;
    let kinds = slot_kinds(streams);
    let loose = loose_before(decoded, &kinds, master);
    let tables: Vec<Listed> = decoded
        .arrays
        .iter()
        .map(|a| table_of(a, streams, &kinds, master, &loose))
        .collect();
    let mut sorted: Vec<&TitleTables> = decoded.titles.iter().collect();
    sorted.sort_by_key(|t| t.playlist);

    let mut exact = true;
    // Per type, the lists read, by array: many titles can share one.
    let mut used: [BTreeMap<usize, &[StreamLabel]>; 2] = Default::default();
    let mut unplaced = [false; 2];
    let mut bound: BTreeMap<(usize, String, u16), Option<StreamLabel>> = BTreeMap::new();
    for same in sorted.chunk_by(|a, b| a.playlist == b.playlist) {
        let playlist = same[0].playlist;
        let slots = slots_of(playlist).map(|slots| {
            let (audio, subtitle): (Slots, Slots) = slots
                .into_iter()
                .partition(|s| s.0 == StreamLabelType::Audio);
            [audio, subtitle]
        });
        // Binding an array to the same playlist again changes nothing.
        let mut done: HashSet<usize> = HashSet::new();
        for &id in same.iter().flat_map(|title| &title.arrays) {
            if !done.insert(id) {
                continue;
            }
            let labels = match &tables[id] {
                Listed::Streams(labels) => labels,
                Listed::Unbound { types, empty } => {
                    tracing::debug!(
                        playlist,
                        "deluxe: a title's array is not one stream list; not bound to its playlist"
                    );
                    if *empty {
                        unplaced = either(unplaced, *types);
                        exact = false;
                    }
                    continue;
                }
                Listed::Other => continue,
            };
            let t = labels[0].stream_type as usize;
            used[t].insert(id, labels);
            let Some(slots) = &slots else {
                continue;
            };
            let in_table = |l: &StreamLabel| {
                let index = usize::from(l.stream_number).checked_sub(1)?;
                slots[t].get(index)
            };
            let placed: Option<Vec<_>> = labels.iter().map(in_table).collect();
            let fitting = placed.filter(|placed| {
                let mut pairs = labels.iter().zip(placed);
                let agree = pairs
                    .clone()
                    .any(|(l, s)| super::languages_agree(&l.language, &s.2));
                agree && pairs.all(|(l, s)| super::languages_compatible(&l.language, &s.2))
            });
            let Some(placed) = fitting else {
                exact = false;
                tracing::debug!(
                    playlist,
                    "deluxe: a title's list does not fit its playlist; not bound"
                );
                continue;
            };
            tracing::debug!(playlist, "deluxe: a title's list is bound to its playlist");
            for (label, (_, stream, _)) in labels.iter().zip(placed) {
                // An entry that is no stream.
                if stream.pid == 0 {
                    continue;
                }
                let full = bound.len() >= MAX_CONSTRUCTIONS;
                match bound.entry((t, stream.clip_id.clone(), stream.pid)) {
                    Entry::Vacant(_) if full => exact = false,
                    Entry::Vacant(e) => {
                        e.insert(Some(StreamLabel {
                            stream_id: Some(stream.clone()),
                            ..label.clone()
                        }));
                    }
                    Entry::Occupied(mut e) => {
                        let held = e.get().as_ref();
                        if held.is_some_and(|b| meaning(b) != meaning(label)) {
                            e.insert(None);
                        }
                    }
                }
            }
        }
    }

    // The types a title lists in an array that could not be read, and in no other that could: it
    // did not agree with the rest.
    let mut apart = [false; 2];
    for title in &decoded.titles {
        let (mut read, mut unread) = ([false; 2], [false; 2]);
        for &id in &title.arrays {
            match &tables[id] {
                Listed::Streams(labels) => read[labels[0].stream_type as usize] = true,
                Listed::Unbound { types, .. } => unread = either(unread, *types),
                Listed::Other => {}
            }
        }
        apart = either(apart, [0, 1].map(|t: usize| unread[t] && !read[t]));
    }

    let covered = [0, 1].map(|t: usize| unplaced[t] || !used[t].is_empty());
    let has_bound = [0, 1].map(|t: usize| bound.iter().any(|(k, v)| k.0 == t && v.is_some()));
    let mut out: Vec<StreamLabel> = bound.into_values().flatten().collect();
    for t in [0, 1] {
        let mut lists = used[t].values();
        let Some(first) = lists.next() else {
            continue;
        };
        let unanimous = !apart[t]
            && lists.all(|list| {
                let mut pairs = list.iter().zip(*first);
                list.len() == first.len()
                    && pairs.all(|(a, b)| {
                        a.stream_number == b.stream_number && meaning(a) == meaning(b)
                    })
            });
        if unanimous {
            // Nothing of it was bound: no playlist of this disc has confirmed the list.
            exact &= has_bound[t];
            out.extend(first.iter().cloned());
        } else if !has_bound[t] {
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
        states_slots(of_kind.map(|&(_, n)| n))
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
            let t = l.0.stream_type as usize;
            (!covered[t] && !mixed[t]).then(|| at_slot(l, slots[t]))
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

// Which stream list each binding type enumerates, learned from the constructions that DID
// resolve a language; None for a type that resolved as both kinds.
// A binding that states neither list counts as subtitles only when no sibling states one.
fn slot_kinds(constructions: &[Construction]) -> HashMap<&str, Option<StreamLabelType>> {
    let mut kinds: HashMap<&str, Option<StreamLabelType>> = HashMap::new();
    let mut untyped: Vec<&str> = Vec::new();
    for c in constructions {
        let f = c.facts();
        let kind = match f.slot {
            _ if f.language.is_none() => continue,
            Some(CodingSlot::NoSlot) => continue,
            Some(CodingSlot::Audio) => StreamLabelType::Audio,
            Some(CodingSlot::Subtitle) => StreamLabelType::Subtitle,
            // An unrecognised CodingType name says nothing about the list: not recorded.
            None if f.coding.is_some() => continue,
            None if f.null => StreamLabelType::Subtitle,
            None => {
                untyped.push(&c.binding_type);
                continue;
            }
        };
        kinds
            .entry(&c.binding_type)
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

// The STN list a BD-J `CodingType` stream is numbered in.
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

// The codec an org.bluray.ti.CodingType field names; an unknown one as authored.
fn coding_type_to_codec_hint(field: &str) -> &str {
    match field {
        "DOLBY_LOSSLESS_AUDIO" => "Dolby TrueHD",
        "DTS_HD_AUDIO_XLL" => "DTS-HD Master Audio",
        "LPCM_AUDIO" => "LPCM",
        "DOLBY_AC3_AUDIO" => "Dolby Digital",
        "DOLBY_DIGITAL_PLUS_AUDIO" => "Dolby Digital Plus",
        "DTS_AUDIO" => "DTS",
        "DTS_HD_AUDIO" => "DTS-HD",
        "DTS_HD_AUDIO_EXCEPT_XLL" => "DTS-HD HR",
        "DTS_HD_AUDIO_LBR" => "DTS Express",
        "DRA_AUDIO" | "DRA_EXTENSION_AUDIO" => "DRA",
        _ => field,
    }
}

// What a Purpose constant says: by its text, or without one by the usual order of the enum.
// PiP and Trivia are bonus streams, and what NoForced means is unclear: all Normal.
fn purpose_of(text: Option<&str>, ordinal: u16) -> LabelPurpose {
    const USUAL: [&str; 8] = [
        "Normal",
        "Commentary",
        "PiP",
        "Trivia",
        "Descriptive",
        "Score",
        "NoForced",
        "NoForcedDescriptive",
    ];
    let usual = USUAL.get(usize::from(ordinal)).copied();
    match text.or(usual).unwrap_or("") {
        t if t.eq_ignore_ascii_case("NoForcedDescriptive") => LabelPurpose::Descriptive,
        t => vocab::purpose(t),
    }
}

#[cfg(test)]
#[path = "deluxe_tests.rs"]
mod tests;
