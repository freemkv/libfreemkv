use super::*;
use crate::labels::{Confidence, StreamId};
use crate::test_util::bluray::{build_mpls_items, stored_zip_of};
use crate::test_util::{audio_stream, clip};
use crate::{Codec, DiscTitle, testlog};
use LabelPurpose::{Commentary, Descriptive, Normal, Score};
use StreamLabelType::{Audio, Subtitle};
use udf::Fault;
use udf::fixture::{FaultyDisc, MemDisc, PART_START, dir, file, file_with, mount};

// ── Class files ─────────────────────────────────────────────────────────────

const LANG: &str = "Lcom/bydeluxe/Lang;";
const CODING: &str = "Lorg/bluray/ti/CodingType;";
const SLOT: &str = "com/bydeluxe/Slot";
const SLOTS: &str = "[Lcom/bydeluxe/Slot;";
const AC3: Arg = Arg::Coding("DOLBY_AC3_AUDIO");

const LANGUAGES: [&str; 4] = ["English", "French", "Spanish", "Dutch"];
const PURPOSES: [&str; 8] = [
    "Normal",
    "Commentary",
    "PiP",
    "Trivia",
    "Descriptive",
    "Score",
    "NoForced",
    "NoForcedDescriptive",
];

// What one constructor argument is, and so the type of its parameter.
#[derive(Clone, Copy)]
enum Arg {
    Int(u16),
    /// A constant of the enum `com/bydeluxe/<.0>`.
    Const(&'static str, &'static str),
    Coding(&'static str),
    /// `null` for a parameter of this type.
    Null(&'static str),
    /// A local, which the walk cannot read, for a parameter of this type.
    Local(&'static str),
    /// The array `title_class` stores in this static field of the binding class.
    Table(&'static str),
}

fn lang(field: &'static str) -> Arg {
    Arg::Const("Lang", field)
}

// A class under construction: its constant pool, encoded, and the bytecode of its `<clinit>`.
#[derive(Clone)]
struct Asm {
    pool: Vec<Vec<u8>>,
    code: Vec<u8>,
    max_stack: u16,
}

impl Asm {
    fn new() -> Self {
        let mut a = Asm {
            pool: Vec::new(),
            code: Vec::new(),
            max_stack: 16,
        };
        // At 1, 2 and 3, as `bytes` names them.
        for s in ["<clinit>", "()V", "Code"] {
            a.utf8(s);
        }
        a
    }

    // The index of a constant pool entry, added unless it is there.
    fn entry(&mut self, tag: u8, body: &[u8]) -> [u8; 2] {
        let entry = [&[tag][..], body].concat();
        let at = self.pool.iter().position(|e| *e == entry);
        let at = at.unwrap_or(self.pool.len());
        if at == self.pool.len() {
            self.pool.push(entry);
        }
        (at as u16 + 1).to_be_bytes()
    }

    fn utf8(&mut self, s: &str) -> [u8; 2] {
        let len = (s.len() as u16).to_be_bytes();
        self.entry(1, &[&len[..], s.as_bytes()].concat())
    }

    fn class(&mut self, name: &str) -> [u8; 2] {
        let name = self.utf8(name);
        self.entry(7, &name)
    }

    fn op(&mut self, code: &[u8]) -> &mut Self {
        self.code.extend_from_slice(code);
        self
    }

    fn ldc(&mut self, text: &str) -> &mut Self {
        let text = self.utf8(text);
        let [hi, lo] = self.entry(8, &text);
        self.op(&[LDC_W, hi, lo])
    }

    // `opcode` with a class as its operand.
    fn on_class(&mut self, opcode: u8, name: &str) -> &mut Self {
        let [hi, lo] = self.class(name);
        self.op(&[opcode, hi, lo])
    }

    // `opcode` with a field or a method as its operand.
    fn member(&mut self, opcode: u8, class: &str, name: &str, descriptor: &str) -> &mut Self {
        let class = self.class(class);
        let named = [self.utf8(name), self.utf8(descriptor)].concat();
        let named = self.entry(12, &named);
        let tag = if matches!(opcode, GETSTATIC | PUTSTATIC) {
            9
        } else {
            10
        };
        let [hi, lo] = self.entry(tag, &[class, named].concat());
        self.op(&[opcode, hi, lo])
    }

    fn init(&mut self, class: &str, descriptor: &str) -> &mut Self {
        self.member(INVOKESPECIAL, class, "<init>", descriptor)
    }

    // Pushes `arg`; its type.
    fn push(&mut self, arg: Arg) -> String {
        match arg {
            Arg::Int(n) => {
                let [hi, lo] = n.to_be_bytes();
                self.op(&[SIPUSH, hi, lo]);
                "I".into()
            }
            Arg::Const(name, field) => {
                let class = format!("com/bydeluxe/{name}");
                let ty = format!("L{class};");
                self.member(GETSTATIC, &class, field, &ty);
                ty
            }
            Arg::Coding(field) => {
                self.member(GETSTATIC, BD_CODING_TYPE_CLASS, field, CODING);
                CODING.into()
            }
            Arg::Null(ty) => {
                self.op(&[ACONST_NULL]);
                ty.into()
            }
            Arg::Local(ty) => {
                self.op(&[ALOAD, 0]);
                ty.into()
            }
            Arg::Table(field) => {
                self.member(GETSTATIC, "com/bydeluxe/Bind", field, SLOTS);
                SLOTS.into()
            }
        }
    }

    // `new class(args)`, left on the stack.
    fn construct(&mut self, class: &str, args: &[Arg]) -> &mut Self {
        self.on_class(NEW, class).op(&[DUP]);
        let types: String = args.iter().map(|&arg| self.push(arg)).collect();
        self.init(class, &format!("({types})V"))
    }

    // The class file of this class, called `name`.
    fn bytes(&self, name: &str) -> Vec<u8> {
        let mut a = self.clone();
        let this = a.class(name);
        let mut out = vec![0xCA, 0xFE, 0xBA, 0xBE, 0, 0, 0, 52];
        out.extend((a.pool.len() as u16 + 1).to_be_bytes());
        out.extend(a.pool.concat());
        out.extend([0, 0]);
        out.extend(this);
        // No super class, interface or field; one method, `<clinit>`, with one `Code`.
        out.extend([0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 1, 0, 2, 0, 1, 0, 3]);
        out.extend((a.code.len() as u32 + 8).to_be_bytes());
        out.extend(a.max_stack.to_be_bytes());
        out.extend([0, 0]);
        out.extend((a.code.len() as u32).to_be_bytes());
        out.extend(a.code);
        out.extend([0, 0]);
        out
    }

    fn parsed(&self, name: &str) -> ClassFile {
        ClassFile::parse(&self.bytes(name)).expect("the built class parses")
    }
}

// A class that loads `count` strings: those of `first`, then fillers.
fn enum_class(first: &[&str], count: usize) -> Asm {
    let mut a = Asm::new();
    for i in 0..count {
        match first.get(i) {
            Some(text) => a.ldc(text),
            None => a.ldc(&format!("L{i}")),
        };
    }
    a
}

// A class that reads each of `constants`.
fn reads(constants: &[Arg]) -> Asm {
    let mut a = Asm::new();
    for &constant in constants {
        a.push(constant);
        a.op(&[POP]);
    }
    a
}

// A class that builds one object per list of arguments, in no array.
fn builds(class: &str, objects: impl IntoIterator<Item = Vec<Arg>>) -> Asm {
    let mut a = Asm::new();
    for args in objects {
        a.construct(class, &args).op(&[POP]);
    }
    a
}

type Jar = Vec<(String, Vec<u8>)>;

// The classes as `com/bydeluxe/<name>.class`.
fn jar_of(classes: &[(&str, &Asm)]) -> Jar {
    let named = classes.iter().map(|(name, class)| {
        let name = format!("com/bydeluxe/{name}");
        (format!("{name}.class"), class.bytes(&name))
    });
    named.collect()
}

fn open_jar(entries: &Jar) -> jar::DiscJar<'static> {
    let bytes = std::io::Cursor::new(stored_zip_of(entries));
    jar::DiscJar::new(Box::new(bytes)).expect("valid zip")
}

fn enums_of(entries: &Jar) -> Vec<(&'static str, MasterEnum)> {
    let mut budget = u64::MAX;
    identify_master_enums(&mut open_jar(entries), &mut budget).0
}

// An enum that goes by its texts.
fn enum_of(class_name: &str, values: &[&str]) -> MasterEnum {
    MasterEnum {
        class_name: class_name.into(),
        values: values.iter().map(|v| v.to_string()).collect(),
        fields: HashMap::new(),
    }
}

// The Language enum and, unless it has no texts, the Purpose enum.
fn table(languages: &[&str], purposes: &[&str]) -> MasterEnumTable {
    let mut enums = vec![("Language", enum_of("com/bydeluxe/Lang", languages))];
    if !purposes.is_empty() {
        enums.push(("Purpose", enum_of("com/bydeluxe/Purpose", purposes)));
    }
    MasterEnumTable::from(&enums)
}

fn languages() -> MasterEnumTable {
    table(&LANGUAGES, &[])
}

// ── The master enums ────────────────────────────────────────────────────────

#[test]
fn an_enum_is_told_by_its_first_strings_and_their_count() {
    let cases: [(&str, &[&str], usize, usize); 5] = [
        ("Language", &LANGUAGES, 62, 78),
        ("Purpose", &PURPOSES[..4], 4, 12),
        ("VideoFormat", &["HD", "HDR10 Plus", "HD Dolby"], 3, 11),
        ("Region", &["USA_D1", "LIC1", "LIC2", "LIC3"], 18, 26),
        ("Studio", &["Disney", "Marvel", "Pixar"], 3, 10),
    ];
    for (kind, first, fewest, most) in cases {
        let found = |first: &[&str], count| -> Vec<&str> {
            let enums = enums_of(&jar_of(&[("X", &enum_class(first, count))]));
            enums.iter().map(|(kind, _)| *kind).collect()
        };
        for count in [fewest, most] {
            assert_eq!(found(first, count), [kind], "{count}");
        }
        for count in [fewest - 1, most + 1, 100] {
            assert!(found(first, count).is_empty(), "{kind} {count}");
        }
        let lower: Vec<String> = first.iter().map(|s| s.to_lowercase()).collect();
        let lower: Vec<&str> = lower.iter().map(String::as_str).collect();
        assert!(found(&lower, most).is_empty(), "{kind} in lower case");
        // Every one of the first strings counts.
        let mut other = first.to_vec();
        other[first.len() - 1] = "German";
        assert!(found(&other, most).is_empty(), "{kind} with another text");
    }
}

// A binding class names an enum by its internal name, whatever its jar entry is called.
#[test]
fn an_enum_keeps_its_internal_name_and_its_texts() {
    let class = enum_class(&PURPOSES, 8).bytes("GoodPurpose");
    let enums = enums_of(&vec![("com/bydeluxe/Good.class".into(), class)]);
    assert_eq!(enums.len(), 1);
    assert_eq!(enums[0].1.class_name, "GoodPurpose");
    assert_eq!(enums[0].1.values, PURPOSES);
}

// The same jar must give the same enum every time, in whatever order it stores its classes.
#[test]
fn of_several_fitting_enums_an_exact_one_wins_then_the_first_name() {
    let [exact, two_over, three_over] = [8, 10, 11].map(|n| enum_class(&PURPOSES, n));
    let winner = |classes: &[(&str, &Asm)]| enums_of(&jar_of(classes)).remove(0).1.class_name;
    let (a, b) = (("Alpha", &two_over), ("Beta", &three_over));
    assert_eq!(winner(&[a, b]), "com/bydeluxe/Alpha");
    assert_eq!(winner(&[b, a]), "com/bydeluxe/Alpha");
    assert_eq!(winner(&[a, b, ("Zeta", &exact)]), "com/bydeluxe/Zeta");
}

// Every `ldc` of a crafted class can name one string of 64 KiB.
#[test]
fn a_huge_enum_text_is_cut() {
    let huge = "x ".repeat(32_000) + "commentary";
    let mut texts: [&str; 8] = PURPOSES;
    texts[4] = &huge;
    let enums = enums_of(&jar_of(&[("Purpose", &enum_class(&texts, 8))]));
    let master = MasterEnumTable::from(&enums);
    assert!(master.value("Purpose", 4).is_some_and(|t| t.len() <= 256));
    let labels = read_as(&[made("Slot", &[l(0), p(4)])], &master);
    assert_eq!(labels[0].purpose, Normal);
    // Nor does a label show more of a Language text.
    let labels = read_as(&[made("Slot", &[l(0)])], &table(&[&huge], &[]));
    assert!(labels[0].name.len() <= 256, "{}", labels[0].name.len());
}

#[test]
fn a_field_goes_by_the_constant_it_holds() {
    let name = "com/bydeluxe/Lang";
    let mut a = Asm::new();
    // `static Lang current = null;` holds none, and `count` is no constant.
    a.op(&[ACONST_NULL])
        .member(PUTSTATIC, name, "current", LANG);
    a.ldc("English").member(PUTSTATIC, name, "f0", LANG);
    a.op(&[ICONST_0]).member(PUTSTATIC, name, "count", "I");
    for (from, to) in [("f0", "DEFAULT"), ("DEFAULT", "ALSO")] {
        a.member(GETSTATIC, name, from, LANG);
        a.member(PUTSTATIC, name, to, LANG);
    }
    // No reference to an over-long name resolves, but it takes its ordinal.
    a.ldc("French")
        .member(PUTSTATIC, name, &"f".repeat(300), LANG);
    a.ldc("Spanish").member(PUTSTATIC, name, "f2", LANG);
    let want = [("f0", 0), ("DEFAULT", 0), ("ALSO", 0), ("", 1), ("f2", 2)];
    assert_eq!(fields_of(&a, name), fields(&want));
    // A class with an over-long name has none: nothing could name its fields.
    let long = "L".repeat(300);
    let mut a = Asm::new();
    a.ldc("English")
        .member(PUTSTATIC, &long, "f0", &format!("L{long};"));
    assert_eq!(fields_of(&a, &long), fields(&[]));
}

fn fields_of(a: &Asm, name: &str) -> HashMap<String, u16> {
    clinit_enum_fields(&a.parsed(name))
}

fn fields(want: &[(&str, u16)]) -> HashMap<String, u16> {
    want.iter().map(|&(f, n)| (f.to_string(), n)).collect()
}

// `dup; putstatic; putstatic`: the second field holds the constant too, as does each of a chain.
#[test]
fn a_constant_duplicated_into_several_fields_takes_one_ordinal() {
    let name = "com/bydeluxe/Lang";
    let mut a = Asm::new();
    a.ldc("English").op(&[DUP]);
    a.member(PUTSTATIC, name, "f0", LANG);
    a.member(PUTSTATIC, name, "FIRST", LANG);
    a.ldc("French").op(&[DUP]);
    a.member(PUTSTATIC, name, "f1", LANG).op(&[DUP]);
    a.member(PUTSTATIC, name, "SECOND", LANG);
    a.member(PUTSTATIC, name, "ALSO", LANG);
    a.ldc("Spanish").member(PUTSTATIC, name, "f2", LANG);
    let want = [
        ("f0", 0),
        ("FIRST", 0),
        ("f1", 1),
        ("SECOND", 1),
        ("ALSO", 1),
        ("f2", 2),
    ];
    assert_eq!(fields_of(&a, name), fields(&want));
}

// A class has one `<clinit>`: a crafted second one is not read.
#[test]
fn only_the_first_clinit_is_read() {
    let a = enum_class(&["a", "b"], 2);
    let mut class = a.parsed("E");
    class.methods.extend(a.parsed("E").methods);
    assert_eq!(clinit_strings(&class), ["a", "b"]);
}

// ── The binding classes ─────────────────────────────────────────────────────

// The binding classes among `classes`, where `Lang` and `Purpose` are master enums.
fn bindings(classes: &[(&str, &Asm)]) -> Vec<String> {
    let mut budget = u64::MAX;
    let mut jar = open_jar(&jar_of(classes));
    let sweep = jar::ClassSweep::record(&mut jar, &mut budget, |_, _| {});
    let found = find_binding_classes(&sweep, &table(&LANGUAGES, &PURPOSES), &mut budget);
    let short = |n: &String| n.replace("com/bydeluxe/", "").replace(".class", "");
    found.iter().map(short).collect()
}

#[test]
fn the_classes_that_read_the_most_enum_constants_are_kept() {
    let n = |count: usize| reads(&vec![lang("English"); count]);
    // Those with at least 40% of the top count, the most first. `Other` is no master enum.
    let classes = [
        ("C", &n(10)),
        ("B", &n(45)),
        ("A", &n(100)),
        ("F", &n(40)),
        ("E", &n(39)),
        ("O", &reads(&[Arg::Const("Other", "X"); 200])),
    ];
    assert_eq!(bindings(&classes), ["A", "B", "F"]);
    // At least four constants, and at most four classes.
    assert_eq!(bindings(&[("A", &n(4))]), ["A"]);
    assert!(bindings(&[("A", &n(3))]).is_empty());
    let same = n(5);
    assert_eq!(
        bindings(&["A", "B", "C", "D", "E"].map(|c| (c, &same))),
        ["A", "B", "C", "D"]
    );
    // An enum reads its own constants into `$VALUES`: that sets no bar.
    let classes = [("Lang", &n(70)), ("Audio", &n(6)), ("Subs", &n(8))];
    assert_eq!(bindings(&classes), ["Subs", "Audio"]);
}

#[test]
fn a_small_list_of_the_other_type_is_kept() {
    let (english, normal) = (lang("English"), Arg::Const("Purpose", "Normal"));
    let graphics = Arg::Coding("PRESENTATION_GRAPHICS");
    let menu = reads(&[english; 10]);

    let few_audio = reads(&[&[english; 10][..], &[AC3]].concat());
    let subtitles = reads(&[english; 40]);
    let classes = [("Subs", &subtitles), ("Audio", &few_audio)];
    assert_eq!(bindings(&classes), ["Subs", "Audio"]);
    let subtitles = reads(&[&[english; 40][..], &[graphics]].concat());
    let classes = [("Subs", &subtitles), ("Audio", &few_audio)];
    assert_eq!(bindings(&classes), ["Subs", "Audio"]);

    let audio = reads(&[english, normal, AC3].repeat(15));
    let few_subtitles = reads(&[english, normal].repeat(3));
    let classes = [("Audio", &audio), ("Subs", &few_subtitles)];
    assert_eq!(bindings(&classes), ["Audio", "Subs"]);
    // The class known to list subtitles goes before a larger one.
    let few_subtitles = reads(&[&[english, normal].repeat(3)[..], &[graphics]].concat());
    let classes = [("Audio", &audio), ("Menu", &menu), ("Subs", &few_subtitles)];
    assert_eq!(bindings(&classes), ["Audio", "Subs"]);
}

// The sweeps of one parse share one inflate budget.
#[test]
fn a_replayed_sweep_is_charged() {
    let jar = jar_of(&[("Bind", &reads(&[lang("English"); 5]))]);
    let len = jar[0].1.len() as u64;
    for (start, want) in [(len, 0), (2 * len, 1)] {
        let mut budget = start;
        let (_, sweep) = identify_master_enums(&mut open_jar(&jar), &mut budget);
        assert_eq!(budget, start - len);
        let found = find_binding_classes(&sweep, &languages(), &mut budget);
        assert_eq!(found.len(), want, "{start}");
    }
}

#[test]
fn a_constructor_descriptor_is_read_once_per_class() {
    let mut a = Asm::new();
    a.init("X", "(LA;LB;)V");
    a.code = a.code.repeat(1000);
    for _ in 0..4 {
        a.push(lang("English"));
    }
    DESCRIPTORS_READ.set(0);
    assert_eq!(bindings(&[("Bind", &a)]), ["Bind"]);
    assert_eq!(DESCRIPTORS_READ.get(), 1);
}

// A class name too long to resolve names no Language class here either.
#[test]
fn an_over_long_language_class_lists_no_subtitles() {
    for (len, want) in [(20, true), (300, false)] {
        let class = "L".repeat(len);
        let ty = format!("L{class};");
        let mut a = Asm::new();
        a.on_class(NEW, SLOT).op(&[DUP, ACONST_NULL]);
        a.member(GETSTATIC, &class, "a", &ty);
        a.init(SLOT, &format!("({CODING}{ty})V"));
        let master = MasterEnumTable::from(&[("Language", enum_of(&class, &[]))]);
        assert_eq!(lists(&a.parsed("Subs"), &master).subtitles, want, "{len}");
    }
}

fn subtitle_numbers(r: &ParseResult) -> Vec<u16> {
    let subtitles = r.labels.iter().filter(|l| l.stream_type == Subtitle);
    subtitles.map(|l| l.stream_number).collect()
}

// Beside a class with many audio streams, a class with few subtitles is read if it is known to
// list them, or if nothing speaks against it.
#[test]
fn a_subtitle_class_is_read_beside_a_large_audio_class() {
    let audio = |n| vec![Arg::Int(n), lang("English"), AC3];
    let four = |coding: Option<Arg>| {
        let slots = (1u16..).zip(LANGUAGES);
        let args = slots.map(move |(n, l)| [Some(Arg::Int(n)), Some(lang(l)), coding]);
        builds(
            "com/bydeluxe/Sub",
            args.map(|a| a.into_iter().flatten().collect()),
        )
    };
    // It also builds an object of an enum constant, as a guess must not overlook.
    let mut screen = builds(SLOT, (1..=12).map(audio));
    screen.construct("com/bydeluxe/Screen", &[Arg::Const("Video", "HD")]);
    // It lists its own subtitles with a null CodingType.
    let own = (1u16..).zip(["English", "French", "Spanish"]);
    let own = own.map(|(n, l)| vec![Arg::Int(n), lang(l), Arg::Null(CODING)]);
    let both = builds(SLOT, (1..=12).map(audio).chain(own));
    // An "off" entry passes two nulls: that is no subtitle.
    let off = vec![Arg::Int(0), Arg::Null(LANG), Arg::Null(CODING)];
    let with_off = builds(SLOT, [off].into_iter().chain((1..=13).map(audio)));

    let (untyped, null) = (four(None), four(Some(Arg::Null(CODING))));
    let unreadable = four(Some(Arg::Local(CODING)));
    let cases: [(&str, &Asm, &Asm, &[u16]); 5] = [
        (
            "an enum object hides no list",
            &screen,
            &untyped,
            &[1, 2, 3, 4],
        ),
        ("a null CodingType", &screen, &null, &[1, 2, 3, 4]),
        ("only a guess", &screen, &unreadable, &[]),
        ("no other is needed", &both, &untyped, &[1, 2, 3]),
        ("an off entry", &with_off, &untyped, &[1, 2, 3, 4]),
    ];
    for (what, bind, subs, want) in cases {
        let jar = jar_of(&[
            ("Lang", &enum_class(&LANGUAGES, 70)),
            ("Bind", bind),
            ("Subs", subs),
            ("Video", &enum_class(&["HD", "HDR10 Plus", "HD Dolby"], 7)),
        ]);
        let r = read(&[&jar], &[]).expect("labels");
        assert_eq!(subtitle_numbers(&r), want, "{what}");
    }
}

// ── The symbolic walk ───────────────────────────────────────────────────────

fn decode(a: &Asm, master: &MasterEnumTable) -> Decoded {
    decode_binding_class(&a.parsed("Bind"), master, Decoded::default())
}

fn shown(values: &[StackVal]) -> Vec<String> {
    let show = |v: &StackVal| match v {
        StackVal::Int(n) => n.to_string(),
        StackVal::EnumRef { kind, ordinal } => format!("{kind} {ordinal}"),
        StackVal::CodingType(name) => name.to_string(),
        StackVal::NewObj(class) => format!("new {class}"),
        StackVal::Built(_) => "built".into(),
        StackVal::Array(_) => "array".into(),
        StackVal::Unknown => "?".into(),
        StackVal::Null => "null".into(),
        StackVal::Wide => "W".into(),
    };
    values.iter().map(show).collect()
}

// The symbolic stack at the end of the code.
fn stack_after(a: &Asm) -> Vec<String> {
    let (class, master) = (a.parsed("Bind"), languages());
    let code = clinit(&class).expect("a <clinit>");
    let pool = &class.constant_pool;
    let mut decoder = BindingDecoder::new(pool, &master, code.max_stack, Decoded::default());
    decoder.run(&code);
    shown(&decoder.stack)
}

#[test]
fn a_descriptor_counts_its_arguments() {
    for (descriptor, want) in [
        ("()V", 0),
        ("(I)V", 1),
        ("(IIII)V", 4),
        // A long or double is one value.
        ("(JD)V", 2),
        ("(BCDFIJSZ)V", 8),
        ("(Ljava/lang/String;)V", 1),
        ("(ILjava/lang/String;LFoo;)V", 3),
        ("([I)V", 1),
        ("([[Ljava/lang/Object;)V", 1),
        ("(I[Ljava/lang/String;Ljava/util/List;)V", 3),
        // Malformed: up to the fault.
        ("(Ifoo)V", 1),
    ] {
        assert_eq!(parse_method_arg_count(descriptor), want, "{descriptor}");
    }
}

// JVMS §6.5: what each opcode leaves on the stack.
#[test]
fn the_stack_follows_the_opcodes() {
    // iconst_1 to iconst_4, lconst_0 and dconst_0.
    let (c1, c2, c3, c4, l0, d0) = (0x04, 0x05, 0x06, 0x07, 0x09, 0x0E);
    let cases: &[(&[u8], &[&str])] = &[
        // dup, dup_x1, dup_x2, dup2, dup2_x1, dup2_x2 and swap, for every mix of words.
        (&[c1, 0x59], &["1", "1"]),
        (&[c1, c2, 0x5A], &["2", "1", "2"]),
        (&[c1, c2, c3, 0x5B], &["3", "1", "2", "3"]),
        (&[l0, c1, 0x5B], &["1", "W", "1"]),
        (&[c1, c2, 0x5C], &["1", "2", "1", "2"]),
        (&[l0, 0x5C], &["W", "W"]),
        (&[c1, c2, c3, 0x5D], &["2", "3", "1", "2", "3"]),
        (&[c1, l0, 0x5D], &["W", "1", "W"]),
        (&[c1, c2, c3, c4, 0x5E], &["3", "4", "1", "2", "3", "4"]),
        (&[c1, c2, l0, 0x5E], &["W", "1", "2", "W"]),
        (&[l0, c1, c2, 0x5E], &["1", "2", "W", "1", "2"]),
        (&[l0, l0, 0x5E], &["W", "W", "W"]),
        (&[c1, c2, 0x5F], &["2", "1"]),
        // pop2 takes one long or double, or two other values.
        (&[c1, l0, POP2], &["1"]),
        (&[c1, d0, POP2], &["1"]),
        (&[c1, LDC2_W, 0, 1, POP2], &["1"]),
        (&[c1, c2, c3, POP2], &["1"]),
        // Local loads push, stores pop, wide forms too.
        (&[0x1A, 0x15, 3, 0x2A, 0x19, 3], &["?", "?", "?", "?"]),
        (&[0x1E, 0x16, 3, 0x26, 0x18, 3], &["W", "W", "W", "W"]),
        (&[c1, c2, 0x3B, 0x36, 1], &[]),
        (&[c1, l0, 0x3F], &["1"]),
        (&[0xC4, 0x16, 0, 3, 0xC4, 0x15, 0, 4], &["W", "?"]),
        // Array loads pop the array and the index.
        (&[c1, c2, 0x2F], &["W"]),
        (&[c1, c2, 0x2E], &["?"]),
        // Arithmetic, conversions, compares, iinc.
        (&[c1, c2, 0x60], &["?"]),
        (&[l0, 0x0A, 0x61], &["W"]),
        (&[d0, d0, 0x6F], &["W"]),
        (&[l0, c1, 0x79], &["W"]),
        (&[c3, 0x74], &["?"]),
        (&[c1, 0x85], &["W"]),
        (&[l0, 0x88], &["?"]),
        (&[l0, 0x0A, 0x94], &["?"]),
        (&[c1, 0x84, 0, 1], &["1"]),
        // ifeq, if_icmpeq, ifnull, arraylength.
        (&[c1, c2, 0x99, 0, 3], &["1"]),
        (&[c1, c2, 0x9F, 0, 3], &[]),
        (&[c1, ACONST_NULL, 0xC6, 0, 3], &["1"]),
        (&[c1, ACONST_NULL, 0xBE], &["1", "?"]),
    ];
    for (code, want) in cases {
        assert_eq!(stack_after(Asm::new().op(code)), *want, "{code:02x?}");
    }
}

#[test]
fn a_call_pops_its_arguments_and_pushes_its_result() {
    let cases: [(u8, &str, usize, &[&str]); 6] = [
        // The receiver goes too, but invokestatic has none.
        (INVOKEVIRTUAL, "(I)V", 2, &[]),
        (INVOKEINTERFACE, "(I)V", 2, &[]),
        (INVOKESTATIC, "(II)V", 2, &[]),
        (INVOKESTATIC, "(I)V", 2, &["0"]),
        (INVOKESTATIC, "()J", 1, &["0", "W"]),
        // Too few values on the stack.
        (INVOKESTATIC, "(II)V", 1, &[]),
    ];
    for (opcode, descriptor, pushes, want) in cases {
        let mut a = Asm::new();
        a.op(&[ICONST_0, ICONST_0 + 1][..pushes]);
        a.member(opcode, "AnyClass", "m", descriptor);
        if opcode == INVOKEINTERFACE {
            a.op(&[2, 0]);
        }
        assert_eq!(stack_after(&a), want, "{opcode:#x} {descriptor}");
    }
}

#[test]
fn an_int_argument_keeps_its_value() {
    let mut base = Asm::new();
    let [_, constant] = base.entry(3, &12345i32.to_be_bytes());
    let cases: [(&[u8], i32); 11] = [
        (&[ICONST_M1], -1),
        (&[ICONST_0], 0),
        (&[ICONST_0 + 1], 1),
        (&[ICONST_0 + 2], 2),
        (&[ICONST_0 + 3], 3),
        (&[ICONST_0 + 4], 4),
        (&[ICONST_5], 5),
        (&[BIPUSH, 0x9C], -100),
        (&[SIPUSH, 0x12, 0x34], 0x1234),
        (&[LDC, constant], 12345),
        // A store and a dropped long local between the constant and the call.
        (&[BIPUSH, 7, ICONST_0, 0x3B, 0x1F, POP2], 7),
    ];
    for (push, want) in cases {
        let mut a = base.clone();
        a.on_class(NEW, SLOT).op(&[DUP]).op(push).init(SLOT, "(I)V");
        let d = decode(&a, &languages());
        assert_eq!(d.constructions.len(), 1, "{push:02x?}");
        let args = shown(&d.constructions[0].args);
        assert_eq!(args, [want.to_string()], "{push:02x?}");
        assert_eq!(d.drift, 0, "{push:02x?}");
    }
}

#[test]
fn a_construction_keeps_its_class_and_its_arguments() {
    let other = Arg::Const("Other", "X");
    let args = [lang("French"), other, Arg::Null(CODING), AC3];
    let d = decode(Asm::new().construct("AudioSlot", &args), &languages());
    assert_eq!(d.constructions.len(), 1);
    assert_eq!(d.constructions[0].binding_type, "AudioSlot");
    let want = ["Language 1", "?", "null", "DOLBY_AC3_AUDIO"];
    assert_eq!(shown(&d.constructions[0].args), want);
    assert_eq!(d.drift, 0);
}

#[test]
fn a_constructor_keeps_at_most_255_arguments() {
    let mut a = Asm::new();
    a.max_stack = 302;
    a.on_class(NEW, SLOT).op(&[DUP]).op(&[ICONST_0; 300]);
    a.init(SLOT, &format!("({})V", "I".repeat(300)));
    let d = decode(&a, &languages());
    assert_eq!(d.constructions.len(), 1);
    assert_eq!(d.constructions[0].args.len(), 255);
    assert_eq!(d.drift, 1);
}

// JVMS §4.7.3: the stack never goes past the declared max_stack.
#[test]
fn the_stack_is_bounded_by_max_stack() {
    let mut a = Asm::new();
    a.max_stack = 4;
    assert_eq!(stack_after(a.op(&[ICONST_0; 60_000])).len(), 4);
}

#[test]
fn over_long_names_are_not_copied_to_the_stack() {
    let mut a = Asm::new();
    a.max_stack = 64;
    a.on_class(NEW, &"a".repeat(65_535));
    a.member(GETSTATIC, BD_CODING_TYPE_CLASS, &"b".repeat(65_535), CODING);
    a.code = a.code.repeat(32);
    assert_eq!(stack_after(&a), ["new ", "?"].repeat(32));
}

#[test]
fn what_the_walk_cannot_follow_is_drift() {
    let of = |field: &'static str| reads(&[lang(field)]);
    let code = |code: &[u8]| Asm::new().op(code).clone();
    // Two fields and one text.
    let mut enum_ = enum_of("com/bydeluxe/Lang", &["English"]);
    enum_.fields = HashMap::from([("a".into(), 0), ("b".into(), 1)]);
    let master = MasterEnumTable::from(&[("Language", enum_)]);
    for (what, a, want) in [
        ("a constant", of("a"), 0),
        ("a constant without a text", of("b"), 1),
        ("a field that holds none", of("c"), 1),
        ("an opcode cut short", code(&[NOP, LDC]), 1),
        ("an opcode that is not modelled", code(&[0xA8, 0, 3]), 1),
    ] {
        assert_eq!(decode(&a, &master).drift, want, "{what}");
    }
}

// The operands of such an `<init>` are lost, but not the slot its stream takes.
#[test]
fn an_init_without_its_own_new_keeps_its_slot() {
    let descriptor = format!("({LANG})V");
    for before in [&[][..], &[ICONST_0, ICONST_0]] {
        let d = decode(Asm::new().op(before).init(SLOT, &descriptor), &languages());
        assert_eq!(d.constructions.len(), 1);
        assert!(d.constructions[0].args.is_empty());
        assert_eq!(d.drift, 1);
    }

    let mut a = builds(SLOT, [vec![lang("English")]]);
    a.on_class(NEW, SLOT).op(&[DUP]).on_class(NEW, "Other");
    a.push(lang("English"));
    a.init(SLOT, &descriptor).op(&[POP, POP]);
    a.construct(SLOT, &[lang("French")]);
    let labels = read_as(&decode(&a, &languages()).constructions, &languages());
    let got: Vec<_> = labels
        .iter()
        .map(|l| (l.language.as_str(), l.stream_number))
        .collect();
    assert_eq!(got, [("eng", 1), ("fra", 3)]);
}

// Only `invokespecial` builds an object: any other call of an `<init>` takes no stream slot.
#[test]
fn only_invokespecial_keeps_a_slot_for_an_oversized_constructor() {
    let descriptor = format!("({})V", "I".repeat(MAX_DESCRIPTOR_BYTES));
    for (opcode, want) in [(INVOKESPECIAL, 1), (INVOKEVIRTUAL, 0), (INVOKESTATIC, 0)] {
        let mut a = Asm::new();
        a.member(opcode, "AudioSlot", "<init>", &descriptor);
        let d = decode(&a, &languages());
        assert_eq!(d.constructions.len(), want, "opcode {opcode:#x}");
        assert_eq!(d.drift, 1, "opcode {opcode:#x}");
    }
}

// An object that takes many arrays but names no playlist is no title: nothing was cut.
#[test]
fn only_a_title_with_too_many_arrays_is_cut() {
    let (class, master) = (Asm::new().parsed("Bind"), languages());
    let mut decoder = BindingDecoder::new(&class.constant_pool, &master, 4, Decoded::default());
    let mut args: Vec<StackVal> = (0..=MAX_TITLE_ARRAYS).map(StackVal::Array).collect();
    decoder.title(&args);
    assert!(!decoder.out.cut);
    args.push(StackVal::Int(800));
    decoder.title(&args);
    assert!(decoder.out.cut);
}

// ── Constructions → labels ──────────────────────────────────────────────────

fn made(class: &str, args: &[StackVal]) -> Construction {
    Construction {
        binding_type: class.into(),
        args: args.to_vec(),
    }
}

// A Language, a Purpose and a CodingType constant.
fn l(ordinal: u16) -> StackVal {
    let kind = "Language";
    StackVal::EnumRef { kind, ordinal }
}

fn p(ordinal: u16) -> StackVal {
    let kind = "Purpose";
    StackVal::EnumRef { kind, ordinal }
}

fn c(name: &str) -> StackVal {
    StackVal::CodingType(name.into())
}

fn read_as(streams: &[Construction], master: &MasterEnumTable) -> Vec<StreamLabel> {
    let labels = interpret(streams, &slot_kinds(streams), master).labels;
    labels.into_iter().map(|(label, _)| label).collect()
}

// A stream takes its list from its CodingType, else from its siblings, and its slot with or
// without a language: one that resolved nothing would renumber every slot behind it.
#[test]
fn each_stream_takes_its_list_and_its_slot() {
    use StackVal::{Int, Null, Unknown};
    let ac3 = || c("DOLBY_AC3_AUDIO");
    let future = || c("FUTURE_CODEC_X");
    let cases = [
        (
            "no CodingType",
            vec![made("S", &[l(0)])],
            vec![(Subtitle, 1, "eng")],
        ),
        (
            "an audio CodingType",
            vec![made("A", &[Int(1), l(0), p(0), ac3()])],
            vec![(Audio, 1, "eng")],
        ),
        ("no language", vec![made("X", &[Int(1)])], vec![]),
        (
            "unresolved languages, and an object that is no stream",
            vec![
                made("A", &[l(0), ac3()]),
                made("A", &[Unknown, ac3()]),
                made("A", &[l(1), ac3()]),
                made("S", &[l(0)]),
                made("S", &[Unknown]),
                made("S", &[l(2)]),
                made("java/lang/StringBuilder", &[]),
                made("S", &[l(1)]),
            ],
            vec![
                (Audio, 1, "eng"),
                (Audio, 3, "fra"),
                (Subtitle, 1, "eng"),
                (Subtitle, 3, "spa"),
                (Subtitle, 4, "fra"),
            ],
        ),
        (
            "graphics are no audio",
            vec![
                made("X", &[l(0), c("PRESENTATION_GRAPHICS")]),
                made("X", &[l(0), c("DTS_AUDIO")]),
            ],
            vec![(Subtitle, 1, "eng"), (Audio, 1, "eng")],
        ),
        (
            "interactive graphics and video take no slot",
            vec![
                made("X", &[l(2), c("INTERACTIVE_GRAPHICS")]),
                made("X", &[l(0), c("PRESENTATION_GRAPHICS")]),
                made("X", &[l(2), c("MPEG4_AVC_VIDEO")]),
                made("X", &[Unknown, c("INTERACTIVE_GRAPHICS")]),
                made("X", &[l(1), c("TEXT_SUBTITLE")]),
            ],
            vec![(Subtitle, 1, "eng"), (Subtitle, 2, "fra")],
        ),
        (
            "an unknown CodingType follows its siblings",
            vec![made("A", &[l(0), ac3()]), made("A", &[l(1), future()])],
            vec![(Audio, 1, "eng"), (Audio, 2, "fra")],
        ),
        (
            "and a null beside it says nothing",
            vec![
                made("A", &[l(0), ac3()]),
                made("A", &[l(1), future(), Null]),
                made("A", &[l(2), ac3()]),
            ],
            vec![(Audio, 1, "eng"), (Audio, 2, "fra"), (Audio, 3, "spa")],
        ),
        (
            "an unread value follows its siblings",
            vec![
                made("A", &[l(0), ac3()]),
                made("A", &[l(1), Unknown]),
                made("A", &[l(0), ac3()]),
            ],
            vec![(Audio, 1, "eng"), (Audio, 2, "fra"), (Audio, 3, "eng")],
        ),
        (
            "a null CodingType is a subtitle, whatever its siblings are",
            vec![
                made("A", &[l(0), ac3()]),
                made("A", &[l(0), Null]),
                made("A", &[Unknown, Null]),
                made("A", &[l(2), Null]),
            ],
            vec![
                (Audio, 1, "eng"),
                (Subtitle, 1, "eng"),
                (Subtitle, 3, "spa"),
            ],
        ),
    ];
    for (what, streams, want) in cases {
        let labels = read_as(&streams, &languages());
        let got: Vec<_> = labels
            .iter()
            .map(|l| (l.stream_type, l.stream_number, l.language.as_str()))
            .collect();
        assert_eq!(got, want, "{what}");
        let named = labels.iter().filter(|l| !l.codec_hint.is_empty());
        assert!(named.map(|l| l.stream_type).all(|t| t == Audio), "{what}");
    }
    // An unknown CodingType alone says nothing of its class.
    let unknown = [made("U", &[l(2), future()])];
    assert!(!slot_kinds(&unknown).contains_key("U"));
}

#[test]
fn a_coding_type_gives_the_codec_hint() {
    for (field, want) in [
        ("DOLBY_LOSSLESS_AUDIO", "Dolby TrueHD"),
        ("DOLBY_AC3_AUDIO", "Dolby Digital"),
        ("DOLBY_DIGITAL_PLUS_AUDIO", "Dolby Digital Plus"),
        ("DTS_AUDIO", "DTS"),
        ("DTS_HD_AUDIO", "DTS-HD"),
        ("DTS_HD_AUDIO_XLL", "DTS-HD Master Audio"),
        ("DTS_HD_AUDIO_EXCEPT_XLL", "DTS-HD HR"),
        ("DTS_HD_AUDIO_LBR", "DTS Express"),
        ("LPCM_AUDIO", "LPCM"),
        ("DRA_AUDIO", "DRA"),
        ("DRA_EXTENSION_AUDIO", "DRA"),
        // An unknown one is shown as authored.
        ("FUTURE_AUDIO_X", "FUTURE_AUDIO_X"),
    ] {
        let labels = read_as(&[made("A", &[l(0), c(field)])], &languages());
        assert_eq!(labels[0].codec_hint, want);
    }
}

#[test]
fn a_purpose_goes_by_its_text_or_else_by_its_ordinal() {
    let usual = [
        Normal,
        Commentary,
        Normal,
        Normal,
        Descriptive,
        Score,
        Normal,
        Descriptive,
        Normal,
    ];
    let mut swapped = PURPOSES;
    swapped.swap(4, 5);
    let score_first = [Normal, Commentary, Normal, Normal, Score, Descriptive];
    let cases: [(&[&str], &[LabelPurpose]); 3] = [
        (&[], &usual),
        (&PURPOSES, &usual[..8]),
        (&swapped, &score_first),
    ];
    for (texts, want) in cases {
        let master = table(&LANGUAGES, texts);
        for (ordinal, want) in (0..).zip(want) {
            let labels = read_as(&[made("S", &[l(0), p(ordinal)])], &master);
            assert_eq!(labels[0].purpose, *want, "{ordinal} of {texts:?}");
        }
    }
}

#[test]
fn a_language_text_gives_the_code_the_name_and_the_qualifier() {
    for (text, code, qualifier) in [
        ("English SDH", "eng", LabelQualifier::Sdh),
        ("English RNIB", "eng", LabelQualifier::DescriptiveService),
        // A name with no code stays a name.
        ("Tamil", "", LabelQualifier::None),
    ] {
        let labels = read_as(&[made("S", &[l(0)])], &table(&[text], &[]));
        assert_eq!(labels[0].language, code);
        assert_eq!(labels[0].name, text);
        assert_eq!(labels[0].qualifier, qualifier, "{text}");
    }
}

#[test]
fn disc_authored_control_characters_are_escaped_in_labels() {
    let master = table(&["Xx\x1b[31mYy"], &[]);
    let stream = made("A", &[l(0), c("\x1b]0;pwn\x07ATMOS_AUDIO")]);
    let out = read_as(&[stream], &master);
    assert_eq!(out.len(), 1);
    for text in [&out[0].codec_hint, &out[0].language, &out[0].name] {
        assert!(!text.chars().any(char::is_control), "{text:?}");
    }
    assert!(out[0].codec_hint.contains("ATMOS_AUDIO"));
}

// What `title_labels` makes of arrays no playlist is there for. `GAP`: an element the walk
// could not name.
#[test]
fn a_title_list_needs_every_element_or_a_stream_that_can_be_it() {
    const GAP: usize = usize::MAX;
    let audio = |language| made("A", &[l(language), c("DOLBY_AC3_AUDIO")]);
    let null = |language| made("A", &[l(language), StackVal::Null]);
    let untyped = |language| made("S", &[l(language)]);
    let helper = || made("F", &[]);
    let (audio_list, subtitle_list, none) = ([true, false], [false, true], [false, false]);
    // Per case: the streams, the arrays, the arrays of titles 800, 801, …, then how many labels
    // there are, whether the result is exact and which types the titles cover.
    let cases = [
        (
            "nothing but a helper was built between",
            vec![audio(0), helper(), audio(1)],
            vec![vec![0, GAP, 2]],
            vec![0],
            (0, false, audio_list),
        ),
        (
            "nothing was built ahead of the first",
            vec![audio(0), audio(1)],
            vec![vec![GAP, 0, 1]],
            vec![0],
            (0, false, audio_list),
        ),
        (
            "what was built between is in another array",
            vec![audio(0), audio(1), audio(2)],
            vec![vec![0, GAP, 2], vec![1]],
            vec![0],
            (0, false, audio_list),
        ),
        (
            "a stream was built too late",
            vec![untyped(0), untyped(1), untyped(2)],
            vec![vec![0, GAP, 1]],
            vec![0],
            (0, false, subtitle_list),
        ),
        (
            "a stream was built between: list order may still number it",
            vec![untyped(0), untyped(1), untyped(2)],
            vec![vec![0, GAP, 2]],
            vec![0],
            (0, true, none),
        ),
        (
            "a subtitle list may open with an off entry, which takes no slot",
            vec![null(0), null(1)],
            vec![vec![GAP, 0, 1]],
            vec![0],
            (0, true, none),
        ),
        (
            "a title whose list cannot be read did not agree with the other",
            vec![audio(0), audio(1), audio(0), audio(2), audio(1)],
            vec![vec![0, 1], vec![2, GAP, 4]],
            vec![0, 1],
            (0, false, audio_list),
        ),
        (
            "a title without a list of the type says nothing against it",
            vec![audio(0), audio(1), helper()],
            vec![vec![0, 1], vec![2]],
            vec![0, 1],
            (2, false, audio_list),
        ),
    ];
    for (what, constructions, arrays, titles, want) in cases {
        let decoded = decoded(constructions, arrays, &titles);
        let (labels, exact, covered) = title_labels(&decoded, &languages(), |_| None);
        assert_eq!((labels.len(), exact, covered), want, "{what}: {labels:?}");
    }
}

// Title `800 + n` takes array `titles[n]`.
fn decoded(constructions: Vec<Construction>, arrays: Vec<Vec<usize>>, titles: &[usize]) -> Decoded {
    let titles = (800..).zip(titles).map(|(playlist, &array)| TitleTables {
        playlist,
        arrays: vec![array],
    });
    Decoded {
        constructions,
        arrays,
        titles: titles.collect(),
        ..Decoded::default()
    }
}

#[test]
fn a_title_list_that_cannot_be_bound_is_reported() {
    let audio = |language| made("A", &[l(language), c("DOLBY_AC3_AUDIO")]);
    let streams = vec![audio(0), audio(0), audio(1)];
    let decoded = decoded(streams, vec![vec![0, usize::MAX], vec![1, 2]], &[0, 1]);
    let slot = |pid, language: &str| {
        let clip_id = "00001".into();
        (Audio, StreamId { clip_id, pid }, language.to_string())
    };
    let slots = |id| (id == 801).then(|| vec![slot(0x1100, "eng"), slot(0x1101, "fra")]);
    let ((labels, _, _), events) = testlog::capture(|| title_labels(&decoded, &languages(), slots));
    assert!(labels.iter().any(|l| l.language == "fra"));
    let mut said = events.iter().map(|e| e.message());
    assert!(said.any(|m| m.contains("not one stream list")));
}

// ── A whole disc ────────────────────────────────────────────────────────────

// `jars[n]` as `/BDMV/JAR/<n>.jar`, and `/BDMV/PLAYLIST` holding `playlists`.
fn disc(jars: &[&Jar], playlists: &[(&str, Vec<u8>)]) -> (MemDisc, UdfFs) {
    let jars = (0u32..).zip(jars).map(|(n, jar)| {
        let name = format!("{n:05}.jar");
        file_with(&name, 100 + n, 4000 + n * 200, stored_zip_of(jar), true)
    });
    let lists = (0u32..)
        .zip(playlists)
        .map(|(n, (name, body))| file_with(name, 60 + n, 3000 + n * 4, body.clone(), true));
    let jars = dir("JAR", 30, jars.collect(), vec![]);
    let lists = dir("PLAYLIST", 40, lists.collect(), vec![]);
    let bdmv = dir("BDMV", 20, vec![], vec![jars, lists]);
    mount(&dir("", 10, vec![], vec![bdmv]))
}

// With no playlist kept from a scan.
fn parse(reader: &mut dyn SectorRead, udf: &UdfFs) -> Option<ParseResult> {
    super::parse(reader, udf, &Playlists::default())
}

fn read(jars: &[&Jar], playlists: &[(&str, Vec<u8>)]) -> Option<ParseResult> {
    let (mut disc, udf) = disc(jars, playlists);
    parse(&mut disc, &udf)
}

// A playlist over `clip` whose audio table is `(pid, language)` in STN order, all AC-3.
fn audio_playlist(clip: &[u8; 5], streams: &[(u16, &str)]) -> Vec<u8> {
    let ac3 = crate::coding_type::AC3;
    let audio: Vec<_> = streams.iter().map(|&(pid, l)| (pid, ac3, l)).collect();
    build_mpls_items(&[(clip, 7000, &audio)])
}

const ENG_FRA_SPA: [(u16, &str); 3] = [(0x1100, "eng"), (0x1101, "fra"), (0x1102, "spa")];

fn main_playlist() -> [(&'static str, Vec<u8>); 1] {
    [("00800.mpls", audio_playlist(b"00001", &ENG_FRA_SPA))]
}

// One audio stream of a title's list: its slot, its language ("" for `null`) and its purpose.
type Listing = (u16, &'static str, Option<&'static str>);
type Lists<'a> = &'a [&'a [Listing]];

const MENU: &[Listing] = &[(1, "English", None)];
const MAIN: &[Listing] = &[
    (1, "English", None),
    (2, "French", None),
    (3, "Spanish", None),
];

// A binding class that stores each of `lists` as an array in a static field, then builds one
// wrapper per `(playlist, list)`. Stream `i` of a list is stored at `indexes[i]`.
fn title_class_at(indexes: &[u8], lists: &[&[Listing]], titles: &[(u16, usize)]) -> Asm {
    const FIELDS: [&str; 2] = ["t0", "t1"];
    let mut a = Asm::new();
    for (list, field) in lists.iter().zip(FIELDS) {
        a.op(&[BIPUSH, list.len() as u8]).on_class(ANEWARRAY, SLOT);
        for (&(slot, language, purpose), &index) in list.iter().zip(indexes) {
            let language = match language {
                "" => Arg::Null(LANG),
                field => lang(field),
            };
            let mut args = vec![Arg::Int(slot), language];
            args.extend(purpose.map(|field| Arg::Const("Purpose", field)));
            args.push(AC3);
            a.op(&[DUP, BIPUSH, index]);
            a.construct(SLOT, &args).op(&[AASTORE]);
        }
        a.member(PUTSTATIC, "com/bydeluxe/Bind", field, SLOTS);
    }
    for &(playlist, list) in titles {
        let args = [
            Arg::Int(playlist),
            lang("English"),
            Arg::Table(FIELDS[list]),
        ];
        a.construct("com/bydeluxe/Title", &args).op(&[POP]);
    }
    a
}

// A jar of the Language and Purpose enums and such a binding class.
fn title_jar_at(indexes: &[u8], lists: &[&[Listing]], titles: &[(u16, usize)]) -> Jar {
    jar_of(&[
        ("Lang", &enum_class(&LANGUAGES, 70)),
        ("Bind", &title_class_at(indexes, lists, titles)),
        ("Purpose", &enum_class(&PURPOSES, 8)),
    ])
}

fn title_jar(lists: &[&[Listing]], titles: &[(u16, usize)]) -> Jar {
    title_jar_at(&[0, 1, 2, 3], lists, titles)
}

// A jar whose main list belongs to playlist 800.
fn main_jar() -> Jar {
    title_jar(&[MAIN], &[(800, 0)])
}

// The number and the bound PID of every audio label of `language`.
fn bound(r: &ParseResult, language: &str) -> Vec<(u16, Option<u16>)> {
    let audio = r.labels.iter().filter(|l| l.stream_type == Audio);
    audio
        .filter(|l| l.language == language)
        .map(|l| (l.stream_number, l.stream_id.as_ref().map(|i| i.pid)))
        .collect()
}

// A 7200 s title on `clip` with these `(pid, codec, language)` audio streams.
fn bd_title(playlist_id: u16, clip_id: &str, audio: &[(u16, Codec, &str)]) -> DiscTitle {
    let mut title = DiscTitle::empty();
    title.playlist = format!("{playlist_id:05}.mpls");
    title.playlist_id = playlist_id;
    title.duration_secs = 7200.0;
    title.clips = vec![clip(clip_id, 0, 7200 * 45_000)];
    title.streams = audio
        .iter()
        .map(|&(pid, codec, language)| {
            crate::Stream::Audio(crate::AudioStream {
                language: language.into(),
                ..audio_stream(pid, codec)
            })
        })
        .collect();
    title
}

fn audio_purposes(title: &DiscTitle) -> Vec<LabelPurpose> {
    let purpose = |s: &crate::Stream| match s {
        crate::Stream::Audio(a) => Some(a.purpose),
        _ => None,
    };
    title.streams.iter().filter_map(purpose).collect()
}

// The classes of a Universal disc: `pd` is its Language enum, `lp` its Purpose enum and `tl`
// the class that binds its streams (`np` audio, `wb` subtitles) to its titles.
fn universal_jar() -> Jar {
    let class = |name: &str, bytes: &[u8]| (format!("{name}.class"), bytes.to_vec());
    vec![
        class("pd", include_bytes!("testdata/deluxe_uni/pd.class")),
        class("lp", include_bytes!("testdata/deluxe_uni/lp.class")),
        class("tl", include_bytes!("testdata/deluxe_uni/tl.class")),
        ("com/bydeluxe/a.txt".into(), Vec::new()),
    ]
}

#[test]
fn the_universal_classes_decode_exactly() {
    let jar = universal_jar();
    let enums = enums_of(&jar);
    let (_, language) = &enums[0];
    assert_eq!(language.values.len(), 65);
    assert_eq!(language.values[..4], LANGUAGES);
    assert_eq!(language.fields.len(), 65);
    assert_eq!(
        ["a", "b", "c", "d"].map(|f| language.fields[f]),
        [0, 1, 2, 3]
    );

    let master = MasterEnumTable::from(&enums);
    let tl = ClassFile::parse(&jar[2].1).expect("tl parses");
    let d = decode_binding_class(&tl, &master, Decoded::default());
    assert_eq!(d.drift, 0);
    let built = |class: &str| {
        let of_class = d.constructions.iter().filter(|c| c.binding_type == class);
        of_class.count()
    };
    assert_eq!((built("np"), built("wb")), (21, 46));

    let labels = read_as(&d.constructions, &master);
    let (audio, subtitles): (Vec<_>, Vec<_>) = labels.iter().partition(|l| l.stream_type == Audio);
    assert!(audio.iter().any(|l| l.codec_hint == "Dolby Digital"));
    assert!(!subtitles.is_empty());
    assert!(subtitles.iter().all(|l| l.codec_hint.is_empty()));
    let has = |code: &str| labels.iter().any(|l| l.language == code);
    assert!(has("eng") && (has("spa") || has("fra")));
    assert!(labels.iter().any(|l| l.name == "English"));
}

#[test]
fn each_title_keeps_its_own_slots() {
    use crate::coding_type as c;
    let audio = [
        (0x1100, c::TRUEHD, "eng"),
        (0x1101, c::AC3, "fra"),
        (0x1102, c::AC3, "spa"),
        (0x1103, c::AC3, "eng"),
    ];
    let playlist = build_mpls_items(&[(b"00001", 7895, &audio)]);
    let (mut disc, udf) = disc(&[&universal_jar()], &[("00801.mpls", playlist)]);
    let r = parse(&mut disc, &udf).expect("labels");
    let commentary: Vec<_> = r
        .labels
        .iter()
        .filter(|l| l.stream_type == Audio && l.purpose == Commentary)
        .map(|l| (l.stream_number, l.stream_id.clone()))
        .collect();
    let id = StreamId {
        clip_id: "00001".into(),
        pid: 0x1103,
    };
    assert_eq!(commentary, [(4, Some(id))]);

    let audio = [
        (0x1100, Codec::TrueHd, "eng"),
        (0x1101, Codec::Ac3, "fra"),
        (0x1102, Codec::Ac3, "spa"),
        (0x1103, Codec::Ac3, "eng"),
    ];
    let mut titles = vec![bd_title(801, "00001", &audio)];
    crate::labels::apply(&mut disc, &udf, &mut titles);
    let want = [Normal, Normal, Normal, Commentary];
    assert_eq!(audio_purposes(&titles[0]), want);
}

#[test]
fn several_titles_without_their_playlists_give_no_labels() {
    assert!(read(&[&universal_jar()], &[]).is_none());
}

#[test]
fn a_list_binds_to_the_playlist_of_its_title() {
    let jar = title_jar(&[MENU, MAIN], &[(20, 0), (800, 1)]);
    let r = read(&[&jar], &main_playlist()).expect("labels");
    assert_eq!(bound(&r, "fra"), [(2, Some(0x1101))]);
}

// The list counts an entry without a PID, as a player does, and its label names no stream.
#[test]
fn a_list_binds_behind_an_entry_that_is_no_stream() {
    let list: &[Listing] = &[
        (1, "English", None),
        (2, "Spanish", None),
        (3, "French", None),
    ];
    let streams = [(0x1100, "eng"), (0, "spa"), (0x1101, "fra")];
    let playlist = audio_playlist(b"00001", &streams);
    let jar = title_jar(&[MENU, list], &[(20, 0), (800, 1)]);
    let r = read(&[&jar], &[("00800.mpls", playlist)]).expect("labels");
    assert_eq!(bound(&r, "fra"), [(3, Some(0x1101))]);
    assert!(bound(&r, "spa").is_empty());
}

// The streams and the arrays of one class do not stand for those of another.
#[test]
fn a_title_of_a_second_class_keeps_its_own_list() {
    let other: &[Listing] = &[
        (1, "English", Some("Normal")),
        (2, "English", Some("Commentary")),
    ];
    let mut jar = title_jar(&[other], &[(20, 0)]);
    let second = title_class_at(&[0, 1, 2], &[MAIN], &[(800, 0)]);
    jar.extend(jar_of(&[("Second", &second)]));
    let r = read(&[&jar], &main_playlist()).expect("labels");
    assert_eq!(bound(&r, "fra"), [(2, Some(0x1101))]);
}

// A list goes by the slots its streams state, else by the order of its array.
#[test]
fn a_bound_list_is_numbered_by_slots_or_by_index() {
    let (normal, commentary) = (Some("Normal"), Some("Commentary"));
    let three_english = [(0x1100, "eng"), (0x1101, "eng"), (0x1102, "eng")];
    let by_index = vec![
        (1, 0x1100, "eng", Normal),
        (2, 0x1101, "fra", Normal),
        (3, 0x1102, "spa", Normal),
    ];
    let cases: [(&str, &[u8], &[Listing], _, _); 4] = [
        (
            "in menu order",
            &[0, 1, 2],
            &[
                (1, "English", normal),
                (3, "English", commentary),
                (2, "English", Some("Descriptive")),
            ],
            three_english,
            vec![
                (1, 0x1100, "eng", Normal),
                (2, 0x1101, "eng", Descriptive),
                (3, 0x1102, "eng", Commentary),
            ],
        ),
        (
            "after an off entry",
            &[0, 1, 2],
            &[
                (0, "", normal),
                (1, "English", normal),
                (2, "English", commentary),
            ],
            three_english,
            vec![(1, 0x1100, "eng", Normal), (2, 0x1101, "eng", Commentary)],
        ),
        (
            "stored out of order",
            &[1, 0, 2],
            &[
                (0, "French", None),
                (0, "English", None),
                (0, "Spanish", None),
            ],
            ENG_FRA_SPA,
            by_index.clone(),
        ),
        (
            "stored from index 1",
            &[1, 2, 3],
            &[
                (0, "English", None),
                (0, "French", None),
                (0, "Spanish", None),
            ],
            ENG_FRA_SPA,
            by_index,
        ),
    ];
    for (what, indexes, list, streams, want) in cases {
        let jar = title_jar_at(indexes, &[list], &[(800, 0)]);
        let playlist = audio_playlist(b"00001", &streams);
        let r = read(&[&jar], &[("00800.mpls", playlist)]).expect("labels");
        let got: Vec<_> = r
            .labels
            .iter()
            .filter_map(|l| {
                let pid = l.stream_id.as_ref()?.pid;
                Some((l.stream_number, pid, l.language.as_str(), l.purpose))
            })
            .collect();
        assert_eq!(got, want, "{what}");
    }
}

// An element never stored between two streams leaves neither with a known slot.
#[test]
fn a_hole_in_an_array_numbers_no_stream() {
    let list: &[Listing] = &[
        (0, "English", Some("Normal")),
        (0, "English", Some("Commentary")),
    ];
    let jar = title_jar_at(&[0, 2], &[list], &[(800, 0)]);
    let streams = [(0x1100, "eng"), (0x1101, "eng"), (0x1102, "eng")];
    let playlist = audio_playlist(b"00001", &streams);
    let labels = read(&[&jar], &[("00800.mpls", playlist)]).map_or(vec![], |r| r.labels);
    assert!(labels.iter().all(|l| l.purpose != Commentary), "{labels:?}");
}

#[test]
fn lists_no_title_takes_are_numbered_by_their_slots_or_in_order() {
    let normal = Some("Normal");
    let pair: &[Listing] = &[(1, "English", normal), (2, "French", normal)];
    let gap: &[Listing] = &[
        (1, "English", normal),
        (2, "French", normal),
        (4, "English", Some("Commentary")),
    ];
    let no_slots: &[Listing] = &[
        (1, "English", normal),
        (1, "French", normal),
        (2, "Spanish", normal),
        (2, "Dutch", normal),
    ];
    let repeated: &[Listing] = &[
        (1, "English", normal),
        (2, "French", normal),
        (3, "English", Some("Commentary")),
        (1, "", normal),
    ];
    let unresolved: &[Listing] = &[
        (1, "English", normal),
        (2, "", normal),
        (3, "French", normal),
    ];
    let off: &[Listing] = &[
        (0, "", normal),
        (1, "English", normal),
        (2, "French", normal),
    ];
    // A playlist counts a type's primary and secondary streams in one byte each.
    let highest: &[Listing] = &[(510, "English", normal), (509, "French", normal)];
    let too_high: &[Listing] = &[(511, "English", normal), (512, "French", normal)];
    let cases: [(&str, Lists, Option<&[u16]>); 8] = [
        ("the stated slots", &[gap], Some(&[1, 2, 4])),
        ("the highest slots", &[highest], Some(&[510, 509])),
        ("ints above every slot", &[too_high], Some(&[1, 2])),
        ("ints that are no slots", &[no_slots], Some(&[1, 2, 3, 4])),
        ("an unlabelled repeat", &[repeated], Some(&[1, 2, 3])),
        // Several lists run together name no stream.
        ("two lists, one with a gap", &[gap, pair], None),
        ("two lists, one unresolved", &[unresolved, pair], None),
        ("two lists with off entries", &[off, off], None),
    ];
    for (what, lists, want) in cases {
        let r = read(&[&title_jar(lists, &[])], &[]);
        let numbers: Option<Vec<u16>> =
            r.map(|r| r.labels.iter().map(|l| l.stream_number).collect());
        assert_eq!(numbers.as_deref(), want, "{what}");
    }
}

#[test]
fn conflicting_titles_leave_the_stream_unlabelled() {
    let english: Listing = (1, "English", Some("Normal"));
    let a: &[Listing] = &[english, (2, "French", Some("Commentary"))];
    let b: &[Listing] = &[english, (2, "French", Some("Normal"))];
    let jar = title_jar(&[a, b], &[(800, 0), (801, 1)]);
    let playlist = || audio_playlist(b"00001", &ENG_FRA_SPA[..2]);
    let playlists = [("00800.mpls", playlist()), ("00801.mpls", playlist())];
    let r = read(&[&jar], &playlists).expect("labels");
    assert_eq!(bound(&r, "eng"), [(1, Some(0x1100))]);
    assert!(bound(&r, "fra").is_empty());
}

// Without the Purpose enum its constants are unknown values.
#[test]
fn a_missing_purpose_enum_is_not_high_confidence() {
    let stated: &[Listing] = &[
        (1, "English", Some("Normal")),
        (2, "French", Some("Normal")),
        (3, "Spanish", Some("Normal")),
    ];
    for (list, want) in [(MAIN, Confidence::High), (stated, Confidence::Medium)] {
        let mut jar = title_jar(&[list], &[(800, 0)]);
        jar.retain(|(name, _)| !name.contains("Purpose"));
        let r = read(&[&jar], &main_playlist()).expect("labels");
        assert_eq!(r.confidence, want);
    }
}

#[test]
fn a_list_no_playlist_confirms_keeps_its_slots_at_medium_confidence() {
    let other = [(0x1100, "eng"), (0x1101, "deu"), (0x1102, "spa")];
    // No playlist, none that parses, one of another language, and one with fewer streams.
    let cases: [&[(&str, Vec<u8>)]; 4] = [
        &[],
        &[("00800.mpls", b"junk".to_vec())],
        &[("00800.mpls", audio_playlist(b"00001", &other))],
        &[("00800.mpls", audio_playlist(b"00001", &ENG_FRA_SPA[..2]))],
    ];
    for (case, playlists) in cases.into_iter().enumerate() {
        let r = read(&[&main_jar()], playlists).expect("labels");
        assert_eq!(r.labels.len(), 3, "{case}");
        for (language, slot) in [("eng", 1), ("fra", 2), ("spa", 3)] {
            assert_eq!(bound(&r, language), [(slot, None)], "{language} in {case}");
        }
        assert_eq!(r.confidence, Confidence::Medium, "{case}");
    }
}

#[test]
fn a_list_outside_the_titles_is_kept() {
    let mut jar = main_jar();
    let slots = (1u16..).zip(LANGUAGES);
    let args = slots.map(|(n, l)| vec![Arg::Int(n), lang(l)]);
    jar.extend(jar_of(&[("Subs", &builds("com/bydeluxe/Sub", args))]));
    let r = read(&[&jar], &[]).expect("labels");
    assert_eq!(subtitle_numbers(&r), [1, 2, 3, 4]);
}

#[test]
fn another_cut_on_another_clip_keeps_the_labels() {
    let list: &[Listing] = &[
        (1, "English", Some("Normal")),
        (2, "French", Some("Normal")),
        (3, "English", Some("Commentary")),
    ];
    let streams = [(0x1100, "eng"), (0x1101, "fra"), (0x1102, "eng")];
    let playlists = [
        ("00800.mpls", audio_playlist(b"00001", &streams)),
        ("00801.mpls", audio_playlist(b"00002", &streams)),
    ];
    let (mut disc, udf) = disc(&[&title_jar(&[list], &[(800, 0)])], &playlists);
    let audio = streams.map(|(pid, lang)| (pid, Codec::Ac3, lang));
    let mut titles = vec![
        bd_title(800, "00001", &audio),
        bd_title(801, "00002", &audio),
    ];
    crate::labels::apply(&mut disc, &udf, &mut titles);
    for title in &titles {
        let want = [Normal, Normal, Commentary];
        assert_eq!(audio_purposes(title), want, "{}", title.playlist);
    }
}

#[test]
fn a_repeated_title_is_bound_once() {
    let jar = title_jar(&[MAIN], &[(800, 0); 50]);
    let (_, events) = testlog::capture(|| read(&[&jar], &main_playlist()).expect("labels"));
    let bound = events
        .iter()
        .filter(|e| e.message().contains("is bound to"));
    assert_eq!(bound.count(), 1);
}

// Two lists, and no playlist of the disc for either.
fn jar_without_usable_labels() -> Jar {
    title_jar(&[MENU, MAIN], &[(20, 0), (21, 1)])
}

#[test]
fn a_jar_without_usable_labels_does_not_hide_the_next_one() {
    let first = jar_without_usable_labels();
    let r = read(&[&first, &main_jar()], &main_playlist()).expect("labels");
    assert_eq!(bound(&r, "fra"), [(2, Some(0x1101))]);

    // A later jar tied to no playlist of this disc is not taken, and that is said.
    let second = title_jar(&[MAIN], &[(900, 0)]);
    let (r, events) = testlog::capture(|| read(&[&first, &second], &main_playlist()));
    assert!(r.is_none());
    let mut warnings = events.iter().filter(|e| e.level == tracing::Level::WARN);
    let names_it = |jar: &str| jar.contains("00001.jar");
    assert!(
        warnings.any(|e| e.field("jar").is_some_and(names_it)),
        "{events:?}"
    );
}

#[test]
fn deluxe_jars_past_the_limit_are_reported() {
    let jar = jar_without_usable_labels();
    for (count, want) in [(MAX_RATED_JARS, false), (MAX_RATED_JARS + 1, true)] {
        let (r, events) = testlog::capture(|| read(&vec![&jar; count], &[]));
        assert!(r.is_none());
        let mut warnings = events.iter().filter(|e| e.level == tracing::Level::WARN);
        let told = warnings.any(|e| e.message().contains("jars are not read"));
        assert_eq!(told, want, "{count} jars");
    }
    // A jar the scan knows to be no Deluxe one is not missed.
    let mut jars = vec![&jar; MAX_RATED_JARS];
    let other = vec![("com/studio/Main.class".to_string(), vec![0])];
    jars.push(&other);
    let (mut disc, udf) = disc(&jars, &[]);
    let ((), events) = jar::with_jar_cache(|| {
        let _: Option<()> = jar::visit_jars(&mut disc, &udf, |_, _| None);
        testlog::capture(|| assert!(parse(&mut disc, &udf).is_none()))
    });
    let told = |e: &testlog::CapturedEvent| e.message().contains("jars are not read");
    assert!(!events.iter().any(told), "{events:?}");
}

#[test]
fn a_later_jar_labels_only_the_playlists_it_names() {
    let extra: &[Listing] = &[(1, "English", Some("Commentary"))];
    // Two titles: a binding class needs four enum reads.
    let second = title_jar(&[extra], &[(900, 0), (901, 0)]);
    let playlists = [
        ("00800.mpls", audio_playlist(b"00001", &ENG_FRA_SPA)),
        ("00900.mpls", audio_playlist(b"00002", &[(0x1100, "eng")])),
    ];
    let (mut disc, udf) = disc(&[&jar_without_usable_labels(), &second], &playlists);
    let feature = ENG_FRA_SPA.map(|(pid, lang)| (pid, Codec::Ac3, lang));
    let mut titles = vec![
        bd_title(800, "00001", &feature),
        bd_title(900, "00002", &[(0x1100, Codec::Ac3, "eng")]),
    ];
    crate::labels::apply(&mut disc, &udf, &mut titles);
    assert_eq!(audio_purposes(&titles[0]), [Normal, Normal, Normal]);
    assert_eq!(audio_purposes(&titles[1]), [Commentary]);
}

// ── How far the labels are trusted ──────────────────────────────────────────

// A binding class: `count` English streams are built, each after running `code`.
type Binding<'a> = (&'a [u8], usize);

// A jar of the Language enum and these classes.
fn bind_jar(binds: &[Binding]) -> Jar {
    let mut jar = jar_of(&[("Lang", &enum_class(&LANGUAGES, 70))]);
    for (i, &(code, count)) in binds.iter().enumerate() {
        let mut a = Asm::new();
        a.on_class(NEW, SLOT).op(&[DUP]).op(code);
        a.push(lang("English"));
        a.init(SLOT, &format!("({LANG})V")).op(&[POP]);
        a.code = a.code.repeat(count);
        jar.extend(jar_of(&[(&format!("Bind{i}"), &a)]));
    }
    jar
}

// An opcode the walk does not model (here `jsr`) may put any label on a wrong slot.
#[test]
fn drift_in_any_binding_class_is_low_confidence() {
    let (exact, drifts): ((&[u8], _), (&[u8], _)) = ((&[], 4), (&[0xA8, 0, 3], 4));
    let cases: [(&[Binding], Confidence); 4] = [
        (&[exact], Confidence::High),
        (&[drifts], Confidence::Low),
        (&[exact, drifts], Confidence::Low),
        (&[drifts, exact], Confidence::Low),
    ];
    for (binds, want) in cases {
        let r = read(&[&bind_jar(binds)], &[]).expect("labels");
        assert_eq!(r.labels.len(), 4 * binds.len());
        assert_eq!(r.confidence, want);
    }
}

// The smallest budget that still completes the parse spends it to zero, so a sweep may have been
// cut; with one more byte it was not.
#[test]
fn a_spent_inflate_budget_is_low_confidence() {
    let (mut disc, udf) = disc(&[&bind_jar(&[(&[], 4)])], &[]);
    let mut within = |budget| {
        let r = parse_with_budget(&mut disc, &udf, &Playlists::default(), budget);
        r.map(|r| r.confidence)
    };
    let (mut lo, mut hi) = (0u64, 1u64 << 20);
    while lo + 1 < hi {
        let mid = (lo + hi) / 2;
        if within(mid).is_some() {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    assert_eq!(within(hi), Some(Confidence::Low));
    assert_eq!(within(hi + 1), Some(Confidence::High));
}

// One cap holds for a class and for all of a jar. What it drops is logged.
#[test]
fn a_cut_binding_list_is_not_high_confidence() {
    let cases: [&[(&[u8], usize)]; 2] = [&[(&[], 2148), (&[], 2148)], &[(&[], 5000)]];
    for binds in cases {
        let jar = bind_jar(binds);
        let (r, events) = testlog::capture(|| read(&[&jar], &[]).expect("labels"));
        assert_eq!(r.labels.len(), 4096);
        assert_eq!(r.confidence, Confidence::Medium);
        let mut warnings = events.iter().filter(|e| e.level == tracing::Level::WARN);
        assert!(
            warnings.any(|e| e.message().contains("more bindings than are kept")),
            "{events:?}"
        );
    }
}

// What cannot be read may have held the list the labels should come from.
#[test]
fn an_unreadable_class_or_jar_is_not_high_confidence() {
    let junk = |name: &str| (format!("com/bydeluxe/{name}.class"), b"junk".to_vec());
    let mut jar = bind_jar(&[(&[], 4)]);
    jar.push(junk("Bad"));
    let r = read(&[&jar], &[]).expect("labels");
    assert_eq!(r.labels.len(), 4);
    assert_eq!(r.confidence, Confidence::Medium);

    // The enum of a jar that is then rejected.
    let r = read(&[&vec![junk("Lang")], &main_jar()], &main_playlist()).expect("labels");
    assert!(bound(&r, "fra").contains(&(2, Some(0x1101))));
    assert_eq!(r.confidence, Confidence::Medium);

    let (disc, udf) = disc(&[&main_jar(), &main_jar()], &main_playlist());
    let mut disc = FaultyDisc::new(disc, &[PART_START + 4000], Fault::Sector, 0);
    let r = parse(&mut disc, &udf).expect("labels");
    assert!(bound(&r, "fra").contains(&(2, Some(0x1101))));
    assert_eq!(r.confidence, Confidence::Medium);
}

// A damaged JAR folder list may hide the jar that holds the real lists.
#[test]
fn a_cut_jar_folder_is_not_high_confidence() {
    let (mut disc, _) = disc(&[&main_jar()], &main_playlist());
    // The JAR folder's File Entry states more than its extents hold.
    let at = PART_START + 30;
    let mut icb = [0u8; 2048];
    disc.read_sectors(at, &mut icb, false).expect("icb");
    icb[56..64].copy_from_slice(&(1u64 << 20).to_le_bytes());
    disc.put_bytes(at, &icb);
    let udf = udf::read_filesystem(&mut disc).expect("fs");
    let r = parse(&mut disc, &udf).expect("labels");
    assert_eq!(r.confidence, Confidence::Medium);
}

// ── What is read from the disc ──────────────────────────────────────────────

#[test]
fn a_jar_known_not_to_be_deluxe_is_not_read_again() {
    let menu = vec![("assets/bg.png".to_string(), vec![0x5A; 100 * 1024])];
    let (disc, udf) = disc(&[&menu, &main_jar()], &[]);
    let mut disc = FaultyDisc::new(disc, &[], Fault::Sector, 0);
    jar::with_jar_cache(|| {
        assert!(detect(&mut disc, &udf));
        disc.reads.clear();
        assert!(parse(&mut disc, &udf).is_some());
    });
    let menu = PART_START + 4000..PART_START + 4200;
    assert!(!disc.reads.iter().any(|l| menu.contains(l)));
}

#[test]
fn the_title_playlists_are_read_within_a_budget() {
    let titles: Vec<(u16, usize)> = (800..812).map(|p| (p, 0)).collect();
    let jar = stored_zip_of(&title_jar(&[MAIN], &titles));
    let jars = vec![file_with("00000.jar", 32, 4000, jar, true)];
    // Every playlist is one unreadable 64 MiB file.
    let lists = titles
        .iter()
        .map(|(p, _)| file(&format!("{p:05}.mpls"), 60, 10_000, 64 << 20, true));
    let folders = vec![
        dir("JAR", 30, jars, vec![]),
        dir("PLAYLIST", 40, lists.collect(), vec![]),
    ];
    let bdmv = dir("BDMV", 20, vec![], folders);
    let (disc, udf) = mount(&dir("", 10, vec![], vec![bdmv]));
    let mut disc = FaultyDisc::new(disc, &[], Fault::Sector, 0);
    let r = parse(&mut disc, &udf).expect("labels");
    assert!(!r.labels.is_empty());
    let read = disc.reads.iter().filter(|&&l| l >= PART_START + 10_000);
    let read = read.count();
    assert!(read <= 512 * 512, "{read}");
}
