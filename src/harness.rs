//! Seeded robustness harness for the untrusted-input parsers.
//!
//! Every parser reached from here takes bytes that came off a disc, and this
//! crate's primary boundary is that the disc is untrusted: a malformed,
//! damaged or hostile image must never crash the library. These tests assert
//! exactly that: **the parser returns `Ok` or `Err`, and never panics.**
//!
//! `FREEMKV_HARNESS_CASES` sets cases per generator per target (default 256).
//! `FREEMKV_HARNESS_SEED` overrides the seed to reproduce a CI failure locally.

#![cfg(test)]

/// Marsaglia xorshift64. Not cryptographic and does not need to be: the job is
/// a reproducible spread of bytes, and a named algorithm beats an ad-hoc LCG
/// whose period nobody has checked.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        // A zero seed is a fixed point of xorshift — it would emit zeros forever
        // and every generated case would be identical.
        Self(if seed == 0 {
            0x2545_F491_4F6C_DD1D
        } else {
            seed
        })
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn byte(&mut self) -> u8 {
        (self.next() >> 24) as u8
    }

    /// Uniform-ish in `0..n`. The modulo bias is irrelevant at these magnitudes.
    fn below(&mut self, n: usize) -> usize {
        if n == 0 {
            0
        } else {
            (self.next() % n as u64) as usize
        }
    }

    fn fill(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.byte()).collect()
    }
}

/// Budget per generator per target.
fn cases() -> usize {
    std::env::var("FREEMKV_HARNESS_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(256)
}

fn seed() -> u64 {
    std::env::var("FREEMKV_HARNESS_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0x5EED_1234_ABCD_0001)
}

/// Largest generated input. Big enough to carry a plausible header plus a body,
/// small enough that millions of cases stay quick.
const MAX_LEN: usize = 4096;

// Drive `f` over three generators and report which case broke it. A panic
// inside `f` fails the test on its own (nothing is caught here); this wrapper
// just prints seed/generator/index before each call so a panic is reproducible.
fn sweep<F: FnMut(&[u8])>(target: &str, magic: &[u8], f: F) {
    sweep_n(target, magic, cases(), f)
}

// `sweep` with an explicit budget, passed as a PARAMETER rather than read from
// the environment inside the loop: `std::env::set_var` is unsound once tests
// run in parallel, and the meta-tests below need a small, fixed count.
fn sweep_n<F: FnMut(&[u8])>(target: &str, magic: &[u8], n: usize, mut f: F) {
    let s = seed();

    // 1. Pure random bytes. Cheap, and almost always rejected at the magic
    //    number — it exercises the entry guards and little else. Kept because
    //    the entry guards are themselves worth exercising.
    let mut rng = Rng::new(s);
    for i in 0..n {
        let len = rng.below(MAX_LEN);
        let buf = rng.fill(len);
        run(target, "random", s, i, &buf, &mut f);
    }

    // 2. Valid magic, random body. THE generator that matters: pure random
    //    input dies at the magic check and never reaches the parser body, so
    //    without this the sweep only ever tests the first few lines.
    let mut rng = Rng::new(s ^ 0xA5A5_A5A5_A5A5_A5A5);
    for i in 0..n {
        let mut buf = magic.to_vec();
        let tail = rng.below(MAX_LEN.saturating_sub(magic.len()));
        buf.extend(rng.fill(tail));
        run(target, "magic+noise", s, i, &buf, &mut f);
    }

    // 3. Structured mutation: valid magic, mostly zeroes, a handful of bytes
    //    corrupted plus truncation. Length/offset fields live in those early
    //    bytes, so this reaches the arithmetic a hostile image would lie about.
    let mut rng = Rng::new(s ^ 0x1234_5678_9ABC_DEF0);
    for i in 0..n {
        let mut buf = vec![0u8; 512];
        buf[..magic.len().min(512)].copy_from_slice(&magic[..magic.len().min(512)]);
        for _ in 0..rng.below(24) + 1 {
            let at = rng.below(buf.len());
            buf[at] = rng.byte();
        }
        buf.truncate(rng.below(buf.len()) + 1);
        run(target, "mutate", s, i, &buf, &mut f);
    }
}

fn run<F: FnMut(&[u8])>(target: &str, generator: &str, seed: u64, i: usize, buf: &[u8], f: &mut F) {
    // Printed, not asserted: `cargo test` swallows stdout for passing tests and
    // shows it for failing ones, so this line is invisible until it is the last
    // thing before a panic — at which point it is exactly what is needed.
    println!(
        "harness {target}/{generator} seed={seed:#x} case={i} len={} :: \
         FREEMKV_HARNESS_SEED={seed} to reproduce",
        buf.len()
    );
    f(buf);
}

#[test]
fn mpls_parse_never_panics() {
    sweep("mpls", b"MPLS", |b| {
        let _ = crate::mpls::parse(b);
    });
}

#[test]
fn clpi_parse_never_panics() {
    sweep("clpi", b"HDMV", |b| {
        let _ = crate::clpi::parse(b);
    });
}

#[test]
fn bdnav_index_parse_never_panics() {
    sweep("bdnav_index", b"INDX", |b| {
        let _ = crate::bdnav::index::parse(b);
    });
}

#[test]
fn bdnav_mobj_parse_never_panics() {
    sweep("bdnav_mobj", b"MOBJ", |b| {
        let _ = crate::bdnav::mobj::parse(b);
    });
}

#[test]
fn dvd_nav_resolve_never_panics() {
    // The DVD First-Play resolver parses VMGI (FP_PGC + TT_SRPT, all
    // attacker-controlled) and executes an untrusted command list on a bounded
    // VM. Magic is the VMGI signature, so the sweep reaches the executor.
    sweep("dvd_nav", b"DVDVIDEO-VMG", |b| {
        let _ = crate::dvdnav::nav::resolve_from_vmg(b);
    });
}

#[test]
fn udf_name_parse_never_panics() {
    // No magic: the compression ID is the first byte and every value is legal
    // input to reject, so the "magic" is a byte the sweep will mutate anyway.
    sweep("udf_name", &[8], |b| {
        let _ = crate::udf::parse_udf_name(b);
    });
}

// A well-formed class whose `<clinit>` is `code`, so the bytes under test reach the code walker.
fn clinit_class(max_stack: u16, code: &[u8]) -> Vec<u8> {
    fn u16s(out: &mut Vec<u8>, values: &[u16]) {
        for v in values {
            out.extend_from_slice(&v.to_be_bytes());
        }
    }
    let mut c = vec![0xCA, 0xFE, 0xBA, 0xBE];
    u16s(&mut c, &[0, 49, 12]);
    let utf8 = |c: &mut Vec<u8>, s: &str| {
        c.push(1);
        u16s(c, &[s.len() as u16]);
        c.extend_from_slice(s.as_bytes());
    };
    utf8(&mut c, "<clinit>"); // 1
    utf8(&mut c, "()V"); // 2
    utf8(&mut c, "Code"); // 3
    utf8(&mut c, "A"); // 4
    c.push(7); // 5: Class
    u16s(&mut c, &[4]);
    c.push(8); // 6: String
    u16s(&mut c, &[4]);
    utf8(&mut c, "<init>"); // 7
    c.push(12); // 8: NameAndType
    u16s(&mut c, &[7, 2]);
    c.push(10); // 9: Methodref
    u16s(&mut c, &[5, 8]);
    c.push(9); // 10: Fieldref
    u16s(&mut c, &[5, 8]);
    c.extend_from_slice(&[3, 0, 0, 0, 7]); // 11: Integer
    // Access, this, super, no interfaces or fields; one static method with one attribute.
    u16s(&mut c, &[0, 5, 5, 0, 0, 1, 0x0008, 1, 2, 1, 3]);
    c.extend_from_slice(&(code.len() as u32 + 12).to_be_bytes());
    u16s(&mut c, &[max_stack, 0]);
    c.extend_from_slice(&(code.len() as u32).to_be_bytes());
    c.extend_from_slice(code);
    // No handlers, no code attributes, no class attributes.
    u16s(&mut c, &[0, 0, 0]);
    c
}

// `code` as given, and biased towards nops, constants and low pool indexes.
fn clinit_classes(code: &[u8]) -> [Vec<u8>; 2] {
    let biased: Vec<u8> = code
        .iter()
        .enumerate()
        .map(|(i, &x)| match i % 3 {
            1 => 0,
            2 => x % 12,
            _ => x,
        })
        .collect();
    let max_stack = u16::from(code.first().copied().unwrap_or(0));
    [
        clinit_class(max_stack, code),
        clinit_class(max_stack, &biased),
    ]
}

// Drive the accessors a label parser drives, so their indexing is fuzzed too. True if a
// method had code.
fn walk_class(class: &crate::labels::class_reader::ClassFile) -> bool {
    let _ = class.this_class_name();
    let _ = class.super_class_name();
    let mut had_code = false;
    for m in &class.methods {
        let _ = class.member_name(m);
        if let Some(code) = m.code(&class.constant_pool) {
            had_code = true;
            for insn in code.instructions() {
                if let Some(idx) = insn.cp_index() {
                    let _ = class.constant_pool.get(idx);
                    let _ = class.constant_pool.member_ref(idx);
                    let _ = class.constant_pool.load_constant_display(idx);
                }
            }
        }
    }
    had_code
}

#[test]
fn class_reader_parse_never_panics() {
    // Java `.class` files are READ (never executed) to recover BD-J stream
    // labels. Every count/length/constant-pool index is attacker-controlled
    // disc metadata, so the parser must reject malformed input, never panic.
    use crate::labels::class_reader::ClassFile;
    sweep("class_reader", &[0xCA, 0xFE, 0xBA, 0xBE], |b| {
        if let Ok(class) = ClassFile::parse(b) {
            walk_class(&class);
        }
        for bytes in clinit_classes(b) {
            let class = ClassFile::parse(&bytes).expect("the built class parses");
            assert!(walk_class(&class), "the built method has code");
        }
    });
}

#[test]
fn jar_class_walk_never_panics() {
    // The jar layer opens a `/BDMV/JAR/<x>.jar` zip and walks every `.class`
    // inside, handing each to the class reader (as `deluxe`/`dbp` do). Neither
    // the zip open nor the class walk may panic.
    use std::io::Write;
    let options =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
    let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
    for name in ["a.class", "b.class"] {
        writer.start_file(name, options).expect("start a zip entry");
        writer
            .write_all(&clinit_class(2, &[0xB1]))
            .expect("write a zip entry");
    }
    let base = writer.finish().expect("finish the zip").into_inner();
    let mut seen = 0usize;
    sweep("jar", &[0x50, 0x4B, 0x03, 0x04], |b| {
        // A few bytes of a real archive overwritten; its end record is left whole.
        let mut jar = base.clone();
        for i in 0..b.len() % 8 {
            let Some(&[hi, lo]) = b.get(2 * i..2 * i + 2) else {
                break;
            };
            let at = (usize::from(hi) * 256 + usize::from(lo)) % (jar.len() - 22);
            jar[at] = hi;
        }
        if let Ok(mut archive) = zip::ZipArchive::new(std::io::Cursor::new(jar)) {
            let mut budget = crate::labels::jar::PARSE_INFLATE_BUDGET;
            crate::labels::jar::for_each_class_budgeted(&mut archive, &mut budget, |_, _| {
                seen += 1;
            });
        }
    });
    assert!(seen > 0, "no class was ever reached");
}

#[test]
fn deluxe_bytecode_decode_never_panics() {
    // Deluxe's BD-J parser runs a symbolic stack machine over `<clinit>`
    // bytecode. Fuzzing THROUGH a zip is vacuous (generators can't fake a valid
    // end-of-central-directory), so drive the decoder DIRECTLY on a `.class`.
    use crate::labels::class_reader::ClassFile;
    use crate::labels::deluxe::{MasterEnum, MasterEnumTable, decode_binding_class};
    let master = MasterEnumTable::from(&[] as &[(&'static str, MasterEnum)]);
    let mut walked = 0usize;
    sweep("deluxe_decode", &[0xCA, 0xFE, 0xBA, 0xBE], |b| {
        if let Ok(class) = ClassFile::parse(b) {
            let _ = decode_binding_class(&class, &master);
        }
        for bytes in clinit_classes(b) {
            let class = ClassFile::parse(&bytes).expect("the built class parses");
            let decoded = decode_binding_class(&class, &master);
            walked += usize::from(!decoded.constructions.is_empty() || decoded.drift > 0);
        }
    });
    assert!(walked > 0, "the decoder never did anything");
}

#[test]
fn fox_dcx_labels_never_panics() {
    // Fox's `dcx.xml` is untrusted disc-authored XML; `labels_from_dcx` scans it
    // with byte-offset XML helpers documented as UTF-8-boundary-prone. No magic —
    // feed lossy UTF-8 so multi-byte boundaries inside tags/attributes are hit.
    sweep("fox_dcx", b"<", |b| {
        let text = String::from_utf8_lossy(b);
        let _ = crate::labels::fox::labels_from_dcx(&text);
    });
}

#[test]
fn bdnav_vm_resolve_never_panics() {
    // The HDMV nav VM executes an untrusted MovieObject.bdmv command list. Random bytes
    // almost never form a parseable MovieObject (num_cmds*12 overshoots the buffer), so
    // each case is ALSO wrapped as the command list of a valid object to reach the VM.
    use crate::bdnav::index::{Index, PlaybackObj};
    let index = Index {
        first_play: PlaybackObj::Hdmv { id_ref: 0 },
        top_menu: PlaybackObj::Hdmv { id_ref: 0 },
        titles: Vec::new(),
    };
    sweep("bdnav_vm", b"MOBJ", |b| {
        if let Some(mobjs) = crate::bdnav::mobj::parse(b) {
            let _ = crate::bdnav::vm::resolve(&index, &mobjs, &|_| false);
        }
        let cmds: Vec<[u8; 12]> = b.as_chunks::<12>().0.iter().take(64).copied().collect();
        let wrapped = crate::bdnav::mobj::tests::build(&[&cmds]);
        let mobjs = crate::bdnav::mobj::parse(&wrapped).expect("wrapped object parses");
        let _ = crate::bdnav::vm::resolve(&index, &mobjs, &|_| false);
    });
}

#[test]
fn ifo_table_parsers_never_panic() {
    // TT_SRPT, PGCIT (with PTT_SRPT) and PGC parse untrusted IFO bytes; the sweep
    // aims each at a random in-buffer offset as well as offset 0.
    sweep("ifo", b"DVDVIDEO", |b| {
        let off = b.get(8).map_or(0, |&o| o as usize * 16);
        let _ = crate::ifo::parse_tt_srpt(b, off);
        let _ = crate::ifo::parse_pgcit(b, off, off / 2, &[(5, 1), (3, 2), (1, 255)]);
        let _ = crate::ifo::parse_pgc(b, off, 3);
    });
}

#[test]
fn ps_demuxer_feed_never_panics() {
    // Stateful, unlike the others: the demuxer carries a buffer across feeds.
    // Each case is fed to a FRESH demuxer, then a shared one — the shared pass
    // exercises cross-feed state: split start codes, held PES, the carry cap.
    let mut shared = crate::mux::ps::PsDemuxer::new();
    sweep("ps_demux", &[0x00, 0x00, 0x01, 0xBA], |b| {
        let mut fresh = crate::mux::ps::PsDemuxer::new();
        let _ = fresh.feed(b);
        let _ = shared.feed(b);
    });
}

#[test]
fn mkv_lacing_split_never_panics() {
    // All four lacing modes, including the reserved bit pattern. A degenerate
    // fixed lace was a real defect found by audit round 5.
    sweep("mkv_lacing", &[0x00], |b| {
        for lacing in 0u8..=3 {
            let _ = crate::mux::mkvstream::split_lacing(lacing, b);
        }
    });
}

/// The generators must actually differ, or the sweep is one generator run three
/// times and the coverage claim is false.
#[test]
fn the_three_generators_produce_different_inputs() {
    let mut seen: Vec<Vec<u8>> = Vec::new();
    sweep_n("probe", b"MPLS", 1, |b| seen.push(b.to_vec()));
    assert_eq!(seen.len(), 3, "one case per generator");
    assert_ne!(seen[0], seen[1], "random and magic+noise must differ");
    assert_ne!(seen[1], seen[2], "magic+noise and mutate must differ");
    assert!(
        seen[1].starts_with(b"MPLS"),
        "the magic+noise generator must actually carry the magic, or it never \
         reaches the parser body"
    );
}

/// The same seed must replay the same bytes, or a reported failure cannot be
/// reproduced and the harness is worthless as a regression tool.
#[test]
fn a_seed_replays_identically() {
    let mut a = Vec::new();
    let mut b = Vec::new();
    sweep_n("probe", b"MPLS", 4, |x| a.push(x.to_vec()));
    sweep_n("probe", b"MPLS", 4, |x| b.push(x.to_vec()));
    assert_eq!(a, b, "the same seed must produce the same cases");
}

// MEASURES how deep the generators actually reach instead of assuming: a
// generator that never gets past a length/magic check exercises the first
// ten lines and nothing else — the fuzzing equivalent of a test that cannot fail.
#[test]
fn the_generators_actually_reach_the_parser_bodies() {
    // mpls::parse rejects at: len < 40, bad magic, then playlist_start + 10 >
    // len. Anything that returns Ok got all the way through the play-item loop.
    let mut ok = 0usize;
    let mut total = 0usize;
    sweep_n("reach", b"MPLS", 20000, |b| {
        total += 1;
        if crate::mpls::parse(b).is_ok() {
            ok += 1;
        }
    });
    assert!(
        ok > 0,
        "not one of {total} generated cases parsed successfully — the generators \
         are all being rejected at the entry guards, so this harness is testing \
         the guards and nothing behind them"
    );
    println!("mpls reach: {ok}/{total} cases parsed to completion");
}
