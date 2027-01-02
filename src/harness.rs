//! Seeded robustness harness for the untrusted-input parsers.
//!
//! Every parser reached from here takes bytes that came off a disc, and this
//! crate's primary boundary is that the disc is untrusted: a malformed,
//! damaged or hostile image must never crash the library. These tests assert
//! exactly that: **the parser returns `Ok` or `Err`, and never panics.**
//! The parsers of `crates/titles` have theirs there.

#![cfg(test)]

use crate::sweep::{sweep, sweep_n};

#[test]
fn udf_name_parse_never_panics() {
    // No magic: the compression ID is the first byte and every value is legal
    // input to reject, so the "magic" is a byte the sweep will mutate anyway.
    sweep("udf_name", &[8], |b| {
        let _ = crate::udf::parse_udf_name(b);
    });
}

#[test]
fn aacs_file_parsers_never_panic() {
    use crate::aacs::{cci, inf, mkb};
    // One block of Basic CCI, so the sweep reaches its data.
    let mut usage = vec![0u8; 16];
    usage[1] = 1;
    usage.extend([1, 1, 1, 0, 0, 0x84]);
    sweep("aacs_usage", &usage, |b| {
        let _ = cci::parse_cps_unit_usage(b, mkb::AacsVersion::V10);
    });
    sweep("aacs_cert", &[0x00, 0x80], |b| {
        let _ = inf::parse_content_cert(b);
    });
    // Version record, then a Host Revocation List of 48 bytes.
    let mut lists = vec![0x10, 0, 0, 12, 0, 4, 0x10, 3, 0, 0, 0, 68];
    lists.extend([0x21, 0, 0, 48, 0, 0, 0, 1, 0, 0, 0, 1]);
    sweep("aacs_revocation", &lists, |b| {
        let _ = mkb::host_revocation_list(b);
        let _ = mkb::drive_revocation_list(b);
        let _ = mkb::host_is_revoked(b, &[0, 0, 0, 0, 0, 5]);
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
    // All four lacing modes, including the reserved bit pattern.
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
