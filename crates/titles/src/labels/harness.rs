//! No label parser panics on untrusted bytes: each returns an answer or none.

use super::class_reader::ClassFile;
use crate::sweep::sweep;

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
fn walk_class(class: &ClassFile) -> bool {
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
            let mut budget = super::jar::PARSE_INFLATE_BUDGET;
            super::jar::for_each_class_budgeted(&mut archive, &mut budget, |_, _| {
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
    use super::deluxe::{MasterEnum, MasterEnumTable, decode_binding_class};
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
        let _ = super::fox::labels_from_dcx(&text);
    });
}
