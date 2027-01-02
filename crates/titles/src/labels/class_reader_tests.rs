use super::*;
use crate::sweep::sweep;

// Magic and versions of a class with `count - 1` pool slots, its `pool`, and `tail`.
fn class_bytes(count: u16, pool: &[u8], tail: &[u8]) -> Vec<u8> {
    let mut out = vec![0xCA, 0xFE, 0xBA, 0xBE, 0, 0, 0, 0x34];
    out.extend(count.to_be_bytes());
    out.extend(pool);
    out.extend(tail);
    out
}

// Access flags, this, super, and no interfaces, fields, methods or attributes.
const EMPTY_BODY: [u8; 14] = [0; 14];

// An attacker states the lengths: one that would wrap an offset is refused, and nothing is consumed.
#[test]
fn the_reader_gives_only_bytes_that_are_there() {
    let data = [0xAB, 0xCD, 0, 0, 0x05, 0x39];
    let mut r = Reader(&data);
    assert_eq!(r.u16(), Some(0xABCD));
    assert!(r.slice(usize::MAX).is_none() && r.slice(5).is_none());
    assert_eq!(r.u32(), Some(1337));
    assert!(r.u16().is_none() && r.u32().is_none());
    assert_eq!(Reader(&data).slice(6), Some(&data[..]));
    assert!(Reader(&data[..1]).u16().is_none());
    assert!(Reader(&data[..3]).u32().is_none());
}

#[test]
fn a_malformed_class_is_refused() {
    let whole = class_bytes(1, &[], &EMPTY_BODY);
    assert!(ClassFile::parse(&whole).is_some());
    for end in 0..whole.len() {
        assert!(ClassFile::parse(&whole[..end]).is_none(), "cut at {end}");
    }
    let mut magic = whole;
    magic[..4].copy_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
    let interfaces = [0, 0, 0, 0, 0, 0, 0xFF, 0xFF];
    for (what, bytes) in [
        ("another magic", magic),
        ("no class", b"\x00\x01\x02\x03DEAD".to_vec()),
        // Bytes behind the tag, so that skipping it would not merely run out of input.
        ("an unknown pool tag", class_bytes(2, &[99], &[0; 32])),
        ("a cut text", class_bytes(2, b"\x01\x00\x0ahi!", &[])),
        ("a pool count past the end", class_bytes(0xFFFF, &[], &[])),
        ("interfaces past the end", class_bytes(1, &[], &interfaces)),
    ] {
        assert!(ClassFile::parse(&bytes).is_none(), "{what}");
    }
}

#[test]
fn modified_utf8_decodes_or_is_refused() {
    for (bytes, want) in [
        (&b"English"[..], Some("English")),
        (&[0xC0, 0x80], Some("\0")),
        (&[0x00], None),
        (&[0xC3, 0xA9], Some("é")),
        (&[0xE3, 0x81, 0x82], Some("\u{3042}")),
        // Each continuation byte is checked.
        (&[0xE3, 0x01, 0x82], None),
        (&[0xE3, 0x81, 0x01], None),
        // U+1F600 as two surrogates of 3 bytes, then halves without their other one.
        (&[0xED, 0xA0, 0xBD, 0xED, 0xB8, 0x80], Some("\u{1F600}")),
        (&[0xED, 0xA0, 0xBD], Some("\u{FFFD}")),
        (&[0xED, 0xB8, 0x80], Some("\u{FFFD}")),
        (&[0xED, 0xA0, 0xBD, b'a'], Some("\u{FFFD}a")),
        (
            &[0xED, 0xA0, 0xBD, 0xED, 0xA0, 0xBD],
            Some("\u{FFFD}\u{FFFD}"),
        ),
    ] {
        assert_eq!(decode_modified_utf8(bytes).as_deref(), want, "{bytes:x?}");
    }
    sweep("modified_utf8", &[], |b| {
        let _ = decode_modified_utf8(b);
    });
}

#[test]
fn instruction_size_of_fixed_opcodes() {
    for (code, want) in [
        (&[BIPUSH, 5][..], 2),
        (&[SIPUSH, 0, 5], 3),
        (&[GETSTATIC, 0, 1], 3),
        (&[NEW, 0, 1], 3),
        (&[INVOKEINTERFACE, 0, 1, 2, 0], 5),
        (&[WIDE, ILOAD, 0, 1], 4),
        (&[WIDE, IINC, 0, 1, 0, 5], 6),
    ] {
        assert_eq!(instruction_size(code, 0), Some(want), "{code:x?}");
    }
}

// A switch at `pc`: padding, a default offset, `words` and a table of `entries` bytes.
fn switch(opcode: u8, pc: usize, words: &[i32], entries: usize) -> Vec<u8> {
    let mut code = vec![0u8; pc];
    code.push(opcode);
    code.resize(code.len().next_multiple_of(4) + 4, 0);
    code.extend(words.iter().flat_map(|w| w.to_be_bytes()));
    code.resize(code.len() + entries, 0);
    code
}

#[test]
fn instruction_size_of_switches_depends_on_the_table_and_the_padding() {
    for pc in 0usize..8 {
        let padding = [3, 2, 1, 0][pc % 4];
        for (low, high, offsets) in [(0, 0, 1), (0, 1, 2), (1, 4, 4)] {
            let code = switch(TABLESWITCH, pc, &[low, high], 4 * offsets);
            let want = 1 + padding + 12 + 4 * offsets;
            assert_eq!(instruction_size(&code, pc), Some(want), "{low}..{high}");
        }
        for pairs in 1..=3 {
            let code = switch(LOOKUPSWITCH, pc, &[pairs as i32], 8 * pairs);
            let want = 1 + padding + 8 + 8 * pairs;
            assert_eq!(instruction_size(&code, pc), Some(want), "{pairs} pairs");
        }
    }
}

fn opcodes(code: &[u8]) -> Vec<u8> {
    let attr = CodeAttribute { max_stack: 1, code };
    attr.instructions().map(|i| i.opcode).collect()
}

#[test]
fn instructions_end_at_the_first_malformed_one() {
    assert_eq!(opcodes(&[LDC, 1, AASTORE, RETURN]), [LDC, AASTORE, RETURN]);
    assert_eq!(opcodes(&[NOP, LDC]), [NOP], "a cut operand");
    // Tables far larger than the code, whose sizes overflow 32 bits.
    for (opcode, words) in [
        (TABLESWITCH, &[i32::MIN, 0][..]),
        (TABLESWITCH, &[0, i32::MAX]),
        (TABLESWITCH, &[i32::MIN, i32::MAX]),
        (TABLESWITCH, &[-1, i32::MAX]),
        (LOOKUPSWITCH, &[i32::MAX]),
    ] {
        assert!(
            opcodes(&switch(opcode, 0, words, 0)).is_empty(),
            "{words:?}"
        );
    }
}

#[test]
fn instruction_size_never_panics() {
    for op in 0u8..=255 {
        for tail_len in [0u8, 1, 2, 3, 7, 16, 32] {
            let mut code = vec![op];
            code.extend((0..tail_len).map(|i| i.wrapping_mul(31)));
            let _ = instruction_size(&code, 0);
        }
    }
}

#[test]
fn cp_index_is_the_operand_of_an_opcode_that_has_one() {
    for (opcode, operands, want) in [
        (LDC, &[0x42][..], Some(0x42)),
        (LDC_W, &[0x01, 0x23], Some(0x0123)),
        (NEW, &[0x00, 0x10], Some(0x0010)),
        (AASTORE, &[], None),
    ] {
        let insn = Instruction {
            pc: 0,
            opcode,
            operands,
        };
        assert_eq!(insn.cp_index(), want, "{opcode:#x}");
    }
}

#[test]
fn the_pool_resolves_names_of_the_right_kind_only() {
    // 1 `A`, 2 `m`, 3 `()V`, 4 Class A, 5 NameAndType m ()V, then a field and the two methods.
    let mut pool =
        b"\x01\x00\x01A\x01\x00\x01m\x01\x00\x03()V\x07\x00\x01\x0c\x00\x02\x00\x03".to_vec();
    for tag in [9, 10, 11] {
        pool.extend([tag, 0, 4, 0, 5]);
    }
    let mut body = EMPTY_BODY;
    body[3] = 4; // this class
    let mut class = ClassFile::parse(&class_bytes(9, &pool, &body)).expect("class");
    assert_eq!(class.this_class_name(), Some("A"));
    class.this_class = 1;
    assert_eq!(class.this_class_name(), None, "a text is no class");
    let pool = class.constant_pool;
    for index in 6..=8 {
        let m = pool.member_ref(index).expect("member");
        assert_eq!((m.class_name, m.name, m.descriptor), ("A", "m", "()V"));
    }
    assert!(pool.member_ref(5).is_none());
    assert_eq!((pool.utf8(2), pool.utf8(4)), (Some("m"), None));
    assert!(pool.get(9999).is_none() && pool.utf8(9999).is_none());
    assert!(pool.class_name(9999).is_none() && pool.member_ref(9999).is_none());
}

// A wrong size or slot count would move every entry behind it.
#[test]
fn pool_entries_no_label_reads_are_stepped_over() {
    for (tag, size, slots) in [
        (4, 4, 1),
        (5, 8, 2),
        (6, 8, 2),
        (15, 3, 1),
        (16, 2, 1),
        (17, 4, 1),
        (18, 4, 1),
        (19, 2, 1),
        (20, 2, 1),
    ] {
        let mut pool = vec![tag];
        pool.resize(1 + size, 0x11);
        pool.extend(b"\x01\x00\x06marker");
        let bytes = class_bytes(2 + slots, &pool, &EMPTY_BODY);
        let pool = ClassFile::parse(&bytes).expect("class").constant_pool;
        assert_eq!(pool.iter().count(), usize::from(2 + slots), "tag {tag}");
        assert_eq!(pool.utf8(1 + slots), Some("marker"), "tag {tag}");
        assert_eq!(pool.utf8(slots), None, "tag {tag}");
    }
}

// JVMS §4.7.3: code_length must be less than 65536.
#[test]
fn code_is_as_long_as_it_says_and_below_the_jvm_limit() {
    for (stated, given, ok) in [
        (65_535, 65_535, true),
        (65_536, 65_536, false),
        (0x100, 2, false),
        (u32::MAX, 2, false),
    ] {
        let mut body = vec![0u8; 4]; // max_stack, max_locals
        body.extend(stated.to_be_bytes());
        body.resize(8 + given, 0);
        let method = Member {
            name_index: 0,
            code: Some(body),
        };
        assert_eq!(method.code().is_some(), ok, "{stated} of {given}");
    }
}

// A class whose pool holds only `Code` (index 1), with one field or method carrying `attributes`.
fn class_with_member(method: bool, attributes: &[(u16, &[u8])]) -> Vec<u8> {
    let mut body = vec![0; 8]; // access, this, super, interfaces_count
    if method {
        body.extend([0, 0]); // fields_count
    }
    body.extend([0, 1, 0, 0, 0, 0, 0, 0]); // count, access, name, descriptor
    body.extend((attributes.len() as u16).to_be_bytes());
    for (name, info) in attributes {
        body.extend(name.to_be_bytes());
        body.extend((info.len() as u32).to_be_bytes());
        body.extend(*info);
    }
    if !method {
        body.extend([0, 0]); // methods_count
    }
    body.extend([0, 0]); // class attributes_count
    class_bytes(2, b"\x01\x00\x04Code", &body)
}

#[test]
fn attributes_no_label_reads_cost_no_memory() {
    let (x, none): (&[u8], &[u8]) = (b"x", b"");
    let (junk, empty) = (vec![(0, x); 65_535], vec![(1, none); 65_535]);
    for (method, attributes) in [(false, junk), (true, empty)] {
        let bytes = class_with_member(method, &attributes);
        let held = ClassFile::parse(&bytes).expect("class").heap_bytes();
        assert!(held <= bytes.len(), "held {held} for {}", bytes.len());
    }
    // max_stack, max_locals, code_length, code.
    let first: &[u8] = &[0, 0, 0, 0, 0, 0, 0, 1, 0xB1];
    let second: &[u8] = &[0, 0, 0, 0, 0, 0, 0, 1, 0x00];
    let bytes = class_with_member(true, &[(0, x), (1, first), (1, second)]);
    let class = ClassFile::parse(&bytes).expect("class");
    assert_eq!(class.methods[0].code().expect("code").code, [0xB1]);
}
