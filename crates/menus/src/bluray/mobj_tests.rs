use super::*;

/// Encode one command from its opcode bytes + operands.
pub(crate) fn cmd(b0: u8, b1: u8, b2: u8, b3: u8, dst: u32, src: u32) -> [u8; 12] {
    let mut b = [b0, b1, b2, b3, 0, 0, 0, 0, 0, 0, 0, 0];
    b[4..8].copy_from_slice(&dst.to_be_bytes());
    b[8..12].copy_from_slice(&src.to_be_bytes());
    b
}

pub(crate) fn build(objects: &[&[[u8; 12]]]) -> Vec<u8> {
    let mut d = vec![0u8; 50];
    d[0..4].copy_from_slice(b"MOBJ");
    d[48..50].copy_from_slice(&(objects.len() as u16).to_be_bytes());
    for obj in objects {
        d.extend_from_slice(&[0, 0]);
        d.extend_from_slice(&(obj.len() as u16).to_be_bytes());
        d.extend_from_slice(obj.as_flattened());
    }
    d
}

#[test]
fn rejects_bad_magic_and_truncation() {
    let mut d = build(&[&[cmd((1 << 5) | 2, 0x80, 0, 0, 11, 0)]]);
    assert!(parse(&d).is_some());
    for cut in 0..d.len() {
        assert!(parse(&d[..cut]).is_none(), "{cut}");
    }
    d[0] = b'X';
    assert!(parse(&d).is_none());
}

// Empty objects that are all there, so only the cap can reject them.
#[test]
fn rejects_object_count_over_the_cap() {
    let table = |n: usize| build(&vec![&[][..]; n]);
    assert!(parse(&table(MAX_OBJECTS)).is_some());
    assert!(parse(&table(MAX_OBJECTS + 1)).is_none());
}

#[test]
fn decode_cmd_masks_ignore_reserved_bits() {
    let c = decode_cmd(&cmd(0xFF, 0xFF, 0xF3, 0xE5, 0, 0));
    assert_eq!((c.op_cnt, c.grp, c.sub_grp), (7, 3, 7));
    assert!(c.imm_op1 && c.imm_op2);
    assert_eq!((c.branch_opt, c.cmp_opt, c.set_opt), (0x0f, 0x03, 0x05));
}
