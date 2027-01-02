use super::super::command::tests::h;
use super::*;

const JUMP_TT_1: &str = "3002000000010000";

// A VIDEO_TS.IFO whose First Play has these commands, with this title table: the title set and the
// number in it of each title.
fn vmgi(pre: &[&str], titles: &[(u8, u8)]) -> Vec<u8> {
    const PGC: usize = 0x400;
    const TABLE: usize = PGC + 0x100;
    let mut v = vec![0u8; SECTOR_BYTES + TT_SRPT_HEADER_LEN];
    v[..12].copy_from_slice(VMG_MAGIC);
    v[VMGI_FP_PGC_PTR + 2..][..2].copy_from_slice(&(PGC as u16).to_be_bytes());
    v[PGC + PGC_CMD_TBL_PTR..][..2].copy_from_slice(&0x100u16.to_be_bytes());
    v[TABLE + 1] = pre.len() as u8;
    for (i, c) in pre.iter().enumerate() {
        v[TABLE + 8 + i * 8..][..8].copy_from_slice(&h(c));
    }
    v[VMG_TT_SRPT_PTR + 3] = 1;
    v[SECTOR_BYTES + 1] = titles.len() as u8;
    for &(vtsn, vts_ttn) in titles {
        v.extend_from_slice(&[0, 0, 0, 0, 0, 0, vtsn, vts_ttn, 0, 0, 0, 0]);
    }
    v
}

// ADD and MUL stop at 0xFFFF and SUB at 0, a division by 0 and its remainder give 0xFFFF, and an
// operation that is not known does nothing.
#[test]
fn set_ops_saturate_and_divide_by_zero_yields_ffff() {
    for (op, a, b, want) in [
        (SET_MOV, 1, 42, 42),
        (SET_ADD, 42, 10, 52),
        (SET_ADD, 0xFFFF, 1, 0xFFFF),
        (SET_SUB, 52, 2, 50),
        (SET_SUB, 0, 1, 0),
        (SET_MUL, 50, 3, 150),
        (SET_MUL, 0xFFFF, 2, 0xFFFF),
        (SET_DIV, 150, 7, 21),
        (SET_DIV, 21, 0, 0xFFFF),
        (SET_MOD, 21, 5, 1),
        (SET_MOD, 1, 0, 0xFFFF),
        (SET_AND, 0b1100, 0b1010, 0b1000),
        (SET_OR, 0b1000, 0b0011, 0b1011),
        (SET_XOR, 0b1011, 0b1111, 0b0100),
        (13, 4, 99, 4),
    ] {
        let mut vm = Vm::new();
        vm.gprm[2] = a;
        vm.set(2, op, true, b, 0);
        assert_eq!(vm.gprm[2], want, "op {op} on {a}, {b}");
        assert!(!vm.gprm_tainted[2], "op {op}");
    }
}

#[test]
fn swap_exchanges_both_registers() {
    let mut vm = Vm::new();
    vm.gprm[..2].copy_from_slice(&[5, 9]);
    vm.gprm_tainted[0] = true;
    vm.set(0, SET_SWAP, false, 0, 1);
    assert_eq!(vm.gprm[..2], [9, 5]);
    assert_eq!(vm.gprm_tainted[..2], [false, true]);
}

// Only a mov replaces a register's value: every other operation keeps what it has of a system
// register.
#[test]
fn accumulating_ops_keep_a_registers_taint() {
    for op in [3, 4, 5, 6, 7, 9, 10, 11] {
        let mut vm = Vm::new();
        vm.set(0, SET_MOV, false, 0, 0x80 + 20);
        vm.set(0, op, true, 1, 0);
        assert!(vm.reg_tainted(0), "op {op}");
    }
}

// Each compare of 5 with a smaller number, with itself and with a larger one.
#[test]
fn compare_ops_decide_on_ordering() {
    let mut vm = Vm::new();
    vm.gprm[0] = 5;
    for (op, others, want) in [
        (CMP_AND, [2, 5, 8], [false, true, false]),
        (CMP_EQ, [4, 5, 6], [false, true, false]),
        (CMP_NE, [4, 5, 6], [true, false, true]),
        (CMP_GE, [4, 5, 6], [true, true, false]),
        (CMP_GT, [4, 5, 6], [true, false, false]),
        (CMP_LE, [4, 5, 6], [false, true, true]),
        (CMP_LT, [4, 5, 6], [false, false, true]),
        (0, [4, 5, 6], [false; 3]),
    ] {
        let got = others.map(|imm| {
            let compare = Compare {
                op,
                lhs_reg: 0,
                immediate: true,
                imm,
                rhs_reg: 0,
            };
            vm.eval(&compare).0
        });
        assert_eq!(got, want, "op {op}");
    }
}

// What First Play does before it jumps to a title, on a machine whose registers are all 0. Title 9
// is not in the table: a wrong turn gives no title.
#[test]
fn first_play_follows_its_commands_to_a_title() {
    let titles = [(2, 1), (4, 3)];
    for (pre, title) in [
        (&[JUMP_TT_1][..], 1),
        // SetSystem, or a register set to a number.
        (&["4000000000000000", JUMP_TT_1][..], 1),
        (&["7100000603e80000", "3002000000020000"][..], 2),
        // If g0 != g0, title 9; if g0 == g1, title 1.
        (&["3032000000090000", JUMP_TT_1][..], 1),
        (&["3022000000010001"][..], 1),
        // g0 = g1, which comes of no system register; if g0 == g2.
        (&["6100000000010000", "3022000000010002"][..], 1),
        // g0 is set if a system register says so, and nothing goes by g0.
        (&["7120800000050000", JUMP_TT_1][..], 1),
        // g0 = a system register, then g0 = 0; if g0 == g1.
        (
            &["6100000000940000", "7100000000000000", "3022000000010001"][..],
            1,
        ),
        // g3 = 5, and not as a counter; if g3 == g3.
        (&["5300000500030000", "3022000000010303"][..], 1),
        // g1 = 9; g2 = 9, or g2 = g1, with its mode; if g2 == g1.
        (
            &["7100000100090000", "5300000900020000", "3022000000010201"][..],
            1,
        ),
        (
            &["7100000100090000", "4300000100020000", "3022000000010201"][..],
            1,
        ),
        // To line 3; to line 0, which is none.
        (&["0001000000000003", "3002000000090000", JUMP_TT_1][..], 1),
        (&["0001000000000000", JUMP_TT_1][..], 1),
    ] {
        let (vtsn, vts_ttn) = titles[usize::from(title) - 1];
        let want = FirstPlay {
            title,
            vtsn,
            vts_ttn,
        };
        assert_eq!(first_play(&vmgi(pre, &titles)), Some(want), "{pre:?}");
    }
}

// What ends in a menu, goes by something only the player knows, or comes to no title of the table.
#[test]
fn first_play_abstains_where_it_cannot_follow() {
    for pre in [
        &[][..],
        // Break, Exit, JumpSS to a menu, LinkPGCN.
        &["0002000000000000", JUMP_TT_1][..],
        &["3001000000000000", JUMP_TT_1][..],
        &["3006000101830000", JUMP_TT_1][..],
        &["2004000000000001", JUMP_TT_1][..],
        // A set that also links: LinkTailPGC twice, LinkPGCN, and LinkNoLink, which ends the list
        // too.
        &["7101000000010002", JUMP_TT_1][..],
        &["4001000000000002", JUMP_TT_1][..],
        &["7104000000000005", JUMP_TT_1][..],
        &["7101000000010000", JUMP_TT_1][..],
        // A jump or a goto that a system register decides over, directly or through g0.
        &["3022000000018000"][..],
        &["0021008000000002", JUMP_TT_1][..],
        &["6100000000940000", "3022000000010001"][..],
        // g0 and g1 change places if a system register says so; if g1 == g1.
        &["6220800000010000", "3022000000010101"][..],
        // g3 counts time, also where the command's own compare is false; if g3 == g3.
        &["5300000500830000", "3022000000010303"][..],
        &["5330000500830000", "3022000000010303"][..],
        // To itself for ever, and past the last line.
        &["0001000000000001"][..],
        &["0001000000000009", JUMP_TT_1][..],
        // g3 = 5, where a system register says so; if g3 == g3.
        &["5320000500038000", "3022000000010303"][..],
        // Titles 0 and 9.
        &["3002000000000000"][..],
        &["3002000000090000"][..],
    ] {
        let titles = [(2, 1), (3, 1)];
        assert_eq!(first_play(&vmgi(pre, &titles)), None, "{pre:?}");
    }
    // Title 1 is in no title set, or has no number there.
    for title in [(0, 1), (1, 0)] {
        assert_eq!(first_play(&vmgi(&[JUMP_TT_1], &[title])), None);
    }
}

#[test]
fn a_random_number_is_not_known() {
    let mut vm = Vm::new();
    vm.set(0, SET_RND, true, 1, 0);
    assert!(vm.reg_tainted(0));
}

#[test]
fn a_damaged_ifo_abstains() {
    let whole = vmgi(&[JUMP_TT_1], &[(2, 1)]);
    for cut in 0..whole.len() {
        assert_eq!(first_play(&whole[..cut]), None, "{cut}");
    }
    let mut magic = whole.clone();
    magic[0] = b'X';
    assert_eq!(first_play(&magic), None);
    // No title table: the start of the file is none.
    let mut none = whole.clone();
    none[VMG_TT_SRPT_PTR + 3] = 0;
    none[14..16].fill(1);
    assert_eq!(first_play(&none), None);
    // A title table far behind the end.
    let mut far = whole;
    far[VMG_TT_SRPT_PTR..VMG_TT_SRPT_PTR + 4].fill(0xFF);
    assert_eq!(first_play(&far), None);
}

// The commands behind those of First Play are for its end, and what is behind the titles is none.
#[test]
fn only_the_stated_commands_and_titles_count() {
    let mut v = vmgi(&["0000000000000000", JUMP_TT_1], &[(2, 1)]);
    assert!(first_play(&v).is_some());
    v[0x401 + 0x100] = 1;
    assert_eq!(first_play(&v), None);

    let mut v = vmgi(&["3002000000020000"], &[(2, 1), (3, 1)]);
    assert!(first_play(&v).is_some());
    v[SECTOR_BYTES + 1] = 1;
    assert_eq!(first_play(&v), None);
}
