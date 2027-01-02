use super::*;

// A command from its 16 hexadecimal digits.
pub(crate) fn h(s: &str) -> [u8; 8] {
    u64::from_str_radix(s, 16).unwrap().to_be_bytes()
}

// A set also links for each code from LinkPGCN to LinkCN, and for a sub-operation that exists.
#[test]
fn set_commands_link_for_the_link_codes() {
    for (hex, link) in [
        ("7101000000010010", true),
        ("7101000000010011", false),
        ("7103000000000001", false),
        ("7104000000000001", true),
        ("7105000000000001", true),
        ("7106000000000001", true),
        ("7107000000000001", true),
        ("7108000000000001", false),
    ] {
        assert_eq!(decode(&h(hex)).link, link, "{hex}");
    }
}

#[test]
fn commands_decode() {
    let root = Instr::JumpSsVtsm {
        vts: 1,
        ttn: 1,
        menu: 3,
    };
    for (hex, want) in [
        // It sets the parental level and goes to a line.
        ("0003000000000005", Instr::Goto { line: 5 }),
        ("3002000000010000", Instr::JumpTt { ttn: 1 }),
        ("3005000200010000", Instr::JumpVtsPtt { ttn: 1, pttn: 2 }),
        ("3006000101830000", root),
        ("2000000000000000", Instr::Nop),
        ("2001000000000010", Instr::LinkSub { sub: 0x10 }),
        ("2004000000000025", Instr::LinkPgcn { pgcn: 37 }),
        ("2006000000001401", Instr::LinkPgn { pgn: 1 }),
    ] {
        let got = decode(&h(hex));
        assert_eq!((got.instr, got.compare), (want, None), "{hex}");
    }
}

#[test]
fn setgprm_immediate_mov() {
    let got = decode(&h("7100000603e80000")).instr;
    assert!(
        matches!(
            got,
            Instr::SetGprm {
                reg: 6,
                op: 1,
                immediate: true,
                imm: 1000,
                ..
            }
        ),
        "{got:?}"
    );
}

// Each family has its operands in other bytes. A register is in the low byte of the field that may
// also hold a number.
#[test]
fn compares_take_their_operands_by_family() {
    for (hex, lhs_reg, immediate, rhs) in [
        ("20a6000000020002", 0, true, 2),
        ("20260003aa050002", 3, false, 5),
        ("712002000000bb07", 2, false, 7),
        ("3022000000050607", 6, false, 7),
    ] {
        let got = decode(&h(hex)).compare.expect("a compare");
        assert_eq!((got.op, got.lhs_reg), (2, lhs_reg), "{hex}");
        assert_eq!(got.immediate, immediate, "{hex}");
        let right = match immediate {
            true => got.imm,
            false => got.rhs_reg.into(),
        };
        assert_eq!(right, rhs, "{hex}");
    }
}
