use super::super::index::{Index, PlaybackObj};
use super::super::mobj::{self, tests::build, tests::cmd};
use super::*;

fn play_pl(id: u16) -> [u8; 12] {
    // op_cnt=1, grp=BRANCH(0), sub_grp=PLAY(2), branch_opt=PLAY_PL(0), imm dst.
    cmd((1 << 5) | 2, 0x80, 0, 0, id as u32, 0)
}
fn jump_object(obj: u16) -> [u8; 12] {
    // grp=BRANCH(0), sub_grp=JUMP(1), branch_opt=JUMP_OBJECT(0), imm dst.
    cmd((1 << 5) | 1, 0x80, 0, 0, obj as u32, 0)
}
fn jump_title(title: u16) -> [u8; 12] {
    // sub_grp=JUMP(1), branch_opt=JUMP_TITLE(1), imm dst.
    cmd((1 << 5) | 1, 0x81, 0, 0, title as u32, 0)
}
fn call_object(obj: u16) -> [u8; 12] {
    // sub_grp=JUMP(1), branch_opt=CALL_OBJECT(0x02), imm dst.
    cmd((1 << 5) | 1, 0x82, 0, 0, obj as u32, 0)
}
fn call_title(title: u16) -> [u8; 12] {
    // sub_grp=JUMP(1), branch_opt=CALL_TITLE(0x03), imm dst.
    cmd((1 << 5) | 1, 0x83, 0, 0, title as u32, 0)
}
fn set_move_gpr(reg: u16, imm: u16) -> [u8; 12] {
    // grp=SET(2), sub_grp=SET(0), set_opt=MOVE(1); dst=reg (GPR), imm src.
    // op_cnt=2, imm_op2=1 (src immediate), imm_op1=0 (dst is a register).
    cmd((2 << 5) | (2 << 3), 0x40, 0, 0x01, reg as u32, imm as u32)
}
fn play_pl_reg(reg: u16) -> [u8; 12] {
    // PLAY_PL with dst = GPR[reg] (op_cnt=1, imm_op1=0).
    cmd((1 << 5) | 2, 0x00, 0, 0, reg as u32, 0)
}

fn idx(first: PlaybackObj, titles: Vec<PlaybackObj>) -> Index {
    Index {
        first_play: first,
        top_menu: PlaybackObj::BdJ,
        titles,
    }
}

#[test]
fn resolves_immediate_playpl() {
    // First-Play HDMV obj0 → JumpObject 1 → PlayPL 11.
    let d = build(&[&[jump_object(1)], &[play_pl(11)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|id| id == 11), Some(11));
}

#[test]
fn skips_non_feature_playpl_then_returns_feature() {
    // Autoplay chain: logo PlayPL 99 (not a candidate) → feature PlayPL 1.
    let d = build(&[&[play_pl(99), play_pl(1)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    // Only 1 is a feature candidate; 99 is a logo.
    assert_eq!(resolve(&index, &mobjs, &|id| id == 1), Some(1));
}

#[test]
fn call_object_follows_the_play_path_like_jump_object() {
    // First-Play HDMV obj0 → CallObject 1 → PlayPL 11. CallObject follows
    // the same target as JumpObject for feature resolution.
    let d = build(&[&[call_object(1)], &[play_pl(11)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|id| id == 11), Some(11));
}

#[test]
fn call_title_resolves_through_the_index_like_jump_title() {
    // CallTitle 1 → titles[0] = HDMV obj 2 (which PlayPLs 42); obj 1 plays 7.
    let d = build(&[&[call_title(1)], &[play_pl(7)], &[play_pl(42)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(
        PlaybackObj::Hdmv { id_ref: 0 },
        vec![PlaybackObj::Hdmv { id_ref: 2 }],
    );
    assert_eq!(resolve(&index, &mobjs, &|id| id == 7 || id == 42), Some(42));
}

#[test]
fn abstains_when_first_play_jumps_to_bdj_title() {
    // First-Play computes a title number in GPR1 and jumps to it; title 2 is BD-J. Every
    // wrong decode of the MOVE or the jump reaches a PlayPL instead.
    let cmp = cmd((2 << 5) | (1 << 3), 0x40, 0x02, 0, 1, 2); // g1 == 2
    let jump = cmd((1 << 5) | 1, 0x01, 0, 0, 1, 0); // JumpTitle GPR1
    let d = build(&[
        &[cmp, play_pl(802), set_move_gpr(1, 2), jump, play_pl(803)],
        &[play_pl(800)],
        &[play_pl(801)],
    ]);
    let mobjs = mobj::parse(&d).unwrap();
    let title = PlaybackObj::Hdmv { id_ref: 1 };
    let index = Index {
        first_play: PlaybackObj::Hdmv { id_ref: 0 },
        top_menu: PlaybackObj::Hdmv { id_ref: 2 },
        titles: vec![title, PlaybackObj::BdJ, title],
    };
    assert_eq!(resolve(&index, &mobjs, &|_| true), None);
}

#[test]
fn abstains_when_first_play_is_bdj() {
    let d = build(&[&[play_pl(1)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::BdJ, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|_| true), None);
}

#[test]
fn jumptitle_first_play_is_0xffff_not_n_plus_1() {
    // BD-ROM title numbering: 0 = Top Menu, 0xFFFF = First Play,
    // 1..=N = titles. `N+1` is an INVALID title ref.
    let index = idx(
        PlaybackObj::Hdmv { id_ref: 7 },
        vec![PlaybackObj::Hdmv { id_ref: 1 }],
    );
    let vm = Vm::new(&[], &index);
    assert_eq!(vm.title_obj(0), Some(index.top_menu), "title 0 = Top Menu");
    assert_eq!(
        vm.title_obj(1),
        Some(PlaybackObj::Hdmv { id_ref: 1 }),
        "title 1 = titles[0]"
    );
    assert_eq!(
        vm.title_obj(0xFFFF),
        Some(PlaybackObj::Hdmv { id_ref: 7 }),
        "0xFFFF = First Play (abstained wrongly before the fix)"
    );
    assert_eq!(
        vm.title_obj(2),
        None,
        "N+1 is an invalid title ref, not First Play (resolved wrongly before the fix)"
    );
}

#[test]
fn set_to_psr_is_refused() {
    // SET MOVE to PSR6 must be a no-op (PSR stores are refused by spec).
    // Program: MOVE PSR6<-5; CMP PSR6==5; PlayPL 100 else 200. Refused write
    // keeps PSR6 at 0 -> PlayPL 200; an illegal write would wrongly pick 100.
    let set_psr6 = cmd((2 << 5) | (2 << 3), 0x40, 0, 0x01, 0x8000_0006, 5);
    let cmp_psr6_eq_5 = cmd((2 << 5) | (1 << 3), 0x40, 0x02, 0, 0x8000_0006, 5);
    let d = build(&[&[set_psr6, cmp_psr6_eq_5, play_pl(100), play_pl(200)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(
        resolve(&index, &mobjs, &|id| id == 100 || id == 200),
        Some(200),
        "PSR store must be refused, so the compare is false and 200 is reached"
    );
}

#[test]
fn register_fold_and_cmp_skip_reach_playpl() {
    // SET GPR[3]=7; CMP GPR[3]==7 (true → do NOT skip); PlayPL GPR[3].
    // grp=CMP(1), op_cnt=2, imm_op2=1 (src=7 immediate), cmp_opt=EQ(2); dst=GPR3.
    let cmp_eq_reg = cmd((2 << 5) | (1 << 3), 0x40, 0x02, 0, 3, 0x0000_0007);
    let d = build(&[&[set_move_gpr(3, 7), cmp_eq_reg, play_pl_reg(3), play_pl(999)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    // If the compare wrongly skipped, we'd hit PlayPL 999 instead of 7.
    assert_eq!(resolve(&index, &mobjs, &|id| id == 7 || id == 999), Some(7));
}

#[test]
fn jumptitle_namespace_differs_from_jumpobject() {
    // JumpTitle 1 → titles[0] = HDMV obj 2 (which PlayPLs 42); obj 1 plays 7. Proves
    // title numbers resolve through the index, not as object indices.
    let d = build(&[&[jump_title(1)], &[play_pl(7)], &[play_pl(42)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(
        PlaybackObj::Hdmv { id_ref: 0 },
        vec![PlaybackObj::Hdmv { id_ref: 2 }],
    );
    assert_eq!(resolve(&index, &mobjs, &|id| id == 7 || id == 42), Some(42));
}

// ADD/MUL saturate at 0xFFFFFFFF (libbluray hdmv_vm.c ADD_u32/MUL_u32,
// reverse-engineered player behaviour), like SUB and DIV/MOD by 0 already do.
#[test]
fn add_and_mul_saturate() {
    let set = |opt: u8, reg: u32, imm: u32| cmd((2 << 5) | (2 << 3), 0x40, 0, opt, reg, imm);
    let cmp_eq_0 = |reg: u32| cmd((2 << 5) | (1 << 3), 0x40, 0x02, 0, reg, 0);
    for ops in [
        [set(0x01, 0, 0xffff_ffff), set(0x03, 0, 1)],
        [set(0x01, 0, 0x1_0000), set(0x05, 0, 0x1_0000)],
    ] {
        // A wrap to 0 makes the compare true and plays 1; saturation plays 800.
        let d = build(&[&[ops[0], ops[1], cmp_eq_0(0), play_pl(1), play_pl(800)]]);
        let mobjs = mobj::parse(&d).unwrap();
        let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
        assert_eq!(
            resolve(&index, &mobjs, &|id| id == 1 || id == 800),
            Some(800)
        );
    }
}

#[test]
fn swap_exchanges_two_registers() {
    // MOVE g0=11; MOVE g1=22; SWAP g0<->g1; PlayPL GPR[0]. SWAP: grp=SET(2),
    // sub_grp=SET(0), set_opt=SWAP(2), both operands registers (imm_op*=0).
    let swap01 = cmd((2 << 5) | (2 << 3), 0x00, 0, 0x02, 0, 1);
    let d = build(&[&[
        set_move_gpr(0, 11),
        set_move_gpr(1, 22),
        swap01,
        play_pl_reg(0),
    ]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    let mut vm = Vm::new(&mobjs, &index);
    // After the swap GPR0 holds the old GPR1 (22) and PlayPL plays it.
    assert_eq!(run(&mut vm, 0, &|id| id == 22), Some(22));
    // Full exchange: GPR1 now holds the old GPR0 (11).
    assert_eq!(vm.gpr[1], 11);
}

#[test]
fn non_convergent_self_goto_bails_via_max_steps() {
    // An unconditional GOTO to its own line never reaches a PlayPL: the
    // MAX_STEPS guard must bail (None) rather than loop forever. If the
    // guard were removed this would hang instead of returning.
    let self_goto = cmd(1 << 5, 0x81, 0, 0, 0, 0);
    let d = build(&[&[self_goto]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|_| true), None);
}

#[test]
fn goto_lands_on_its_target_and_break_terminates() {
    // op_cnt=1, grp=BRANCH(0), sub_grp=GOTO(0), imm dst; branch_opt GOTO(1) / BREAK(2).
    let goto = |line: u32| cmd(1 << 5, 0x81, 0, 0, line, 0);
    let brk = cmd(1 << 5, 0x82, 0, 0, 0, 0);
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    // GOTO line 2 jumps over the logo PlayPL 99 (a candidate) to the feature PlayPL 1.
    let d = build(&[&[goto(2), play_pl(99), play_pl(1)]]);
    let mobjs = mobj::parse(&d).unwrap();
    assert_eq!(resolve(&index, &mobjs, &|_| true), Some(1));
    let d = build(&[&[brk, play_pl(1)]]);
    let mobjs = mobj::parse(&d).unwrap();
    assert_eq!(resolve(&index, &mobjs, &|_| true), None);
}

#[test]
fn only_the_play_pl_family_emits_a_playlist() {
    // sub_grp=PLAY(2); branch_opt 3 is Terminate/Link, which never plays dst.
    let d = build(&[&[cmd((1 << 5) | 2, 0x83, 0, 0, 11, 0)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|_| true), None);
}

#[test]
fn setsystem_does_not_execute_as_a_gpr_set() {
    // grp=SET(2), sub_grp=SETSYSTEM(1), set_opt=MOVE(1): must not write GPR5.
    let setsys = cmd((2 << 5) | (2 << 3) | 1, 0x40, 0, 0x01, 5, 77);
    let d = build(&[&[setsys]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    let mut vm = Vm::new(&mobjs, &index);
    assert_eq!(run(&mut vm, 0, &|_| false), None);
    assert_eq!(vm.gpr[5], 0);
}

#[test]
fn swap_immediate_operand_is_not_written_back() {
    // SWAP dst=GPR0 with src=IMMEDIATE 5 (imm_op1=0, imm_op2=1) must refuse
    // writing to the aliased register: GPR[5] stays 77, only GPR0 gets 5.
    // Dropping the `imm_op1`/`imm_op2` guard makes this assertion fail.
    let swap_imm = cmd((2 << 5) | (2 << 3), 0x40, 0, 0x02, 0, 5);
    let d = build(&[&[set_move_gpr(5, 77), swap_imm]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    let mut vm = Vm::new(&mobjs, &index);
    // No PlayPL → program runs off the end (None); inspect registers after.
    assert_eq!(run(&mut vm, 0, &|_| false), None);
    assert_eq!(
        vm.gpr[5], 77,
        "immediate operand must not be a write target"
    );
    assert_eq!(vm.gpr[0], 5, "register operand receives the immediate");
}

// libbluray hdmv_vm.c: BITSET/BITCLR with a bit number >= 32 are no-ops and
// SHL/SHR by >= 32 give 0 (no `& 31` masking).
#[test]
fn bit_ops_and_shifts_past_31_follow_libbluray() {
    let set = |opt: u8, reg: u32, imm: u32| cmd((2 << 5) | (2 << 3), 0x40, 0, opt, reg, imm);
    let d = build(&[&[
        set(0x0c, 0, 32),
        set(0x01, 1, 1),
        set(0x0e, 1, 32),
        set(0x01, 2, 0x8000_0000),
        set(0x0f, 2, 40),
        set(0x01, 3, 0xffff_ffff),
        set(0x0d, 3, 33),
    ]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    let mut vm = Vm::new(&mobjs, &index);
    assert_eq!(run(&mut vm, 0, &|_| false), None);
    assert_eq!(vm.gpr[..4], [0, 0, 0, 0xffff_ffff]);
}

// RND is non-deterministic: a compare on its result abstains.
#[test]
fn compare_on_rnd_result_abstains() {
    let set = |opt: u8, reg: u32, imm: u32| cmd((2 << 5) | (2 << 3), 0x40, 0, opt, reg, imm);
    let cmp_eq = cmd((2 << 5) | (1 << 3), 0x40, 0x02, 0, 0, 5);
    let d = build(&[&[
        set(0x01, 0, 5),
        set(0x08, 0, 10),
        cmp_eq,
        play_pl(1),
        play_pl(800),
    ]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|id| id == 1 || id == 800), None);
}

fn run_gpr0(prog: &[[u8; 12]], gprs: usize) -> Vec<u32> {
    let d = build(&[prog]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    let mut vm = Vm::new(&mobjs, &index);
    assert_eq!(run(&mut vm, 0, &|_| false), None);
    vm.gpr[..gprs].to_vec()
}

fn set_imm(opt: u8, reg: u32, imm: u32) -> [u8; 12] {
    cmd((2 << 5) | (2 << 3), 0x40, 0, opt, reg, imm)
}

// CMP dst(GPR0 = a) against imm b: true falls through to PlayPL 1, false skips to 2.
fn cmp_picks_true(opt: u8, a: u32, b: u32) -> bool {
    let cmp = cmd((2 << 5) | (1 << 3), 0x40, opt, 0, 0, b);
    let d = build(&[&[set_imm(0x01, 0, a), cmp, play_pl(1), play_pl(2)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    resolve(&index, &mobjs, &|id| id == 1 || id == 2) == Some(1)
}

#[test]
fn cmp_ops_ge_gt_le_lt_ne() {
    // (cmp_opt, a, b, expected)
    let cases = [
        (0x04, 5, 5, true),
        (0x04, 4, 5, false),
        (0x04, 6, 5, true),
        (0x05, 5, 5, false),
        (0x05, 6, 5, true),
        (0x05, 4, 5, false),
        (0x06, 5, 5, true),
        (0x06, 6, 5, false),
        (0x06, 4, 5, true),
        (0x07, 5, 5, false),
        (0x07, 4, 5, true),
        (0x07, 6, 5, false),
        (0x03, 5, 5, false),
        (0x03, 5, 6, true),
    ];
    for (opt, a, b, want) in cases {
        assert_eq!(cmp_picks_true(opt, a, b), want, "opt {opt:#x} {a} vs {b}");
    }
}

// libbluray INSN_BC skips the next command when `src & ~dst` is non-zero (commit ea3e318b
// corrected the reversed rule it had before): true iff every bit of src is set in dst.
#[test]
fn cmp_bc_tests_src_bits_are_set_in_dst() {
    for (dst, src, want) in [
        (0b1110, 0b0110, true),
        (0b0100, 0b0110, false),
        (0b0110, 0b1110, false),
        (0, 2, false),
        (6, 2, true),
    ] {
        assert_eq!(
            cmp_picks_true(0x01, dst, src),
            want,
            "dst {dst:#b} src {src:#b}"
        );
    }
}

#[test]
fn set_arithmetic_and_logic_ops() {
    // (set_opt, a, b, expected)
    let cases = [
        (0x03, 2, 3, 5),
        (0x04, 10, 3, 7),
        (0x04, 3, 10, 0),
        (0x05, 2, 3, 6),
        (0x06, 10, 3, 3),
        (0x06, 10, 0, 0xffff_ffff),
        (0x07, 10, 3, 1),
        (0x07, 10, 0, 0xffff_ffff),
        (0x09, 0b1100, 0b1010, 0b1000),
        (0x0a, 0b1100, 0b1010, 0b1110),
        (0x0b, 0b1100, 0b1010, 0b0110),
        (0x0c, 0, 3, 8),
        (0x0d, 0xf, 1, 0xd),
        (0x0e, 1, 4, 16),
        (0x0f, 0x100, 4, 0x10),
    ];
    for (opt, a, b, want) in cases {
        let g = run_gpr0(&[set_imm(0x01, 0, a), set_imm(opt, 0, b)], 1);
        assert_eq!(g[0], want, "set_opt {opt:#x} on {a}, {b}");
    }
}

#[test]
fn branch_or_compare_on_rnd_value_abstains() {
    // GPR0 = RND; then PlayPL GPR0 (branch grp, dst tainted).
    let rnd = set_imm(0x08, 0, 10);
    let d = build(&[&[rnd, play_pl_reg(0), play_pl(1)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|_| true), None);
    // Compare with a clean dst (GPR1) and a tainted register src (GPR0).
    let cmp = cmd((2 << 5) | (1 << 3), 0x00, 0x02, 0, 1, 0);
    let d = build(&[&[rnd, cmp, play_pl(1), play_pl(2)]]);
    let mobjs = mobj::parse(&d).unwrap();
    assert_eq!(resolve(&index, &mobjs, &|_| true), None);
}

#[test]
fn set_from_rnd_source_taints_destination() {
    // GPR0 = RND; GPR1 (clean) += GPR0 (register src); PlayPL GPR1 must abstain.
    let rnd = set_imm(0x08, 0, 10);
    let add = cmd((2 << 5) | (2 << 3), 0x00, 0, 0x03, 1, 0);
    let d = build(&[&[rnd, add, play_pl_reg(1), play_pl(1)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|_| true), None);
}

#[test]
fn playpl_operand_over_16_bits_is_not_a_playlist_id() {
    // 0x1_0001 must not alias playlist 1; the VM falls through to 800.
    let wide = cmd((1 << 5) | 2, 0x80, 0, 0, 0x1_0001, 0);
    let d = build(&[&[wide, play_pl(800)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(
        resolve(&index, &mobjs, &|id| id == 1 || id == 800),
        Some(800)
    );
}

#[test]
fn power_on_psr_defaults_are_visible_to_compares() {
    // (psr, expected power-on value)
    let cases: [(u32, u32); 12] = [
        (0, 1),
        (1, 0xff),
        (3, 1),
        (4, 0xffff),
        (5, 0xffff),
        (6, 0),
        (7, 0),
        (8, 0),
        (20, 2),
        (31, 0x0003_0200),
        (48, 0xffff_ffff),
        (62, 0),
    ];
    for (psr, want) in cases {
        // CMP PSR == want (imm): true plays 1, false plays 2.
        let cmp = cmd((2 << 5) | (1 << 3), 0x40, 0x02, 0, 0x8000_0000 | psr, want);
        let d = build(&[&[cmp, play_pl(1), play_pl(2)]]);
        let mobjs = mobj::parse(&d).unwrap();
        let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
        // The VM itself: `resolve` also varies the player settings.
        let mut vm = Vm::new(&mobjs, &index);
        let got = run(&mut vm, 0, &|id| id == 1 || id == 2);
        assert_eq!(got, Some(1), "PSR{psr} != {want:#x}");
    }
}

// `cmp PSR{psr} == want`, immediate: the next command is skipped when false.
fn cmp_psr_eq(psr: u32, want: u32) -> [u8; 12] {
    cmd((2 << 5) | (1 << 3), 0x40, 0x02, 0, 0x8000_0000 | psr, want)
}

#[test]
fn a_pick_that_depends_on_the_region_abstains() {
    let d = build(&[&[cmp_psr_eq(20, 1), play_pl(800), play_pl(801)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|id| id == 800 || id == 801), None);
}

#[test]
fn a_pick_that_depends_on_the_country_abstains() {
    let d = build(&[&[cmp_psr_eq(19, 0x5553), play_pl(800), play_pl(801)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|id| id == 800 || id == 801), None);
}

#[test]
fn a_pick_that_depends_on_the_language_abstains() {
    let d = build(&[&[cmp_psr_eq(16, 0x65_6e67), play_pl(800), play_pl(801)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|id| id == 800 || id == 801), None);
}

#[test]
fn a_title_jump_sets_the_title_number_register() {
    let d = build(&[
        &[jump_title(1)],
        &[cmp_psr_eq(4, 1), play_pl(800), play_pl(802)],
    ]);
    let mobjs = mobj::parse(&d).unwrap();
    let title = PlaybackObj::Hdmv { id_ref: 1 };
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![title, title]);
    assert_eq!(resolve(&index, &mobjs, &|_| true), Some(800));
}

// BRANCH / JUMP / RESUME, no operands.
fn resume() -> [u8; 12] {
    cmd(1, 0x04, 0, 0, 0, 0)
}

#[test]
fn resume_returns_to_the_command_after_the_call() {
    let d = build(&[&[call_object(1), play_pl(800)], &[resume(), play_pl(900)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|_| true), Some(800));
}

// A setting that only gates a non-feature playlist changes no pick.
#[test]
fn a_compare_that_gates_no_feature_keeps_the_pick() {
    let d = build(&[&[cmp_psr_eq(20, 1), play_pl(99), play_pl(801)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|id| id == 801), Some(801));
}

#[test]
fn resume_without_a_caller_does_nothing() {
    let d = build(&[&[resume(), play_pl(900)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|_| true), Some(900));
}

#[test]
fn a_played_logo_sets_the_playlist_register() {
    let d = build(&[&[play_pl(1), cmp_psr_eq(6, 1), play_pl(800), play_pl(801)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|id| id >= 800), Some(800));
}

#[test]
fn a_language_in_the_first_operand_counts() {
    // CMP 'fra' == PSR16, the immediate first.
    let eq = cmd(
        (2 << 5) | (1 << 3),
        0x80,
        0x02,
        0,
        0x66_7261,
        0x8000_0000 | 16,
    );
    let d = build(&[&[eq, play_pl(800), play_pl(801)]]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|_| true), None);
}

#[test]
fn resume_restores_the_playlist_register() {
    let d = build(&[
        &[call_object(1), cmp_psr_eq(6, 1), play_pl(800), play_pl(801)],
        &[play_pl(1), resume()],
    ]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|id| id >= 800), Some(801));
}

// A call saves the caller's title in PSR36, where the called object may read it.
#[test]
fn a_called_object_sees_its_callers_title() {
    let d = build(&[
        &[jump_title(1)],
        &[call_object(2)],
        &[cmp_psr_eq(36, 1), play_pl(800), play_pl(801)],
    ]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(
        PlaybackObj::Hdmv { id_ref: 0 },
        vec![PlaybackObj::Hdmv { id_ref: 1 }],
    );
    assert_eq!(resolve(&index, &mobjs, &|_| true), Some(800));
}

#[test]
fn a_called_object_sees_its_callers_playlist() {
    let d = build(&[
        &[play_pl(1), call_object(1)],
        &[cmp_psr_eq(38, 1), play_pl(800), play_pl(801)],
    ]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(PlaybackObj::Hdmv { id_ref: 0 }, vec![]);
    assert_eq!(resolve(&index, &mobjs, &|id| id >= 800), Some(800));
}

#[test]
fn resume_clears_the_saved_registers() {
    let d = build(&[
        &[jump_title(1)],
        &[
            call_object(2),
            cmp_psr_eq(36, 0xffff),
            play_pl(800),
            play_pl(801),
        ],
        &[resume()],
    ]);
    let mobjs = mobj::parse(&d).unwrap();
    let index = idx(
        PlaybackObj::Hdmv { id_ref: 0 },
        vec![PlaybackObj::Hdmv { id_ref: 1 }],
    );
    assert_eq!(resolve(&index, &mobjs, &|_| true), Some(800));
}
