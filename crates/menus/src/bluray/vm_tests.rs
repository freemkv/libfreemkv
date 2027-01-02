use super::super::mobj::{self, tests::build, tests::cmd};
use super::*;

const PSR: u32 = PSR_FLAG;
// What a SET or a CMP does with its operands.
const MOVE: u8 = 0x01;
const SWAP: u8 = 0x02;
const ADD: u8 = 0x03;
const RND: u8 = 0x08;
const EQ: u8 = 0x02;

// A branch to something: a command with one operand, immediate.
fn jump(opt: u8, to: u32) -> [u8; 12] {
    cmd((1 << 5) | 1, 0x80 | opt, 0, 0, to, 0)
}
fn jump_object(obj: u32) -> [u8; 12] {
    jump(0, obj)
}
fn jump_title(title: u32) -> [u8; 12] {
    jump(1, title)
}
fn call_object(obj: u32) -> [u8; 12] {
    jump(2, obj)
}
fn resume() -> [u8; 12] {
    cmd(1, 0x04, 0, 0, 0, 0)
}
fn goto(line: u32) -> [u8; 12] {
    cmd(1 << 5, 0x81, 0, 0, line, 0)
}
fn play_pl(id: u32) -> [u8; 12] {
    cmd((1 << 5) | 2, 0x80, 0, 0, id, 0)
}
fn play_pl_reg(reg: u32) -> [u8; 12] {
    cmd((1 << 5) | 2, 0, 0, 0, reg, 0)
}
// SET and CMP of a register with a number, or with another register.
fn set_imm(opt: u8, reg: u32, imm: u32) -> [u8; 12] {
    cmd((2 << 5) | (2 << 3), 0x40, 0, opt, reg, imm)
}
fn set_reg(opt: u8, reg: u32, src: u32) -> [u8; 12] {
    cmd((2 << 5) | (2 << 3), 0, 0, opt, reg, src)
}
fn cmp_imm(opt: u8, reg: u32, imm: u32) -> [u8; 12] {
    cmd((2 << 5) | (1 << 3), 0x40, opt, 0, reg, imm)
}

fn hdmv(id_ref: u16) -> PlaybackObj {
    PlaybackObj::Hdmv { id_ref }
}

// An index whose First Play is program 0.
fn index(titles: &[PlaybackObj]) -> Index {
    Index {
        first_play: hdmv(0),
        top_menu: PlaybackObj::BdJ,
        titles: titles.to_vec(),
    }
}

fn programs(objects: &[&[[u8; 12]]]) -> Vec<MovieObject> {
    mobj::parse(&build(objects)).unwrap()
}

// What a disc with these programs and titles plays first, among the playlists from `from` on.
fn plays(objects: &[&[[u8; 12]]], titles: &[PlaybackObj], from: u16) -> Option<u16> {
    resolve(&index(titles), &programs(objects), &|id| id >= from)
}

// What one program plays, and the general registers after it, under no other player settings.
fn run_once(program: &[[u8; 12]]) -> (Option<u16>, Vec<u32>) {
    let (mobjs, index) = (programs(&[program]), index(&[]));
    let mut vm = Vm::new(&mobjs, &index);
    let mut left = MAX_STEPS;
    let played = run(&mut vm, 0, &|_| true, MAX_STEPS, &mut left);
    (played.ok(), vm.gpr.to_vec())
}

#[test]
fn resolves_immediate_playpl() {
    let got = plays(&[&[jump_object(1)], &[play_pl(11)]], &[], 0);
    assert_eq!(got, Some(11));
}

// Title 1 is program 2: title numbers go through the index.
#[test]
fn call_title_resolves_through_the_index_like_jump_title() {
    for title in [jump(1, 1), jump(3, 1)] {
        let programs = [&[title][..], &[play_pl(7)][..], &[play_pl(42)][..]];
        assert_eq!(plays(&programs, &[hdmv(2)], 0), Some(42));
    }
}

// First Play computes a title number in a register and jumps to it; title 2 is BD-J. Every wrong
// reading of the MOVE or of the jump reaches a PlayPL.
#[test]
fn abstains_when_first_play_jumps_to_bdj_title() {
    let jump = cmd((1 << 5) | 1, 0x01, 0, 0, 1, 0);
    let first = [
        cmp_imm(EQ, 1, 2),
        play_pl(802),
        set_imm(MOVE, 1, 2),
        jump,
        play_pl(803),
    ];
    let mobjs = programs(&[&first, &[play_pl(800)], &[play_pl(801)]]);
    let index = Index {
        top_menu: hdmv(2),
        ..index(&[hdmv(1), PlaybackObj::BdJ, hdmv(1)])
    };
    assert_eq!(resolve(&index, &mobjs, &|_| true), None);
}

#[test]
fn abstains_when_first_play_is_bdj() {
    let index = Index {
        first_play: PlaybackObj::BdJ,
        ..index(&[])
    };
    assert_eq!(
        resolve(&index, &programs(&[&[play_pl(1)]]), &|_| true),
        None
    );
}

// Title 0 is the Top Menu and 0xFFFF First Play; one past the last title is none.
#[test]
fn title_numbers_name_the_objects_of_the_index() {
    let index = index(&[hdmv(1)]);
    let vm = Vm::new(&[], &index);
    for (title, want) in [
        (0, Some(PlaybackObj::BdJ)),
        (1, Some(hdmv(1))),
        (2, None),
        (0xFFFF, Some(hdmv(0))),
    ] {
        assert_eq!(vm.title_obj(title), want, "{title}");
    }
}

// Programs cannot set a player register: PSR6 stays 0.
#[test]
fn set_to_psr_is_refused() {
    let program = [
        set_imm(MOVE, PSR | 6, 5),
        cmp_imm(EQ, PSR | 6, 5),
        play_pl(100),
        play_pl(200),
    ];
    assert_eq!(plays(&[&program], &[], 0), Some(200));
}

#[test]
fn swap_exchanges_two_registers() {
    let program = [
        set_imm(MOVE, 0, 11),
        set_imm(MOVE, 1, 22),
        set_reg(SWAP, 0, 1),
        play_pl_reg(0),
    ];
    let (played, gpr) = run_once(&program);
    assert_eq!(played, Some(22));
    assert_eq!(gpr[1], 11);
}

// The number in a SWAP is not the register of that number.
#[test]
fn swap_immediate_operand_is_not_written_back() {
    let (_, gpr) = run_once(&[set_imm(MOVE, 5, 77), set_imm(SWAP, 0, 5)]);
    assert_eq!((gpr[0], gpr[5]), (5, 77));
}

// A program that never ends is stopped.
#[test]
fn non_convergent_self_goto_bails_via_max_steps() {
    assert_eq!(plays(&[&[goto(0)]], &[], 0), None);
}

#[test]
fn goto_lands_on_its_target_and_break_terminates() {
    let program = [goto(2), play_pl(99), play_pl(1)];
    assert_eq!(plays(&[&program], &[], 0), Some(1));
    let stop = cmd(1 << 5, 0x82, 0, 0, 0, 0);
    assert_eq!(plays(&[&[stop, play_pl(1)]], &[], 0), None);
}

// Of the PLAY commands, number 3 stops or links and plays nothing.
#[test]
fn only_the_play_pl_family_emits_a_playlist() {
    let stop = cmd((1 << 5) | 2, 0x83, 0, 0, 11, 0);
    assert_eq!(plays(&[&[stop]], &[], 0), None);
}

#[test]
fn setsystem_does_not_execute_as_a_gpr_set() {
    let system = cmd((2 << 5) | (2 << 3) | 1, 0x40, 0, MOVE, 5, 77);
    assert_eq!(run_once(&[system]).1[5], 0);
}

// A playlist number has 16 bits: 0x1_0001 is not playlist 1.
#[test]
fn playpl_operand_over_16_bits_is_not_a_playlist_id() {
    let program = [play_pl(0x1_0001), play_pl(800)];
    assert_eq!(plays(&[&program], &[], 0), Some(800));
}

#[test]
fn compare_ops_run_the_next_command_when_true() {
    for (opt, a, b, want) in [
        // BC: each bit of the second operand is set in the first.
        (0x01, 0b1110, 0b0110, true),
        (0x01, 0b0100, 0b0110, false),
        (0x01, 0b0110, 0b1110, false),
        (0x01, 0, 2, false),
        (0x01, 6, 2, true),
        (0x03, 5, 5, false),
        (0x03, 5, 6, true),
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
    ] {
        let program = [
            set_imm(MOVE, 0, a),
            cmp_imm(opt, 0, b),
            play_pl(1),
            play_pl(2),
        ];
        let got = plays(&[&program], &[], 0);
        let want = if want { 1 } else { 2 };
        assert_eq!(got, Some(want), "opt {opt:#x}: {a}, {b}");
    }
}

// Nothing wraps, a division by 0 gives all ones, and a bit number or shift count past 31 is not cut
// to five bits.
#[test]
fn set_arithmetic_and_logic_ops() {
    const ONES: u32 = 0xffff_ffff;
    for (opt, a, b, want) in [
        (0x03, 2, 3, 5),
        (0x03, ONES, 1, ONES),
        (0x04, 10, 3, 7),
        (0x04, 3, 10, 0),
        (0x05, 2, 3, 6),
        (0x05, 0x1_0000, 0x1_0000, ONES),
        (0x06, 10, 3, 3),
        (0x06, 10, 0, ONES),
        (0x07, 10, 3, 1),
        (0x07, 10, 0, ONES),
        (0x09, 0b1100, 0b1010, 0b1000),
        (0x0a, 0b1100, 0b1010, 0b1110),
        (0x0b, 0b1100, 0b1010, 0b0110),
        (0x0c, 0, 3, 8),
        (0x0c, 0, 32, 0),
        (0x0d, 0xf, 1, 0xd),
        (0x0d, ONES, 33, ONES),
        (0x0e, 1, 4, 16),
        (0x0e, 1, 32, 0),
        (0x0f, 0x100, 4, 0x10),
        (0x0f, 0x8000_0000, 40, 0),
    ] {
        let (_, gpr) = run_once(&[set_imm(MOVE, 0, a), set_imm(opt, 0, b)]);
        assert_eq!(gpr[0], want, "set_opt {opt:#x} on {a}, {b}");
    }
}

// A random number is not known, nor what is computed from it: no compare or play goes by it.
#[test]
fn a_pick_that_depends_on_a_random_number_abstains() {
    let rnd = set_imm(RND, 0, 10);
    let cmp_regs = cmd((2 << 5) | (1 << 3), 0, EQ, 0, 1, 0);
    for program in [
        &[rnd, cmp_imm(EQ, 0, 5), play_pl(1), play_pl(2)][..],
        &[rnd, cmp_regs, play_pl(1), play_pl(2)][..],
        &[rnd, play_pl_reg(0), play_pl(1)][..],
        &[rnd, set_reg(ADD, 1, 0), play_pl_reg(1), play_pl(1)][..],
        &[rnd, set_imm(ADD, 0, 1), play_pl_reg(0), play_pl(1)][..],
        &[rnd, set_reg(SWAP, 1, 0), play_pl_reg(1), play_pl(1)][..],
        &[rnd, set_reg(SWAP, 0, 1), play_pl_reg(1), play_pl(1)][..],
    ] {
        assert_eq!(plays(&[program], &[], 0), None, "{program:?}");
    }
}

#[test]
fn power_on_psr_defaults_are_visible_to_compares() {
    for (psr, want) in [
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
    ] {
        let program = [cmp_imm(EQ, PSR | psr, want), play_pl(1), play_pl(2)];
        assert_eq!(run_once(&program).0, Some(1), "PSR{psr} != {want:#x}");
    }
}

// The region, the country and the language are the player's. A language may be the first operand.
#[test]
fn a_pick_that_depends_on_the_player_abstains() {
    let language_first = cmd((2 << 5) | (1 << 3), 0x80, EQ, 0, 0x66_7261, PSR | 16);
    for compare in [
        cmp_imm(EQ, PSR | 20, 1),
        cmp_imm(EQ, PSR | 20, 4),
        cmp_imm(EQ, PSR | 13, 0),
        cmp_imm(EQ, PSR | 19, 0x5553),
        cmp_imm(EQ, PSR | 16, 0x65_6e67),
        cmp_imm(EQ, PSR | 17, 0x65_6e67),
        cmp_imm(EQ, PSR | 18, 0x65_6e67),
        language_first,
    ] {
        let program = [compare, play_pl(800), play_pl(801)];
        assert_eq!(plays(&[&program], &[], 0), None, "{compare:?}");
    }
}

// A setting that only decides over a logo changes no pick.
#[test]
fn a_compare_that_gates_no_feature_keeps_the_pick() {
    let program = [cmp_imm(EQ, PSR | 20, 1), play_pl(99), play_pl(801)];
    assert_eq!(plays(&[&program], &[], 800), Some(801));
}

#[test]
fn resume_without_a_caller_does_nothing() {
    assert_eq!(plays(&[&[resume(), play_pl(900)]], &[], 0), Some(900));
}

// PSR6 holds the last playlist. A call saves it, and RESUME brings it back.
#[test]
fn resume_restores_the_playlist_register() {
    let first = [
        call_object(1),
        cmp_imm(EQ, PSR | 6, 1),
        play_pl(800),
        play_pl(801),
    ];
    let got = plays(&[&first, &[play_pl(1), resume()]], &[], 800);
    assert_eq!(got, Some(801));
}

// A call saves the caller's title in PSR36, where the called object may read it.
#[test]
fn a_called_object_sees_its_callers_title() {
    let called = [cmp_imm(EQ, PSR | 36, 1), play_pl(800), play_pl(801)];
    let programs = [&[jump_title(1)][..], &[call_object(2)][..], &called[..]];
    assert_eq!(plays(&programs, &[hdmv(1)], 0), Some(800));
}

#[test]
fn a_called_object_sees_its_callers_playlist() {
    let called = [cmp_imm(EQ, PSR | 38, 1), play_pl(800), play_pl(801)];
    let got = plays(&[&[play_pl(1), call_object(1)], &called], &[], 800);
    assert_eq!(got, Some(800));
}

#[test]
fn resume_clears_the_saved_registers() {
    let title = [
        call_object(2),
        cmp_imm(EQ, PSR | 36, 0xffff),
        play_pl(800),
        play_pl(801),
    ];
    let programs = [&[jump_title(1)][..], &title[..], &[resume()][..]];
    assert_eq!(plays(&programs, &[hdmv(1)], 0), Some(800));
}

// In region A the language decides, in region B nothing does. A player has both settings.
#[test]
fn a_pick_that_depends_on_two_settings_together_abstains() {
    for (psr, code) in [(16, 0x66_7261), (19, 0x4652)] {
        let program = [
            cmp_imm(EQ, PSR | 20, 1),
            goto(3),
            play_pl(800),
            cmp_imm(EQ, PSR | psr, code),
            play_pl(801),
            play_pl(800),
        ];
        assert_eq!(plays(&[&program], &[], 0), None, "PSR{psr}");
    }
}

// Each language that the programs name is tried, however many there are. Where it is too many to
// try, there is no answer.
#[test]
fn every_language_of_a_disc_is_tried() {
    let code = |n: u32| 0x61_6161 + ((n / 26) << 8) + n % 26;
    for (count, last_matters, want) in
        [(60, false, Some(800)), (60, true, None), (600, false, None)]
    {
        let mut program = Vec::new();
        for n in 0..count {
            let other = if last_matters && n == count - 1 {
                801
            } else {
                1
            };
            program.extend([cmp_imm(EQ, PSR | 16, code(n)), play_pl(other)]);
        }
        program.push(play_pl(800));
        assert_eq!(plays(&[&program], &[], 800), want, "{count} {last_matters}");
    }
}

// What the disc itself sets in a player register, and where a playlist leaves the player, is not
// known here.
#[test]
fn a_pick_that_depends_on_a_register_written_since_abstains() {
    let system = cmd((2 << 5) | (2 << 3) | 1, 0xC0, 0, 1, 0x8001_0000, 0);
    for (first, psr) in [
        (system, 0),
        (system, 1),
        (system, 2),
        (system, 3),
        (play_pl(1), 5),
        (play_pl(1), 7),
        (play_pl(1), 8),
    ] {
        let decides = [
            first,
            cmp_imm(EQ, PSR | psr, psr_init()[psr as usize]),
            play_pl(800),
            play_pl(801),
        ];
        assert_eq!(plays(&[&decides], &[], 800), None, "PSR{psr}");
        // Without it the register is as at power-on.
        assert_eq!(plays(&[&decides[1..]], &[], 800), Some(800), "PSR{psr}");
    }
    // A call hands on what is not known, and RESUME brings it back.
    let called = [cmp_imm(EQ, PSR | 39, 0), play_pl(800), play_pl(801)];
    let first = [play_pl(1), call_object(1)];
    assert_eq!(plays(&[&first, &called], &[], 800), None);
    let first = [
        play_pl(1),
        call_object(1),
        cmp_imm(EQ, PSR | 7, 0),
        play_pl(800),
        play_pl(801),
    ];
    assert_eq!(plays(&[&first, &[resume()]], &[], 800), None);
}

// A jump to a title forgets the caller.
#[test]
fn resume_after_a_jump_to_a_title_does_nothing() {
    let programs = [
        &[call_object(1), play_pl(800)][..],
        &[jump_title(1)][..],
        &[resume(), play_pl(900)][..],
    ];
    assert_eq!(plays(&programs, &[hdmv(2)], 0), Some(900));
}

// In region A a logo leaves the player where nobody knows. What plays then is not known either.
#[test]
fn a_setting_under_which_the_pick_is_not_known_abstains() {
    let program = [
        cmp_imm(EQ, PSR | 20, 1),
        goto(3),
        play_pl(800),
        play_pl(1),
        cmp_imm(EQ, PSR | 7, 0),
        play_pl(801),
        play_pl(802),
    ];
    assert_eq!(plays(&[&program], &[], 800), None);
}

// In region A the programs wait for a language that they know.
#[test]
fn a_language_counts_where_the_programs_go_on_for_ever_without_it() {
    let program = [
        cmp_imm(EQ, PSR | 20, 1),
        goto(3),
        play_pl(800),
        cmp_imm(EQ, PSR | 16, 0x66_7261),
        play_pl(801),
        goto(3),
    ];
    assert_eq!(plays(&[&program], &[], 800), None);
}

// The warning for a wrong region plays for ever. That leaves steps to try every language.
#[test]
fn a_disc_that_refuses_other_regions_keeps_the_pick() {
    let mut program = vec![cmp_imm(EQ, PSR | 20, 2), goto(4), play_pl(1), goto(2)];
    for n in 0..40 {
        let code = 0x61_6161 + ((n / 26) << 8) + n % 26;
        program.extend([cmp_imm(EQ, PSR | 16, code), play_pl(1)]);
    }
    program.push(play_pl(800));
    assert_eq!(plays(&[&program], &[], 800), Some(800));
}

// In region A the programs end without a film, which names no other one.
#[test]
fn a_setting_under_which_nothing_plays_keeps_the_pick() {
    let program = [cmp_imm(EQ, PSR | 20, 1), jump_object(99), play_pl(800)];
    assert_eq!(plays(&[&program], &[], 800), Some(800));
}
