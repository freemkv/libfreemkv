//! The HDMV navigation machine, as far as the way from First Play to the film needs it. It gives
//! no answer (`None`) for a disc that starts a Java program, or whose programs play no film within
//! its limits.

use super::index::{Index, PlaybackObj};
use super::mobj::MovieObject;

/// Top bit of an operand selects PSR (else GPR).
const PSR_FLAG: u32 = 0x8000_0000;
/// Upper bound on VM steps before declaring non-convergence.
const MAX_STEPS: usize = 1_000_000;
/// The steps of all runs for one disc together. A dispatcher takes some thousand in a run.
const MAX_ALL_STEPS: usize = 64 * MAX_STEPS;
/// The steps of a run with a language or country in a region where the programs otherwise go on for
/// ever, as those of a disc that refuses the region do.
const FEW_STEPS: usize = MAX_STEPS / 64;
/// Cap on object/title switches — a dispatcher runs in one object; this only
/// bounds pathological jump chains.
const MAX_SWITCHES: usize = 1024;
// Language codes, and country codes, from the disc's own commands that the pick is re-run under. A
// disc with more of one kind gets no answer.
const MAX_CODES: usize = 256;
// The player registers that SETSYSTEM commands set (streams, angle, timer, buttons, output mode),
// and those that a playlist leaves at its end (chapter, play item, time).
const SYSTEM_PSRS: [usize; 9] = [0, 1, 2, 3, 9, 10, 11, 14, 22];
const PLAYED_PSRS: [usize; 3] = [5, 7, 8];

// The player registers at power-on; unlisted = 0. Programs compare PSR4/5 = 0xffff (no title or
// chapter yet) and PSR6/7/8 = 0. PSR4 then follows each title jump, PSR6 each playlist, and
// PSR36-44 each call.
fn psr_init() -> [u32; 128] {
    let mut p = [0u32; 128];
    let vals: &[(usize, u32)] = &[
        (0, 1),
        (1, 0xff),
        (2, 0x0fff_0fff),
        (3, 1),
        (4, 0xffff),
        (5, 0xffff),
        (10, 0xffff),
        (12, 0xff),
        (13, 0xff),
        (14, 0xffff),
        (15, 0xAAAA),
        (16, 0x00ff_ffff),
        (17, 0x00ff_ffff),
        (18, 0x00ff_ffff),
        (19, 0xffff),
        (20, 2),
        (29, 0x0000_0003),
        (30, 0x0001_ffff),
        (31, 0x0003_0200),
        (36, 0xffff),
        (37, 0xffff),
        (42, 0xffff),
        (44, 0xff),
    ];
    for &(i, v) in vals {
        p[i] = v;
    }
    for slot in p.iter_mut().take(62).skip(48) {
        *slot = 0xffff_ffff;
    }
    p
}

struct Vm<'a> {
    mobjs: &'a [MovieObject],
    index: &'a Index,
    gpr: [u32; 4096],
    psr: [u32; 128],
    // Whether the value of a register is not known here, so that any branch on it is undecidable:
    // it comes from RND, or the player has set it since.
    gpr_unknown: Box<[bool; 4096]>,
    psr_unknown: [bool; 128],
}

impl<'a> Vm<'a> {
    fn new(mobjs: &'a [MovieObject], index: &'a Index) -> Self {
        Self {
            mobjs,
            index,
            gpr: [0; 4096],
            psr: psr_init(),
            gpr_unknown: Box::new([false; 4096]),
            psr_unknown: [false; 128],
        }
    }
    // Whether a non-immediate operand reads a register of unknown value.
    fn unknown(&self, imm: bool, raw: u32) -> bool {
        !imm && match raw & PSR_FLAG {
            0 => self.gpr_unknown[(raw & 0xfff) as usize],
            _ => self.psr_unknown[(raw & 0x7f) as usize],
        }
    }
    fn set_unknown(&mut self, raw: u32, unknown: bool) {
        if raw & PSR_FLAG == 0 {
            self.gpr_unknown[(raw & 0xfff) as usize] = unknown;
        }
    }
    fn lose_psrs(&mut self, psrs: &[usize]) {
        psrs.iter().for_each(|&r| self.psr_unknown[r] = true);
    }
    fn rd(&self, val: u32) -> u32 {
        if val & PSR_FLAG != 0 {
            self.psr[(val & 0x7f) as usize]
        } else {
            self.gpr[(val & 0xfff) as usize]
        }
    }
    fn wr(&mut self, val: u32, x: u32) {
        // Per the HDMV nav spec, a store to a PSR-tagged register is refused; only GPR writes take
        // effect. PSRs change at power-on, PSR4 on a title jump, PSR6 on a played playlist, and
        // with PSR36-44 on a call, RESUME or title jump.
        if val & PSR_FLAG == 0 {
            self.gpr[(val & 0xfff) as usize] = x;
        }
    }
    // A call saves PSR4-8 in PSR36-40 and PSR10-12 in PSR42-44, where the called object may read
    // them.
    fn save_psrs(&mut self) {
        for (from, to) in [(4..9, 36), (10..13, 42)] {
            self.psr.copy_within(from.clone(), to);
            self.psr_unknown.copy_within(from, to);
        }
    }
    fn restore_psrs(&mut self) {
        for (from, to) in [(36..41, 4), (42..45, 10)] {
            self.psr.copy_within(from.clone(), to);
            self.psr_unknown.copy_within(from, to);
        }
        self.reset_saved_psrs();
    }
    fn reset_saved_psrs(&mut self) {
        let init = psr_init();
        for saved in [36..41, 42..45] {
            self.psr[saved.clone()].copy_from_slice(&init[saved.clone()]);
            self.psr_unknown[saved].fill(false);
        }
    }
    fn fetch(&self, imm: bool, raw: u32) -> u32 {
        if imm { raw } else { self.rd(raw) }
    }
    /// What title number `title` is: 0 is the Top Menu and 0xFFFF First Play. `None` for a title
    /// the disc does not have.
    fn title_obj(&self, title: u32) -> Option<PlaybackObj> {
        match title {
            0 => Some(self.index.top_menu),
            0xFFFF => Some(self.index.first_play),
            n => self.index.titles.get(n as usize - 1).copied(),
        }
    }
}

// Why a run plays no film.
enum NoFilm {
    /// Its commands end, or go where nothing is known of.
    Ends,
    /// It goes on for more steps than it has.
    GoesOn,
    /// It hangs on a register whose value is not known.
    Unknown,
}

/// Run First-Play and return the first `PlayPL`/`PlayPL_PM`/`PlayPL_PI` whose
/// playlist id passes `is_feature`. `None` = BD-J boundary, non-convergence,
/// no approved feature playlist reached, or a pick that hangs on a player setting.
pub(crate) fn resolve(
    index: &Index,
    mobjs: &[MovieObject],
    is_feature: &dyn Fn(u16) -> bool,
) -> Option<u16> {
    // First Play may be a Java program, or 0xffff for none.
    let start = match index.first_play {
        PlaybackObj::Hdmv { id_ref } if (id_ref as usize) < mobjs.len() => id_ref as usize,
        _ => return None,
    };
    let mut left = MAX_ALL_STEPS;
    let mut vm = Vm::new(mobjs, index);
    let pick = run(&mut vm, start, is_feature, MAX_STEPS, &mut left).ok()?;
    // Whether the pick is or may be another with these player registers. `None` where the programs
    // go on for more than `most` steps.
    let mut differs = |regs: &[(usize, u32)], most: usize| {
        let mut vm = Vm::new(mobjs, index);
        for &(r, v) in regs {
            vm.psr[r] = v;
        }
        match run(&mut vm, start, is_feature, most, &mut left) {
            Ok(id) => Some(id != pick),
            Err(NoFilm::Ends) => Some(false),
            Err(NoFilm::Unknown) => Some(true),
            Err(NoFilm::GoesOn) => (left == 0).then_some(true),
        }
    };
    let (mut langs, mut countries): (Vec<u32>, Vec<u32>) = Default::default();
    // A compare may hold its code in either operand.
    let codes_in = mobjs.iter().flat_map(|o| &o.cmds).flat_map(|c| {
        [
            (c.imm_op1 && c.grp == 1).then_some(c.dst),
            c.imm_op2.then_some(c.src),
        ]
    });
    for v in codes_in.flatten() {
        for (codes, fits) in [
            (&mut langs, is_language(v)),
            (&mut countries, is_country(v)),
        ] {
            if fits && codes.len() <= MAX_CODES && !codes.contains(&v) {
                codes.push(v);
            }
        }
    }
    // A pick that hangs on a player setting is no answer. Tried are the parental level (PSR13), and
    // in each region (PSR20: A = 1, B = 2, C = 4) each language and each country that the programs
    // name.
    let mut differs_in = |region: u32| {
        let region = (20, region);
        let alone = differs(&[region], MAX_STEPS);
        let most = match alone {
            Some(_) => MAX_STEPS,
            None => FEW_STEPS,
        };
        let mut other = |regs: &[(usize, u32)]| differs(regs, most) == Some(true);
        alone == Some(true)
            || (langs.iter()).any(|&l| other(&[region, (16, l), (17, l), (18, l)]))
            || (countries.iter()).any(|&c| other(&[region, (19, c)]))
    };
    if langs.len().max(countries.len()) > MAX_CODES
        || [1, 2, 4].into_iter().any(&mut differs_in)
        || differs(&[(13, 0)], MAX_STEPS) == Some(true)
    {
        tracing::debug!(target: "menus", pick, "bdnav: the main title depends on a player setting");
        return None;
    }
    Some(pick)
}

// Three lower-case letters, as the language PSRs hold an ISO 639-2 code.
fn is_language(v: u32) -> bool {
    v <= 0xff_ffff && v.to_be_bytes()[1..].iter().all(u8::is_ascii_lowercase)
}

// Two upper-case letters, as PSR19 holds an ISO 3166-1 code.
fn is_country(v: u32) -> bool {
    v <= 0xffff && v.to_be_bytes()[2..].iter().all(u8::is_ascii_uppercase)
}

// The film that plays first from program `obj_id` on, within `most` steps, which come from `left`.
fn run(
    vm: &mut Vm,
    mut obj_id: usize,
    is_feature: &dyn Fn(u16) -> bool,
    most: usize,
    left: &mut usize,
) -> Result<u16, NoFilm> {
    let mut pc = 0usize;
    // The caller a RESUME returns to: object and command. One level, as in a player.
    let mut suspended: Option<(usize, usize)> = None;
    let mut steps = 0usize;
    let mut switches = 0usize;
    loop {
        steps += 1;
        *left = left.saturating_sub(1);
        if steps > most || *left == 0 {
            return Err(NoFilm::GoesOn);
        }
        let obj = vm.mobjs.get(obj_id).ok_or(NoFilm::Ends)?;
        // Ran off the end without a feature PlayPL → abstain.
        let c = *obj.cmds.get(pc).ok_or(NoFilm::Ends)?;
        let mut npc = pc + 1;
        let dst = if c.op_cnt > 0 {
            vm.fetch(c.imm_op1, c.dst)
        } else {
            0
        };
        let src = if c.op_cnt > 1 {
            vm.fetch(c.imm_op2, c.src)
        } else {
            0
        };
        let dst_unknown = c.op_cnt > 0 && vm.unknown(c.imm_op1, c.dst);
        let src_unknown = c.op_cnt > 1 && vm.unknown(c.imm_op2, c.src);
        // A branch, play or compare on an unknown value is undecidable.
        if (c.grp == 0 && dst_unknown) || (c.grp == 1 && (dst_unknown || src_unknown)) {
            return Err(NoFilm::Unknown);
        }
        match c.grp {
            // BRANCH
            0 => match c.sub_grp {
                // GOTO
                0 => match c.branch_opt {
                    0x01 => npc = dst as usize,       // GOTO
                    0x02 => return Err(NoFilm::Ends), // BREAK — terminate
                    _ => {}                           // NOP / other
                },
                // JUMP
                1 => match c.branch_opt {
                    0x00 | 0x02 => {
                        // JumpObject / CallObject (a call remembers its caller for RESUME).
                        switches += 1;
                        if switches > MAX_SWITCHES || dst as usize >= vm.mobjs.len() {
                            return Err(NoFilm::Ends);
                        }
                        if c.branch_opt == 0x02 {
                            vm.save_psrs();
                            suspended = Some((obj_id, pc + 1));
                        }
                        obj_id = dst as usize;
                        pc = 0;
                        continue;
                    }
                    0x01 | 0x03 => {
                        // JumpTitle / CallTitle — resolve through the index table.
                        switches += 1;
                        if switches > MAX_SWITCHES {
                            return Err(NoFilm::Ends);
                        }
                        match vm.title_obj(dst) {
                            Some(PlaybackObj::Hdmv { id_ref })
                                if (id_ref as usize) < vm.mobjs.len() =>
                            {
                                if c.branch_opt == 0x03 {
                                    vm.save_psrs();
                                    suspended = Some((obj_id, pc + 1));
                                } else {
                                    vm.reset_saved_psrs();
                                    suspended = None;
                                }
                                vm.psr[4] = dst;
                                obj_id = id_ref as usize;
                                pc = 0;
                                continue;
                            }
                            // BD-J / unknown / invalid title → abstain.
                            _ => return Err(NoFilm::Ends),
                        }
                    }
                    // RESUME; with no caller it does nothing.
                    0x04 => {
                        if let Some((obj, at)) = suspended.take() {
                            switches += 1;
                            if switches > MAX_SWITCHES {
                                return Err(NoFilm::Ends);
                            }
                            obj_id = obj;
                            pc = at;
                            vm.restore_psrs();
                            continue;
                        }
                    }
                    _ => {} // other: fall through
                },
                // PLAY: PlayPL / PlayPL_PI / PlayPL_PM emit a playlist id (the
                // rest — Terminate / Link — fall through). A logo/pre-roll whose
                // id isn't a feature candidate lets autoplay resume at pc + 1.
                2 if matches!(c.branch_opt, 0x00..=0x02) => {
                    // A playlist id is 16-bit; an operand that doesn't fit is not one.
                    if let Ok(id) = u16::try_from(dst) {
                        if is_feature(id) {
                            return Ok(id);
                        }
                        // Played and over: a player keeps its id in PSR6.
                        vm.psr[6] = u32::from(id);
                        vm.lose_psrs(&PLAYED_PSRS);
                    }
                }
                _ => {}
            },
            // CMP — skip the next command when the compare is false.
            1 => {
                let truth = match c.cmp_opt {
                    0x01 => (src & !dst) == 0, // BC: every src bit is set in dst
                    0x02 => dst == src,
                    0x03 => dst != src,
                    0x04 => dst >= src,
                    0x05 => dst > src,
                    0x06 => dst <= src,
                    0x07 => dst < src,
                    _ => true,
                };
                if !truth {
                    npc = pc + 2;
                }
            }
            // SETSYSTEM: what it writes is the player's affair.
            2 if c.sub_grp == 1 => vm.lose_psrs(&SYSTEM_PSRS),
            // SET
            2 if c.sub_grp == 0 => {
                let r: Option<u32> = match c.set_opt {
                    0x01 => Some(src), // MOVE
                    0x02 => {
                        // SWAP exchanges the two operands; a store to an operand
                        // flagged immediate is refused, and `wr` already drops
                        // PSR stores.
                        if !c.imm_op1 {
                            vm.wr(c.dst, src);
                            vm.set_unknown(c.dst, src_unknown);
                        }
                        if !c.imm_op2 {
                            vm.wr(c.src, dst);
                            vm.set_unknown(c.src, dst_unknown);
                        }
                        None
                    }
                    0x03 => Some(dst.saturating_add(src)),
                    0x04 => Some(dst.saturating_sub(src)),
                    0x05 => Some(dst.saturating_mul(src)),
                    0x06 => Some(dst.checked_div(src).unwrap_or(0xffff_ffff)),
                    0x07 => Some(dst.checked_rem(src).unwrap_or(0xffff_ffff)),
                    0x08 => Some(dst), // RND: value unknown, marked below
                    0x09 => Some(dst & src),
                    0x0a => Some(dst | src),
                    0x0b => Some(dst ^ src),
                    // A bit number or shift count past 31 is not cut to five bits.
                    0x0c => Some(1u32.checked_shl(src).map_or(dst, |b| dst | b)),
                    0x0d => Some(1u32.checked_shl(src).map_or(dst, |b| dst & !b)),
                    0x0e => Some(dst.checked_shl(src).unwrap_or(0)),
                    0x0f => Some(dst.checked_shr(src).unwrap_or(0)),
                    _ => None,
                };
                if let Some(r) = r
                    && !c.imm_op1
                {
                    vm.wr(c.dst, r);
                    let unknown =
                        c.set_opt == 0x08 || src_unknown || (c.set_opt != 0x01 && dst_unknown);
                    vm.set_unknown(c.dst, unknown);
                }
            }
            _ => {}
        }
        pc = npc;
    }
}

#[cfg(test)]
#[path = "vm_tests.rs"]
mod tests;
