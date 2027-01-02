//! Runs the commands of the First-Play program chain of `VIDEO_TS.IFO` until they jump to a title,
//! and looks that title up in the title table.

use super::command::{self, Compare, Instr};
use super::{
    MAX_TT_SRPT_TITLES, PGC_CMD_TBL_PTR, TT_SRPT_ENTRY_LEN, TT_SRPT_HEADER_LEN, TT_SRPT_VTS_TTN,
    TT_SRPT_VTSN, VMG_MAGIC, VMG_MIN_LEN, VMG_TT_SRPT_PTR,
};
use crate::bytes::{be16_at, be32_at};
use udf::SECTOR_BYTES;

// Where VIDEO_TS.IFO has the place of its First-Play program chain, in bytes from its start (u32).
const VMGI_FP_PGC_PTR: usize = 0x84;

/// Upper bound on commands executed before declaring non-convergence. A
/// conformant First-Play routine reaches a title in a handful of steps; the cap
/// stops a crafted command list (self-`Goto`, mutual jumps) from spinning.
const STEP_BUDGET: usize = 1024;

/// Maximum commands honoured in one PGC command list. The DVD-Video VM caps a
/// list at 128 pre / 128 post / 128 cell commands; the on-disc count is an
/// untrusted u16, so it is clamped to this format maximum.
const MAX_CMDS: usize = 128;

// Compare ops.
const CMP_AND: u8 = 1;
const CMP_EQ: u8 = 2;
const CMP_NE: u8 = 3;
const CMP_GE: u8 = 4;
const CMP_GT: u8 = 5;
const CMP_LE: u8 = 6;
const CMP_LT: u8 = 7;

// Set ops.
const SET_MOV: u8 = 1;
const SET_SWAP: u8 = 2;
const SET_ADD: u8 = 3;
const SET_SUB: u8 = 4;
const SET_MUL: u8 = 5;
const SET_DIV: u8 = 6;
const SET_MOD: u8 = 7;
const SET_RND: u8 = 8;
const SET_AND: u8 = 9;
const SET_OR: u8 = 10;
const SET_XOR: u8 = 11;

/// The title the First-Play navigation selects, in VMG coordinates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FirstPlay {
    /// 1-based VMG title number (the TT_SRPT index the `JumpTT` named).
    pub title: u8,
    /// 1-based VTS (title set) number the title lives in.
    pub vtsn: u8,
    /// 1-based title-within-set number (TT_SRPT `VTS_TTN`).
    pub vts_ttn: u8,
}

// Register operand index >= 0x80 (128) names a system parameter (SPRM),
// matching [`Vm::reg`]'s GPRM/SPRM split. Only SPRM reads are session-specific
// and therefore taint a compare; GPRM reads do not.
#[inline]
fn is_sprm(idx: u8) -> bool {
    idx >= 128
}

// ── Minimal navigation register machine ──────────────────────────────────────

// The general registers, all zero at the start. The system registers hold the player's own state,
// which is not known here: they read as 0, and what comes of one is tainted.
struct Vm {
    gprm: [u16; 16],
    // Per-GPRM taint: set when SPRM-derived (or random).
    gprm_tainted: [bool; 16],
    // Counter-mode GPRMs count elapsed time, so their value is never decidable.
    gprm_counter: [bool; 16],
}

impl Vm {
    fn new() -> Self {
        Self {
            gprm: [0; 16],
            gprm_tainted: [false; 16],
            gprm_counter: [false; 16],
        }
    }

    /// Whether a register *operand read* is session-specific: an SPRM read is
    /// always undecidable at scan time; a GPRM read is undecidable only when the
    /// register currently holds an SPRM-derived (tainted) value.
    fn reg_tainted(&self, idx: u8) -> bool {
        let i = (idx & 0x0F) as usize;
        is_sprm(idx) || self.gprm_tainted[i] || self.gprm_counter[i]
    }

    /// Mark a GPRM's post-state as unknown. Used when a store to it was guarded
    /// by an undecidable (tainted) predicate: whether the write happened is
    /// itself unknown, so the destination is conservatively tainted.
    fn taint_gprm(&mut self, reg: u8) {
        self.gprm_tainted[(reg & 0x0F) as usize] = true;
    }

    /// Read a register operand. A general register goes by its low four bits, so 16..=127 name
    /// one too.
    fn reg(&self, idx: u8) -> u16 {
        match is_sprm(idx) {
            true => 0,
            false => self.gprm[(idx & 0x0F) as usize],
        }
    }

    // Evaluate a compare predicate (op codes per [`Compare`]); returns (result, taint). Taint
    // marks an SPRM-dependent (undecidable) branch.
    fn eval(&self, c: &Compare) -> (bool, bool) {
        let mut tainted = self.reg_tainted(c.lhs_reg);
        let l = self.reg(c.lhs_reg);
        let r = if c.immediate {
            c.imm
        } else {
            tainted |= self.reg_tainted(c.rhs_reg);
            self.reg(c.rhs_reg)
        };
        let result = match c.op {
            CMP_AND => (l & r) != 0,
            CMP_EQ => l == r,
            CMP_NE => l != r,
            CMP_GE => l >= r,
            CMP_GT => l > r,
            CMP_LE => l <= r,
            CMP_LT => l < r,
            _ => false,
        };
        (result, tainted)
    }

    /// Apply a `SetGPRM` as players do: add and mul saturate at 0xFFFF, sub clamps at 0, division
    /// by 0 and its remainder give 0xFFFF, swap also writes the source register, rnd taints.
    fn set(&mut self, reg: u8, op: u8, immediate: bool, imm: u16, src: u8) {
        let idx = (reg & 0x0F) as usize;
        let v = if immediate { imm } else { self.reg(src) };
        // The value's taint follows its inputs: an immediate is concrete
        // (untainted); a register source carries its own taint ([`reg_tainted`]
        // covers both a direct SPRM read and a laundered GPRM).
        let src_tainted = !immediate && self.reg_tainted(src);
        let cur = self.gprm[idx];
        let cur_tainted = self.reg_tainted(reg & 0x0F);
        let t = cur_tainted || src_tainted;
        // Each arm sets (new value, new taint). `mov` overwrites with the source's
        // taint alone (clearing prior taint); accumulating ops union both.
        let (nv, nt) = match op {
            SET_MOV => (v, src_tainted), // mov
            SET_SWAP => {
                // swap: reg2 (byte5 low nibble) takes the old value first.
                let reg2 = (src & 0x0F) as usize;
                self.gprm[reg2] = cur;
                self.gprm_tainted[reg2] = cur_tainted;
                (v, src_tainted)
            }
            SET_ADD => (cur.saturating_add(v), t),
            SET_SUB => (cur.saturating_sub(v), t),
            SET_MUL => (cur.saturating_mul(v), t),
            SET_DIV => (cur.checked_div(v).unwrap_or(0xFFFF), t),
            SET_MOD => (cur.checked_rem(v).unwrap_or(0xFFFF), t),
            SET_RND => (cur, true), // rnd: non-deterministic
            SET_AND => (cur & v, t),
            SET_OR => (cur | v, t),
            SET_XOR => (cur ^ v, t),
            _ => (cur, self.gprm_tainted[idx]), // unknown op: no-op
        };
        self.gprm[idx] = nv;
        self.gprm_tainted[idx] = nt;
    }
}

// ── VMGI structure readers ───────────────────────────────────────────────────

/// The commands First Play runs before anything else. `None` when it has none. Of a table that is
/// cut short, those that are there.
fn fp_pre_commands(vmg: &[u8]) -> Option<&[[u8; 8]]> {
    let pgc = be32_at(vmg, VMGI_FP_PGC_PTR)? as usize;
    if pgc == 0 {
        return None; // no First-Play PGC on this disc
    }
    let cmd_ptr = be16_at(vmg, pgc.checked_add(PGC_CMD_TBL_PTR)?)? as usize;
    if cmd_ptr == 0 {
        return None; // First-Play PGC carries no command table
    }
    let tbl = pgc.checked_add(cmd_ptr)?;
    // The table starts with the number of these commands (u16), which start at byte 8.
    let nr_pre = (be16_at(vmg, tbl)? as usize).min(MAX_CMDS);
    let held = vmg.get(tbl.checked_add(8)?..)?.as_chunks().0;
    Some(&held[..nr_pre.min(held.len())])
}

/// Where title `ttn` is by the title table: its title set and its number there. `None` for one
/// that the table does not have.
fn title_at(vmg: &[u8], ttn: u8) -> Option<(u8, u8)> {
    // Sector 0 is the start of the file itself: there is no table.
    let sector = be32_at(vmg, VMG_TT_SRPT_PTR).filter(|&s| s != 0)? as usize;
    let table = vmg.get(sector.checked_mul(SECTOR_BYTES)?..)?;
    let n = (be16_at(table, 0)? as usize).min(MAX_TT_SRPT_TITLES);
    let i = usize::from(ttn).checked_sub(1).filter(|&i| i < n)?;
    let entry = table.get(TT_SRPT_HEADER_LEN + i * TT_SRPT_ENTRY_LEN..)?;
    let entry = entry.get(..TT_SRPT_ENTRY_LEN)?;
    Some((entry[TT_SRPT_VTSN], entry[TT_SRPT_VTS_TTN]))
}

// ── First-Play executor ──────────────────────────────────────────────────────

// Execute the First-Play pre-command list; returns the VMG title number
// reached deterministically, or None (menu/exit/non-convergence) to fall back.
fn run_first_play(cmds: &[[u8; 8]]) -> Option<u8> {
    let mut vm = Vm::new();
    let mut pc = 0usize;
    let mut budget = STEP_BUDGET;

    while pc < cmds.len() {
        if budget == 0 {
            return None; // non-convergence guard
        }
        budget -= 1;

        let cmd = command::decode(&cmds[pc]);

        // A guarded command's predicate decides whether its instruction runs. `taken`
        // is the predicate result; `tainted` marks it undecidable (read a system
        // parameter, directly or via GPRM). No predicate = always runs, never tainted.
        let (taken, tainted) = match cmd.compare {
            Some(cmp) => vm.eval(&cmp),
            None => (true, false),
        };

        // SetGPRMMD sets the register mode even when its predicate is false.
        if let Instr::SetGprmMd { reg, counter, .. } = cmd.instr {
            vm.gprm_counter[(reg & 0x0F) as usize] = counter;
        }

        // A decidable false predicate skips this line — no effect, taint
        // unchanged. When the predicate is tainted we cannot decide `taken`, so
        // we do not skip; the per-instruction handling below is conservative.
        if !tainted && !taken {
            pc += 1;
            continue;
        }

        match cmd.instr {
            // Title dispatch — a control transfer, the answer we are looking for.
            // Abstain only when an undecidable predicate gates it: committing
            // would pick the cold-power-on arm of an SPRM-dependent decision.
            Instr::JumpTt { ttn } => {
                if tainted {
                    return None;
                }
                return Some(ttn);
            }

            // Control flow within the pre list (Goto lines are 1-based) — also a
            // control transfer, so an undecidable guard abstains.
            Instr::Goto { line } => {
                if tainted {
                    return None;
                }
                let l = line as usize;
                // Line 0 names no line: playback goes on with the next command.
                if l == 0 {
                    pc += 1;
                    continue;
                }
                if l > cmds.len() {
                    return None;
                }
                pc = l - 1;
                continue;
            }

            // Register prep before dispatch is a store, not a control transfer, so a
            // tainted guard does NOT abstain. Undecidable guard -> unknown post-state
            // -> taint the destination; otherwise apply the store normally.
            Instr::SetGprm {
                reg,
                op,
                immediate,
                imm,
                src,
            } => {
                if tainted {
                    vm.taint_gprm(reg);
                    if op == SET_SWAP {
                        vm.taint_gprm(src); // swap also writes its source
                    }
                } else {
                    vm.set(reg, op, immediate, imm, src);
                }
            }

            // SetGPRMMD stores like a `mov` (mode was applied above).
            Instr::SetGprmMd {
                reg,
                immediate,
                imm,
                src,
                ..
            } => {
                if tainted {
                    vm.taint_gprm(reg);
                } else {
                    vm.set(reg, SET_MOV, immediate, imm, src);
                }
            }

            // No-effect (for resolution) instructions: keep executing. Other
            // SetSystem ops write SPRMs only, and SPRM reads are caught at read time.
            Instr::Nop | Instr::SetSystem => {}

            // Everything else leaves the deterministically-followable path: Break/Exit
            // end the pre list with no title; JumpSS/Link land in a menu or depend on
            // an interactive button selection that can't be resolved statically.
            _ => return None,
        }

        // A set's trailing link leaves the pre list (or might): not followable.
        if cmd.link {
            return None;
        }

        pc += 1;
    }

    None
}

/// The title that First Play leads to, from the bytes of `VIDEO_TS.IFO` or its copy
/// `VIDEO_TS.BUP`. `None` for a disc that opens in a menu, for a damaged file, and when the
/// commands reach no title. It never panics.
pub fn first_play(vmg: &[u8]) -> Option<FirstPlay> {
    if vmg.len() < VMG_MIN_LEN || &vmg[0..12] != VMG_MAGIC {
        return None;
    }
    let ttn = run_first_play(fp_pre_commands(vmg)?)?;
    let (vtsn, vts_ttn) = title_at(vmg, ttn)?;
    if vtsn == 0 || vts_ttn == 0 {
        return None; // invalid TT_SRPT entry, as in titles::ifo
    }
    Some(FirstPlay {
        title: ttn,
        vtsn,
        vts_ttn,
    })
}

#[cfg(test)]
#[path = "nav_tests.rs"]
mod tests;
