//! The IFO files of a DVD, and small discs made of them.

use udf::fixture::{MemDisc, PART_START, dir, file_with, mount};
use udf::{SECTOR_BYTES, UdfFs};

/// Writes `value` at `at`, big-endian.
pub fn put16(data: &mut [u8], at: usize, value: u16) {
    data[at..at + 2].copy_from_slice(&value.to_be_bytes());
}

/// Writes `value` at `at`, big-endian.
pub fn put32(data: &mut [u8], at: usize, value: u32) {
    data[at..at + 4].copy_from_slice(&value.to_be_bytes());
}

/// Where file `i` of a [`video_ts_disc`] is.
pub const fn file_lba(i: u32) -> u32 {
    PART_START + 6000 + 1000 * i
}

/// A disc whose VIDEO_TS has `files`.
pub fn video_ts_disc(files: &[(&str, &[u8])]) -> (MemDisc, UdfFs) {
    let files = (0..).zip(files).map(|(i, (name, data))| {
        let lba = file_lba(i) - PART_START;
        file_with(name, 60 + i, lba, data.to_vec(), false)
    });
    let video_ts = dir("VIDEO_TS", 50, files.collect(), vec![]);
    mount(&dir("", 10, vec![], vec![video_ts]))
}

// ── VIDEO_TS.IFO ────────────────────────────────────────────────────────────

/// A title table of (chapters, title set, title in the set).
pub fn build_tt_srpt(titles: &[(u16, u8, u8)]) -> Vec<u8> {
    let mut d = vec![0; 8];
    put16(&mut d, 0, titles.len() as u16);
    for &(chapters, vts, title) in titles {
        let [hi, lo] = chapters.to_be_bytes();
        d.extend_from_slice(&[0, 0, hi, lo, 0, 0, vts, title, 0, 0, 0, 0]);
    }
    d
}

/// A VIDEO_TS.IFO with a [`build_tt_srpt`] of `titles` at sector 1.
pub fn build_vmg(titles: &[(u16, u8, u8)]) -> Vec<u8> {
    let mut d = b"DVDVIDEO-VMG".to_vec();
    d.resize(SECTOR_BYTES, 0);
    put32(&mut d, 0xC4, 1);
    d.extend(build_tt_srpt(titles));
    d.resize(d.len().max(2 * SECTOR_BYTES), 0);
    d
}

/// Text data in one language, of (kind, text) items.
pub fn build_txtdt_mg(charset: u8, items: &[(u8, &[u8])]) -> Vec<u8> {
    let unit = 0x1C;
    let base = unit + 204;
    let mut d = vec![0; base + 4 + items.len() * 8];
    put16(&mut d, 0x0E, 1); // units
    d[0x17] = charset;
    put32(&mut d, 0x18, unit as u32);
    put16(&mut d, base, items.len() as u16 * 2);
    for (i, (kind, text)) in items.iter().enumerate() {
        let item = base + 4 + i * 8;
        let offset = d.len() - base;
        d[item] = *kind;
        put16(&mut d, item + 6, offset as u16);
        d.extend_from_slice(text);
        d.push(b'\t');
    }
    let last = d.len() - 1;
    put32(&mut d, 0x10, last as u32);
    d
}

/// `vmg` with text data after it.
pub fn with_txtdt(mut vmg: Vec<u8>, txtdt: &[u8]) -> Vec<u8> {
    let sector = vmg.len().div_ceil(SECTOR_BYTES);
    vmg.resize(sector * SECTOR_BYTES, 0);
    put32(&mut vmg, 0xD4, sector as u32);
    vmg.extend_from_slice(txtdt);
    vmg
}

// ── VTS_xx_0.IFO ────────────────────────────────────────────────────────────

/// A cell: its category, BCD playing time, first and last sector.
pub type Cell = (u8, [u8; 4], u32, u32);

/// Where [`build_pgc`] puts the cells, 24 bytes each, for up to 4 programs.
pub const PGC_CELLS: usize = 0xF0;

/// A program chain. `programs` are the cells, from 1, that its programs start at.
pub fn build_pgc(time: [u8; 4], cells: &[Cell], programs: &[u8]) -> Vec<u8> {
    let mut d = vec![0; 0xEC];
    d[0x02] = programs.len() as u8;
    d[0x03] = cells.len() as u8;
    d[0x04..0x08].copy_from_slice(&time);
    put16(&mut d, 0xE6, 0xEC);
    d.extend_from_slice(programs);
    d.resize(d.len().max(PGC_CELLS), 0);
    let table = d.len();
    put16(&mut d, 0xE8, table as u16);
    for &(category, time, first, last) in cells {
        let at = d.len();
        d.resize(at + 24, 0);
        d[at] = category;
        d[at + 4..at + 8].copy_from_slice(&time);
        put32(&mut d, at + 8, first);
        put32(&mut d, at + 20, last);
    }
    d
}

/// A table of program chains.
pub fn build_pgcit(pgcs: &[Vec<u8>]) -> Vec<u8> {
    let mut d = vec![0; 8 + pgcs.len() * 8];
    put16(&mut d, 0, pgcs.len() as u16);
    for (i, pgc) in pgcs.iter().enumerate() {
        let at = d.len() as u32;
        put32(&mut d, 12 + i * 8, at);
        d.extend_from_slice(pgc);
    }
    d
}

/// A part table: the parts of each title as (PGC, program), both from 1.
pub fn build_ptt_srpt(titles: &[&[(u16, u16)]]) -> Vec<u8> {
    let mut d = vec![0; 8 + titles.len() * 4];
    put16(&mut d, 0, titles.len() as u16);
    for (i, parts) in titles.iter().enumerate() {
        let at = d.len() as u32;
        put32(&mut d, 8 + i * 4, at);
        for (pgc, program) in *parts {
            d.extend_from_slice(&pgc.to_be_bytes());
            d.extend_from_slice(&program.to_be_bytes());
        }
    }
    let last = d.len() as u32 - 1;
    put32(&mut d, 4, last);
    d
}

/// Where [`with_ptt`] puts the part table.
pub const PTT_SRPT: usize = SECTOR_BYTES;
/// Where [`build_vts_ifo`] puts the PGC table.
pub const PGCIT: usize = 2 * SECTOR_BYTES;

/// A VTS_xx_0.IFO of `pgcs`, whose titles' video starts `vob_start` sectors after it.
pub fn build_vts_ifo(vob_start: u32, pgcs: &[Vec<u8>]) -> Vec<u8> {
    let mut d = b"DVDVIDEO-VTS".to_vec();
    d.resize(PGCIT, 0);
    put32(&mut d, 0xC4, vob_start);
    put32(&mut d, 0xCC, 2);
    d.extend(build_pgcit(pgcs));
    d.resize(d.len().max(5 * SECTOR_BYTES), 0);
    d
}

/// `vts` with a [`build_ptt_srpt`] of `titles`.
pub fn with_ptt(mut vts: Vec<u8>, titles: &[&[(u16, u16)]]) -> Vec<u8> {
    let table = build_ptt_srpt(titles);
    put32(&mut vts, 0xC8, 1);
    vts[PTT_SRPT..PTT_SRPT + table.len()].copy_from_slice(&table);
    vts
}

/// Where PGC `i`, from 0, of a [`build_vts_ifo`] is.
pub fn pgc_at(vts: &[u8], i: usize) -> usize {
    let entry = PGCIT + 12 + i * 8;
    let offset: [u8; 4] = vts[entry..entry + 4].try_into().unwrap();
    PGCIT + u32::from_be_bytes(offset) as usize
}

/// A title set of one title of 30 seconds and one program. `audio` is the first two attribute
/// bytes and the language of each stream, `subs` the languages; each stream plays at its place.
/// `palette` says whether the palette has a colour.
pub fn build_vts(
    vob_start: u32,
    video_b0: u8,
    audio: &[(u8, u8, [u8; 2])],
    subs: &[[u8; 2]],
    cells: &[(u32, u32)],
    palette: bool,
) -> Vec<u8> {
    let cells: Vec<Cell> = cells.iter().map(|&(a, b)| (0, [0; 4], a, b)).collect();
    let mut pgc = build_pgc([0, 0, 0x30, 0x40], &cells, &[1]);
    pgc[0xA5] = if palette { 0x40 } else { 0 };
    let mut d = build_vts_ifo(vob_start, &[pgc]);
    d[0x200] = video_b0;
    put16(&mut d, 0x202, audio.len() as u16);
    for (i, &(b0, b1, [l0, l1])) in audio.iter().enumerate() {
        d[0x204 + i * 8..0x208 + i * 8].copy_from_slice(&[b0, b1, l0, l1]);
    }
    put16(&mut d, 0x254, subs.len() as u16);
    for (i, language) in subs.iter().enumerate() {
        d[0x258 + i * 6..0x25A + i * 6].copy_from_slice(language);
    }
    let ast: Vec<u16> = (0..audio.len() as u16).map(|i| 0x8000 | (i << 8)).collect();
    set_ast(&mut d, &ast);
    let spst: Vec<u32> = (0..subs.len() as u32)
        .map(|i| 0x8000_0000 | (i * 0x0101_0101))
        .collect();
    set_spst(&mut d, &spst);
    d
}

/// Sets which physical streams the first PGC plays as its audio streams.
pub fn set_ast(vts: &mut [u8], ctl: &[u16]) {
    let at = pgc_at(vts, 0) + 0x0C;
    for (i, &c) in ctl.iter().enumerate() {
        put16(vts, at + i * 2, c);
    }
}

/// Sets which physical streams the first PGC plays as its subpictures.
pub fn set_spst(vts: &mut [u8], ctl: &[u32]) {
    let at = pgc_at(vts, 0) + 0x1C;
    for (i, &c) in ctl.iter().enumerate() {
        put32(vts, at + i * 4, c);
    }
}
