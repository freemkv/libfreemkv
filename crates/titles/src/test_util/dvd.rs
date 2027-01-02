//! The IFO files of a DVD.

// IFO builders (DVD-Video spec, offsets per ifo.rs). VIDEO_TS.IFO layout.
pub fn build_vmg(
    titles: &[(
        u16, /*chapters*/
        u8,  /*vts*/
        u8,  /*vts_title*/
    )],
) -> Vec<u8> {
    // Put TT_SRPT at sector 1 (offset 2048).
    let tt_srpt_sector = 1u32;
    let mut d = vec![0u8; 2 * 2048];
    d[0..12].copy_from_slice(b"DVDVIDEO-VMG");
    d[0xC4..0xC8].copy_from_slice(&tt_srpt_sector.to_be_bytes());
    let base = tt_srpt_sector as usize * 2048;
    d[base..base + 2].copy_from_slice(&(titles.len() as u16).to_be_bytes());
    for (i, (chapters, vts, vts_title)) in titles.iter().enumerate() {
        let e = base + 8 + i * 12;
        d[e + 2..e + 4].copy_from_slice(&chapters.to_be_bytes());
        d[e + 6] = *vts;
        d[e + 7] = *vts_title;
    }
    d
}

/// Cell playback info entry (24 bytes): category byte@0, BCD time@4..8,
/// first_sector(u32 BE)@8, last_sector(u32 BE)@20.
pub fn write_cell(buf: &mut [u8], off: usize, first_sector: u32, last_sector: u32) {
    buf[off + 8..off + 12].copy_from_slice(&first_sector.to_be_bytes());
    buf[off + 20..off + 24].copy_from_slice(&last_sector.to_be_bytes());
}

// VTS_XX_0.IFO + PGCIT + PGC layout (offsets, vtstt_vobs vs vtsm_vobs).
#[allow(clippy::too_many_arguments)]
pub fn build_vts(
    vob_start: u32,
    video_b0: u8,
    audio: &[(
        u8,      /*b0 coding/sr*/
        u8,      /*b1 channels*/
        [u8; 2], /*lang*/
    )],
    subs: &[[u8; 2]],
    cells: &[(u32, u32)],
    palette_nonzero: bool,
) -> Vec<u8> {
    // Total file: header sector(s) + PGCIT at sector 2.
    let pgcit_sector = 2u32;
    let mut d = vec![0u8; 4 * 2048];
    d[0..12].copy_from_slice(b"DVDVIDEO-VTS");
    d[0xC4..0xC8].copy_from_slice(&vob_start.to_be_bytes()); // vtstt_vobs (Title VOBS)
    d[0xCC..0xD0].copy_from_slice(&pgcit_sector.to_be_bytes());
    d[0x200] = video_b0;
    d[0x202..0x204].copy_from_slice(&(audio.len() as u16).to_be_bytes());
    for (i, (b0, b1, lang)) in audio.iter().enumerate() {
        let a = 0x204 + i * 8;
        d[a] = *b0;
        d[a + 1] = *b1;
        d[a + 2] = lang[0];
        d[a + 3] = lang[1];
    }
    d[0x254..0x256].copy_from_slice(&(subs.len() as u16).to_be_bytes());
    for (i, lang) in subs.iter().enumerate() {
        let s = 0x256 + i * 6;
        d[s + 2] = lang[0];
        d[s + 3] = lang[1];
    }

    // PGCIT: one PGC.
    let pg = pgcit_sector as usize * 2048;
    d[pg..pg + 2].copy_from_slice(&1u16.to_be_bytes()); // num_pgcs = 1
    // PGC info entry 0 at pg+8; PGC byte offset (rel to PGCIT) at +4.
    let pgc_rel: u32 = 0x100; // PGC body 256 bytes into the PGCIT
    d[pg + 8 + 4..pg + 8 + 8].copy_from_slice(&pgc_rel.to_be_bytes());
    let pgc = pg + pgc_rel as usize;
    // Ensure room for PGC (needs >= 0xEA past pgc, plus cell table).
    d[pgc + 0x02] = 1; // nr_of_programs
    d[pgc + 0x03] = cells.len() as u8; // nr_of_cells
    // BCD playback time 00:00:30:00 → 30 s, frame-rate bits 0b01 (25fps)
    // not needed; keep simple 30s. BCD: hh,mm,ss,frame|rate.
    d[pgc + 0x04] = 0x00;
    d[pgc + 0x05] = 0x00;
    d[pgc + 0x06] = 0x30; // 30 seconds BCD
    d[pgc + 0x07] = 0b0100_0000; // rate bits = 01 (25fps); 0 frames
    // pgm map ptr @0xE6, cell playback ptr @0xE8 (rel to PGC start).
    let cell_tbl_rel: u16 = 0xF0;
    let pgm_map_rel: u16 = 0xEC;
    d[pgc + 0xE6..pgc + 0xE8].copy_from_slice(&pgm_map_rel.to_be_bytes());
    d[pgc + 0xE8..pgc + 0xEA].copy_from_slice(&cell_tbl_rel.to_be_bytes());
    // Program map: program 0 → first cell 1.
    d[pgc + pgm_map_rel as usize] = 1;
    // Cell playback table.
    let cell_base = pgc + cell_tbl_rel as usize;
    for (i, (first, last)) in cells.iter().enumerate() {
        write_cell(&mut d, cell_base + i * 24, *first, *last);
    }
    // Palette at PGC+0xA4: 16 × [pad,Y,Cb,Cr]. Non-zero if requested.
    if palette_nonzero {
        d[pgc + 0xA4 + 1] = 0x40; // Y of color 0
    }
    // SPST_CTL: every declared subpicture present, all four ids = its ordinal.
    let ordinal: Vec<u32> = (0..subs.len() as u32)
        .map(|i| 0x8000_0000 | (i << 24) | (i << 16) | (i << 8) | i)
        .collect();
    set_spst(&mut d, &ordinal);
    let ast: Vec<u16> = (0..audio.len() as u16).map(|i| 0x8000 | (i << 8)).collect();
    set_ast(&mut d, &ast);
    d
}

// Overwrites build_vts's PGC_AST_CTL (PGC+0x0C, 8 x u16 BE).
pub fn set_ast(vts: &mut [u8], ctl: &[u16]) {
    let at = 2 * 2048 + 0x100 + 0x0C;
    for (i, c) in ctl.iter().enumerate() {
        vts[at + i * 2..at + i * 2 + 2].copy_from_slice(&c.to_be_bytes());
    }
}

// Overwrites build_vts's PGC_SPST_CTL (PGC+0x1C, 32 x u32 BE).
pub fn set_spst(vts: &mut [u8], ctl: &[u32]) {
    let at = 2 * 2048 + 0x100 + 0x1C;
    for (i, c) in ctl.iter().enumerate() {
        vts[at + i * 4..at + i * 4 + 4].copy_from_slice(&c.to_be_bytes());
    }
}
