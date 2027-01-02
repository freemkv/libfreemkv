use super::*;

#[test]
fn res_str_keeps_interlace_marker() {
    assert_eq!(res_str(Resolution::R576i), "576i");
    assert_eq!(res_str(Resolution::R480i), "480i");
    assert_eq!(res_str(Resolution::R2160p), "2160p");
    assert_eq!(res_str(Resolution::Unknown), "res?");
}

fn cell(first_sector: u32, category: u8) -> DvdCell {
    DvdCell {
        first_sector,
        last_sector: first_sector + 9,
        last_vobu: first_sector,
        category,
        duration_secs: 12.5,
    }
}

// The raw category stands beside its decoded fields: 0x90 is a piece inside an angle block. It is
// kept when every cell of the title is such a piece.
#[test]
fn cell_row_shows_raw_byte_and_verdict() {
    let plain = "tag=dvd.cell idx=0 cat=0x00 block_mode=0 block_type=0 seamless=0 ilv=0 stc=0 \
                 angle=0 plain=1 first=100 last=109 dur=12.5s keep(plain-feature)";
    assert_eq!(dvd_cell_row(0, &cell(100, 0x00), false), plain);
    let piece = "cat=0x90 block_mode=2 block_type=1 seamless=0 ilv=0 stc=0 angle=0 plain=0 \
                 first=0 last=9 dur=12.5s";
    for (dropped, verdict) in [
        (true, "DROP(secondary-block-piece)"),
        (false, "keep(feature-body)"),
    ] {
        let want = format!("tag=dvd.cell idx=3 {piece} {verdict}");
        assert_eq!(dvd_cell_row(3, &cell(0, 0x90), dropped), want);
    }
}

// The dump gives the scan's verdict: other angles of a block are dropped, unless there is nothing
// else.
#[test]
fn the_dump_marks_other_angles_dropped() {
    for (categories, want) in [
        (
            &[0x00, 0x50, 0x90, 0xD0, 0x00][..],
            &[true, true, false, false, true][..],
        ),
        (&[0x90, 0xD0], &[true, true]),
    ] {
        let title = DvdTitle {
            chapters: 1,
            duration_secs: 50.0,
            cells: categories.iter().map(|&c| cell(0, c)).collect(),
            chapter_times: vec![0.0],
            palette: None,
            ast_ctl: [0; 8],
            spst_ctl: [0; 32],
            vts_title_num: 1,
            pgcs: 1,
            ptt_programs: None,
            sequential: true,
            truncated: false,
            mapped: true,
            reach: None,
        };
        let ((), events) = crate::testlog::capture(|| dump_dvd_cells(1, 1, &title));
        let rows = events
            .iter()
            .filter(|e| e.message().contains("tag=dvd.cell "));
        let kept: Vec<bool> = rows.map(|e| e.message().contains(" keep(")).collect();
        assert_eq!(kept, want, "{categories:x?}");
    }
}
