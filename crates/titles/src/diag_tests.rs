use super::*;

#[test]
fn res_str_keeps_interlace_marker() {
    assert_eq!(res_str(Resolution::R576i), "576i");
    assert_eq!(res_str(Resolution::R480i), "480i");
    assert_eq!(res_str(Resolution::R2160p), "2160p");
}

/// The cell row shows the raw category byte (0xNN) beside the decode, and
/// the keep/drop verdict. A plain feature cell (0x00) is "keep"; a leading
/// secondary-block cell flagged dropped reads "DROP".
#[test]
fn cell_row_shows_raw_byte_and_verdict() {
    let plain = DvdCell {
        first_sector: 100,
        last_sector: 199,
        category: 0x00,
        duration_secs: 12.5,
    };
    let row = dvd_cell_row(0, &plain, false);
    assert!(row.contains("cat=0x00"), "{row}");
    assert!(row.contains("block_mode=0"), "{row}");
    assert!(row.contains("first=100"), "{row}");
    assert!(row.contains("last=199"), "{row}");
    assert!(row.contains("dur=12.5s"), "{row}");
    assert!(row.contains("keep(plain-feature)"), "{row}");
    assert!(!row.contains("DROP"), "{row}");

    // 0x90 = in-block cell of an angle block (block_mode=2, block_type=1),
    // shown dropped as a secondary piece.
    let sec = DvdCell {
        first_sector: 0,
        last_sector: 9,
        category: 0x90,
        duration_secs: 1.0,
    };
    let row = dvd_cell_row(0, &sec, true);
    assert!(row.contains("cat=0x90"), "{row}");
    assert!(row.contains("block_mode=2"), "{row}");
    assert!(row.contains("block_type=1"), "{row}");
    assert!(row.contains("DROP(secondary-block-piece)"), "{row}");

    // The same piece is kept when every cell of the feature is a secondary one.
    let row = dvd_cell_row(3, &sec, false);
    assert!(row.contains("keep(feature-body)"), "{row}");
    assert!(!row.contains("keep(plain-feature)"), "{row}");
}

// The dump gives the DVD lowering's verdict: other angles of a block are dropped.
#[test]
fn the_dump_marks_other_angles_dropped() {
    let cells = [0x00u8, 0x50, 0x90, 0xD0, 0x00]
        .iter()
        .zip(0u32..)
        .map(|(&category, i)| DvdCell {
            first_sector: i * 10,
            last_sector: i * 10 + 9,
            category,
            duration_secs: 10.0,
        })
        .collect();
    let title = DvdTitle {
        chapters: 1,
        duration_secs: 50.0,
        cells,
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
    for (idx, want) in ["keep(", "keep(", "DROP(", "DROP(", "keep("]
        .iter()
        .enumerate()
    {
        let tag = format!("tag=dvd.cell idx={idx} ");
        let row = events
            .iter()
            .map(|e| e.message())
            .find(|m| m.contains(&tag))
            .expect("a row per cell");
        assert!(row.contains(want), "{row}");
    }
}
