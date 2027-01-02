use super::*;
use crate::content::encrypt_bus;

// The Debug output wraps a Read Data Key: it must never print the bytes.
#[test]
fn bus_stage_debug_redacts_the_read_data_key() {
    let out = format!("{:?}", BusStage::AacsHostKey([0xAB; 16]));
    assert_eq!(out, "BusStage::AacsHostKey([redacted])");
    assert_eq!(
        format!("{:?}", BusStage::Passthrough),
        "BusStage::Passthrough"
    );
}

// An extent running past the 32-bit LBA space is clipped at it, never wrapped.
#[test]
fn bus_map_extent_past_the_lba_space_is_clipped() {
    let map = BusMap::from_files(vec![vec![(0xFFFF_FFF0, 100)]]);
    assert_eq!(map.covered_ranges(), vec![(0xFFFF_FFF0, 16)]);
}

// A partly overlapping second file keeps its file offset across the clip.
#[test]
fn bus_map_partial_overlap_clip_keeps_the_file_offset() {
    let map = BusMap::from_files(vec![vec![(100, 6)], vec![(103, 12)]]);
    let at = |l| {
        map.locate(l)
            .map(|o| o.map(|x| (x.file, x.unit, x.head_in_span)))
    };
    assert_eq!(at(105), Some(Some((0, 1, Some(103)))));
    assert_eq!(at(109), Some(Some((1, 2, Some(109)))));
}

// Sectors of a known pattern.
fn clear_content(sectors: usize) -> Vec<u8> {
    let mut v = vec![0u8; sectors * SECTOR_BYTES];
    for (i, b) in v.iter_mut().enumerate() {
        *b = (i as u8).wrapping_mul(31).wrapping_add(7);
    }
    // Copy-permission bits set on every sector head: encrypted AACS units.
    for sector in v.chunks_mut(2048) {
        sector[0] |= 0xC0;
    }
    v
}

// The single wiring decision: a cert-route Read Data Key becomes a host-key
// stage; its absence (firmware/vendor unlock, or a non-bus disc) is Passthrough.
#[test]
fn from_read_data_key_maps_handshake_to_stage() {
    let rdk = [0xABu8; 16];
    match BusStage::from_read_data_key(Some(rdk)) {
        BusStage::AacsHostKey(k) => {
            assert_eq!(k, rdk, "cert RDK carries into the host-key stage")
        }
        BusStage::Passthrough => panic!("a Some(read_data_key) must map to AacsHostKey"),
    }
    assert!(
        matches!(BusStage::from_read_data_key(None), BusStage::Passthrough),
        "no read_data_key (firmware/vendor unlock or non-bus disc) must map to Passthrough"
    );
}

#[test]
fn without_a_map_every_sector_is_debussed() {
    let rdk = [0x5Au8; 16];
    let clear = clear_content(2);
    let mut wire = clear.clone();
    encrypt_bus(&mut wire, &rdk);
    assert_ne!(wire, clear);
    debus_read(None, &mut wire, &rdk, 0, &mut |_| None);
    assert_eq!(wire, clear);
}

// Only the middle one of three sectors is content, and only it is encrypted.
#[test]
fn a_map_is_asked_for_each_sector_of_a_read() {
    let rdk = [0x44u8; 16];
    let clear = clear_content(3);
    let mut wire = clear.clone();
    encrypt_bus(&mut wire[SECTOR_BYTES..2 * SECTOR_BYTES], &rdk);
    let mut gate = BusGate::new(Arc::new(BusMap::from_ranges(&[(301, 1)])));
    debus_read(Some(&mut gate), &mut wire, &rdk, 300, &mut |_| None);
    assert_eq!(wire, clear);
}

// Extents [500,2) + [700,4): unit 0 is 500, 501, 700 (encrypted) and unit 1 is 701..704 (clear).
// Byte 0 of sector 700 says clear; only the map leads to the unit's head.
#[test]
fn a_unit_split_across_extents_is_decided_by_its_head() {
    let rdk = [0x47u8; 16];
    let mut clear = clear_content(4); // LBAs 700..704
    clear[0] &= !0xC0;
    clear[SECTOR_BYTES] &= !0xC0;
    let mut wire = clear.clone();
    encrypt_bus(&mut wire[..SECTOR_BYTES], &rdk);
    let mut g = BusGate::new(Arc::new(BusMap::from_files(vec![vec![(500, 2), (700, 4)]])));
    let mut heads = Vec::new();
    g.debus(&mut wire, &rdk, 700, &mut |h| {
        heads.push(h);
        Some(0xC0)
    });
    assert_eq!(wire, clear);
    assert_eq!(heads, [500]);
    // Between the extents there is no content.
    let mut gap = clear_content(1);
    g.debus(&mut gap, &rdk, 600, &mut |_| unreachable!());
    assert_eq!(gap, clear_content(1));
}

// One sector of the wire image at `lba` (source based at `base`).
fn sector(v: &[u8], base: u32, lba: u32) -> &[u8] {
    let at = (lba - base) as usize * SECTOR_BYTES;
    &v[at..at + SECTOR_BYTES]
}

// Overlapping files (SSIF re-listing an m2ts extent) resolve to one span; an
// unreadable unit head defaults to de-bus (BEE disc norm).
#[test]
fn bus_map_overlap_and_unreadable_head() {
    let map = BusMap::from_files(vec![vec![(100, 6)], vec![(97, 12)]]);
    assert_eq!(map.covered_ranges(), vec![(97, 12)]);
    let at = |l| {
        map.locate(l)
            .map(|o| o.map(|x| (x.file, x.unit, x.head_in_span)))
    };
    assert_eq!(at(100), Some(Some((1, 1, Some(100)))), "SSIF span wins");
    assert_eq!(at(108), Some(Some((1, 3, Some(106)))));
    assert_eq!(at(109), None);

    let rdk = [0x52u8; 16];
    let mut clear = clear_content(1);
    clear[0] &= !0xC0;
    let mut wire = clear.clone();
    encrypt_bus(&mut wire, &rdk);
    let mut g = BusGate::new(Arc::new(BusMap::from_files(vec![vec![(10, 3)]])));
    let mut buf = wire.clone();
    g.debus(&mut buf, &rdk, 11, &mut |_| None);
    assert_eq!(buf, clear, "unknown head CPI must de-bus");
}

// A head that was unreadable once and is clear when later read: the guess made
// meanwhile must not decide the whole unit.
#[test]
fn host_key_head_guess_is_replaced_by_the_measured_head() {
    let rdk = [0x62u8; 16];
    let mut clear = clear_content(3); // LBAs 300..303
    for l in 0..3 {
        clear[l * SECTOR_BYTES] &= !0xC0;
    }
    let mut wire = clear.clone();
    encrypt_bus(&mut wire, &rdk);
    let map = Arc::new(BusMap::from_files(vec![vec![(300, 3)]]));
    let mut g = BusGate::new(map);
    // First pass: sector 301 alone, head 300 unreadable -> guessed encrypted.
    let mut b = sector(&wire, 300, 301).to_vec();
    g.debus(&mut b, &rdk, 301, &mut |_| None);
    // Second pass: the whole unit with its real (clear) head.
    let mut all = clear.clone();
    g.debus(&mut all, &rdk, 300, &mut |_| {
        unreachable!("head is in the buffer")
    });
    assert_eq!(all, clear, "a clear unit must pass through untouched");
}

// Any copy-permission bit set means encrypted (CPI 01/10/11), not just the top bit.
#[test]
fn host_key_any_cpi_bit_marks_the_unit_encrypted() {
    let rdk = [0x63u8; 16];
    for (head, encrypted) in [(0x00u8, false), (0x40, true), (0x80, true), (0xC0, true)] {
        let mut clear = clear_content(3);
        clear[0] = (clear[0] & !0xC0) | head;
        let mut wire = clear.clone();
        if encrypted {
            encrypt_bus(&mut wire, &rdk);
        }
        let mut g = BusGate::new(Arc::new(BusMap::from_files(vec![vec![(300, 3)]])));
        g.debus(&mut wire, &rdk, 300, &mut |_| None);
        assert_eq!(wire, clear, "head byte0 {head:#x}");
    }
}

// The decision is kept per (file, unit): interleaved reads of two files' mid-unit
// sectors fetch each head once, and unit 0 of one file does not decide the other's.
#[test]
fn host_key_decisions_are_keyed_by_file_and_unit() {
    let rdk = [0x64u8; 16];
    let mut clear = clear_content(6); // file 0 = 300..303 (CPI set), file 1 = 303..306 (clear)
    clear[3 * SECTOR_BYTES] &= !0xC0;
    let mut wire = clear.clone();
    encrypt_bus(&mut wire[..3 * SECTOR_BYTES], &rdk);
    let map = Arc::new(BusMap::from_files(vec![vec![(300, 3)], vec![(303, 3)]]));
    let mut g = BusGate::new(map);
    let mut heads = Vec::new();
    for lba in [301u32, 304, 302, 305] {
        let mut b = sector(&wire, 300, lba).to_vec();
        g.debus(&mut b, &rdk, lba, &mut |h| {
            heads.push(h);
            Some(sector(&clear, 300, h)[0])
        });
        assert_eq!(b, sector(&clear, 300, lba), "lba {lba}");
    }
    assert_eq!(heads, vec![300, 303], "each head fetched once");
}

// The per-unit cache is bounded: it is cleared rather than growing with the disc.
#[test]
fn host_key_cpi_cache_stays_bounded() {
    let units = CPI_CACHE_MAX as u32 + 8;
    let map = Arc::new(BusMap::from_files(vec![vec![(0, units * 3)]]));
    let mut g = BusGate::new(map);
    let rdk = [0x65u8; 16];
    let mut buf = clear_content(1);
    buf[0] &= !0xC0;
    for u in 0..units {
        g.debus(&mut buf, &rdk, u * 3 + 1, &mut |_| Some(0));
        assert!(g.cpi.len() <= CPI_CACHE_MAX);
    }
    assert!(g.cpi.len() < units as usize);
}

// Unrecorded extents keep file offsets: [500,1) + hole(1) + [700,4) puts
// 700 in unit 0 (head 500) and 701 at the head of unit 1.
#[test]
fn bus_map_holes_advance_the_file_offset() {
    let map = BusMap::new(vec![vec![(Some(500), 1), (None, 1), (Some(700), 4)]], &[]);
    let at = |l| {
        map.locate(l)
            .map(|o| o.map(|x| (x.file, x.unit, x.head_in_span)))
    };
    assert_eq!(at(700), Some(Some((0, 0, None))));
    assert_eq!(map.file_lba(0, 0), Some(500));
    assert_eq!(map.file_lba(0, 1), None, "hole has no LBA");
    assert_eq!(at(701), Some(Some((0, 1, Some(701)))));
}

// Content of unknown alignment (a title extent no stream file covers) is always
// de-bussed with no head read; files win where they overlap it.
#[test]
fn bus_map_unknown_regions_always_debus_and_yield_to_files() {
    let map = BusMap::new(vec![vec![(Some(100), 6)]], &[(98, 10), (900, 3)]);
    assert_eq!(map.covered_ranges(), vec![(98, 10), (900, 3)]);
    assert!(matches!(map.locate(99), Some(None)));
    assert!(matches!(map.locate(100), Some(Some(_))), "file wins");
    let rdk = [0x73u8; 16];
    let mut clear = clear_content(1);
    clear[0] &= !0xC0; // own byte 0 says clear; must not matter
    let mut wire = clear.clone();
    encrypt_bus(&mut wire, &rdk);
    let mut g = BusGate::new(Arc::new(map));
    let mut buf = wire.clone();
    g.debus(&mut buf, &rdk, 901, &mut |_| {
        panic!("no head read for unknown")
    });
    assert_eq!(buf, clear);
}

// Unit-aligned reads measure every head in their own buffer: nothing goes into the cache,
// and every unit is still decided right (clear units untouched, flagged ones de-bussed).
#[test]
fn host_key_in_buffer_heads_are_not_cached() {
    let rdk = [0x66u8; 16];
    let units = 40u32;
    let mut clear = clear_content(units as usize * 3);
    for u in (0..units as usize).filter(|u| u % 3 == 0) {
        clear[u * 3 * SECTOR_BYTES] &= !0xC0;
    }
    let mut wire = clear.clone();
    for u in (0..units as usize).filter(|u| u % 3 != 0) {
        let at = u * 3 * SECTOR_BYTES;
        encrypt_bus(&mut wire[at..at + 3 * SECTOR_BYTES], &rdk);
    }
    let map = Arc::new(BusMap::from_files(vec![vec![(300, units * 3)]]));
    let mut g = BusGate::new(map);
    for chunk in 0..(units / 4) as usize {
        let at = chunk * 12 * SECTOR_BYTES;
        let mut b = wire[at..at + 12 * SECTOR_BYTES].to_vec();
        g.debus(&mut b, &rdk, 300 + chunk as u32 * 12, &mut |_| {
            unreachable!("every head is in its own buffer")
        });
        assert!(b == clear[at..at + 12 * SECTOR_BYTES], "chunk {chunk}");
    }
    assert!(g.cpi.is_empty(), "in-buffer heads are not remembered");
}

// A read that continues mid-unit uses the decision carried in `last`: no head re-read.
#[test]
fn host_key_a_continuing_read_reuses_the_last_unit_decision() {
    let rdk = [0x67u8; 16];
    let clear = clear_content(6); // LBAs 300..306, two units, both flagged
    let mut wire = clear.clone();
    for unit in wire.chunks_mut(3 * SECTOR_BYTES) {
        encrypt_bus(unit, &rdk);
    }
    let map = Arc::new(BusMap::from_files(vec![vec![(300, 6)]]));
    let mut g = BusGate::new(map);
    let mut first = wire[..4 * SECTOR_BYTES].to_vec();
    g.debus(&mut first, &rdk, 300, &mut |_| {
        unreachable!("heads in buffer")
    });
    let mut rest = wire[4 * SECTOR_BYTES..].to_vec();
    g.debus(&mut rest, &rdk, 304, &mut |_| {
        unreachable!("`last` covers unit 1")
    });
    first.extend_from_slice(&rest);
    assert_eq!(first, clear);
    assert!(g.cpi.is_empty());
}

// A head that cannot be read is asked for once per buffer, not once per sector.
#[test]
fn an_unreadable_head_is_read_once_per_buffer() {
    let map = Arc::new(BusMap::from_files(vec![vec![(300, 3)]]));
    let mut g = BusGate::new(map);
    let mut buf = vec![0u8; 2 * SECTOR_BYTES];
    let mut calls = 0;
    g.debus(&mut buf, &[0x11; 16], 301, &mut |_| {
        calls += 1;
        None
    });
    assert_eq!(calls, 1);
}

// Both lengths come from the disc: the gaps are found without pairing every range with
// every span.
#[test]
fn many_unknown_ranges_over_many_files_build_quickly() {
    let files: Vec<_> = (0..20_000u32).map(|i| vec![(Some(2 * i), 1)]).collect();
    let unknown = vec![(39_998u32, 1u32); 100_000];
    let t = std::time::Instant::now();
    let map = BusMap::new(files, &unknown);
    assert!(t.elapsed().as_secs() < 5, "{:?}", t.elapsed());
    assert_eq!(map.covered_ranges().len(), 20_000);
}

// Unknown ranges cover only what no file does, whatever their order or overlap.
#[test]
fn unknown_ranges_fill_only_the_gaps() {
    let files = vec![vec![(Some(100u32), 6u32), (Some(110), 2)]];
    let map = BusMap::new(files, &[(108, 6), (98, 10), (98, 4), (900, 3)]);
    assert_eq!(map.covered_ranges(), vec![(98, 16), (900, 3)]);
    assert!(matches!(map.locate(103), Some(Some(_))));
    assert!(matches!(map.locate(107), Some(None)));
}

// One key schedule per buffer, not one per 2048-byte sector: the key is the same for all.
#[test]
fn a_read_expands_the_read_data_key_once() {
    use crate::test_util::KEY_EXPANSIONS;
    let mut unit = vec![0x47u8; 3 * SECTOR_BYTES];
    KEY_EXPANSIONS.with(|c| c.set(0));
    debus_read(None, &mut unit, &[0x4E; 16], 0, &mut |_| None);
    assert_eq!(KEY_EXPANSIONS.with(|c| c.get()), 1);
}
