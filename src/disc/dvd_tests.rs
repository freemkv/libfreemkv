//! A DVD's scan, as far as the muxer and the drive.

use super::*;
use crate::udf::fixture::*;
use titles::test_util::dvd::{build_vmg, build_vts};

// A DVD's files at blocks of `PART_START`: an IFO of each kind and, where given, its backup.
fn dvd(files: &[(&str, u32, &[u8])]) -> MemDisc {
    let files = files
        .iter()
        .zip(60..)
        .map(|(&(name, data_lba, data), icb)| file_with(name, icb, data_lba, data.to_vec(), false));
    let video_ts = dir("VIDEO_TS", 50, files.collect(), vec![]);
    volume(&dir("", 10, vec![], vec![video_ts]))
}

// Scans a one-title disc whose IFO declares one MP2 stream (b0, b1), muxes `frame` as its
// first audio frame, and returns the MKV Tracks/Audio/Channels value.
fn scanned_mp2_mkv_channels(b0: u8, b1: u8, frame: &[u8]) -> u8 {
    use crate::mux::mkv::{MkvMuxer, MkvTrack};
    let vts = build_vts(0, 0x00, &[(b0, b1, *b"en")], &[], &[(0, 9)], false);
    let vmg = build_vmg(&[(1, 1, 1)]);
    let mut disc = dvd(&[("VIDEO_TS.IFO", 5000, &vmg), ("VTS_01_0.IFO", 6000, &vts)]);
    let fs = udf::read_filesystem(&mut disc).expect("fs");
    let scan = titles::scan(&mut disc, &fs).expect("scan");
    let t = &scan.titles[0];
    let tracks: Vec<MkvTrack> = t
        .streams
        .iter()
        .filter_map(|s| match s {
            Stream::Video(v) => Some(MkvTrack::video(v)),
            Stream::Audio(a) => Some(MkvTrack::audio(a)),
            _ => None,
        })
        .collect();
    let mut out = std::io::Cursor::new(Vec::new());
    let mut m = MkvMuxer::new(&mut out, &tracks, None, 0.0, &[]).unwrap();
    m.write_frame(0, 0, true, &[1, 2], None, None).unwrap();
    // A count above nch commits after RUN_FRAMES CRC-valid frames in a row.
    for _ in 0..crate::mux::codec::mp2_channels::RUN_FRAMES {
        m.write_frame(1, 0, false, frame, None, None).unwrap();
    }
    m.finish().unwrap();
    let d = out.into_inner();
    let at = d
        .windows(4)
        .position(|w| w == [0x16, 0x54, 0xAE, 0x6B])
        .expect("Tracks");
    let ch = at
        + d[at..]
            .windows(2)
            .position(|w| w == [0x9F, 0x81])
            .expect("Channels");
    d[ch + 2]
}

/// Scan to MKV: IFO coding mode 3 declares 6 channels ("channels-1" = 5); the stored 0xC0
/// base has an extension stream, so the track holds the stereo base only.
#[test]
fn scan_to_mkv_mp2_mode3_with_extension_stream_is_stereo() {
    use crate::mux::codec::mp2_channels::tests::{MC_3_2_LFE, Mc, STEREO_256, Spec, write};
    let f = write(Spec {
        mc: Some(Mc {
            ext: true,
            ..MC_3_2_LFE
        }),
        ..STEREO_256
    })
    .0;
    // mpucoder IFO: coding mode "3 Mpeg-2ext", byte 1 bits 2-0 "channels-1".
    assert_eq!(scanned_mp2_mkv_channels(0x60, 0x05, &f), 2);
}

/// Scan to MKV with the multichannel data stored in the base frame.
/// This is per spec; do not change without a spec citation proving otherwise.
#[test]
fn scan_to_mkv_mp2_mode3_without_extension_stream_keeps_5_1() {
    use crate::mux::codec::mp2_channels::tests::{MC_3_2_LFE, STEREO_256, Spec, write};
    let f = write(Spec {
        mc: Some(MC_3_2_LFE),
        ..STEREO_256
    })
    .0;
    // 13818-3 §2.5.2.13: "'0' no extension stream present" with 3/2 + LFE.
    assert_eq!(scanned_mp2_mkv_channels(0x60, 0x05, &f), 6);
}

// Where the disc of the next test keeps its IFOs and their backups.
const VMG_IFO: u32 = PART_START + 5000;
const VTS_IFO: u32 = PART_START + 6000;
const VMG_BUP: u32 = PART_START + 7000;
const VTS_BUP: u32 = PART_START + 8000;

// An IFO whose sector hangs the drive is a damaged IFO: its backup is used, and without one
// only the titles under it are lost. A bus that dies there ends the scan, at once: "no titles"
// would look like an empty disc.
#[test]
fn a_hanging_ifo_uses_its_backup_and_a_dead_bus_ends_the_scan() {
    let scan = |bup_ok: bool, at: &[u32], fault: fn() -> Error, sectors: u32, after| {
        let vmg = build_vmg(&[(1, 1, 1)]);
        let vts = build_vts(1000, 0x00, &[], &[], &[(0, 99)], false);
        let garbage = vec![0x55; 4096];
        let (vmg_bup, vts_bup) = if bup_ok {
            (&vmg, &vts)
        } else {
            (&garbage, &garbage)
        };
        let mut disc = dvd(&[
            ("VIDEO_TS.IFO", VMG_IFO - PART_START, &vmg),
            ("VTS_01_0.IFO", VTS_IFO - PART_START, &vts),
            ("VIDEO_TS.BUP", VMG_BUP - PART_START, vmg_bup),
            ("VTS_01_0.BUP", VTS_BUP - PART_START, vts_bup),
        ]);
        let udf = udf::read_filesystem(&mut disc).expect("fs");
        let mut src = FaultyDisc::new(disc, at, fault, sectors).after(after);
        let titles = Disc::scan_fs(&mut src, 500_000, &ScanOptions::default(), udf);
        let titles = titles.map(|d| d.titles.len());
        (titles, src.reads.len() - src.failed_at.unwrap_or(0))
    };
    let hangs = AfterFault::SameSectors;
    for pair in [[VMG_IFO, VMG_BUP], [VTS_IFO, VTS_BUP]] {
        for fault in BUS_FAULTS.into_iter().chain([bad_sector as fn() -> Error]) {
            let (r, _) = scan(true, &pair[..1], fault, 0, hangs);
            assert!(matches!(r, Ok(1)), "{pair:?}: the backup reads: {r:?}");
            let (r, _) = scan(false, &pair[..1], fault, 0, hangs);
            assert!(matches!(r, Ok(0)), "{pair:?}, bad backup: {r:?}");
            let (r, _) = scan(true, &pair, fault, 0, hangs);
            assert!(matches!(r, Ok(0)), "{pair:?}: {r:?}");
        }
        let (image, _) = scan(true, &pair, failed_read_call, 500_000, hangs);
        assert!(matches!(image, Ok(0)), "{pair:?}, image: {image:?}");
        for fault in BUS_FAULTS {
            let (r, later) = scan(true, &pair[..1], fault, 0, AfterFault::Dead);
            assert!(
                matches!(&r, Err(e) if e.code() == fault().code()),
                "{pair:?}: {r:?}"
            );
            // Its repeat, and the read of a known-good sector.
            assert!(later <= 2, "{pair:?}: {later} more reads of a dead bus");
        }
    }
}
