//! A folder read as an image by the rest of the library. What the image itself must hold is tested in
//! the crate `udf`.

use super::*;
use crate::udf;
use std::io::Write;
use std::path::PathBuf;

/// A scratch directory that removes itself.
pub(crate) struct Scratch(PathBuf);

impl Scratch {
    fn new(tag: &str) -> Self {
        let p = Self::unique_path(tag);
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }

    // A monotonic counter, not a timestamp: macOS's clock resolves to only a microsecond, which
    // collides across parallel tests sharing a tag.
    fn unique_path(tag: &str) -> PathBuf {
        static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let uniq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut p = std::env::temp_dir();
        p.push(format!(
            "freemkv-dirimage-{tag}-{}-{uniq}",
            std::process::id()
        ));
        p
    }
    pub(crate) fn path(&self) -> &Path {
        &self.0
    }
    fn file(&self, rel: &str, bytes: &[u8]) {
        let p = self.0.join(rel);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        let mut f = std::fs::File::create(&p).unwrap();
        f.write_all(bytes).unwrap();
    }
    fn dir(&self, rel: &str) {
        std::fs::create_dir_all(self.0.join(rel)).unwrap();
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Deterministic filler so a mis-offset read is visible as wrong CONTENT, not
/// just a wrong length.
fn pattern(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| (i as u32).wrapping_mul(31).wrapping_add(seed as u32) as u8)
        .collect()
}

/// A minimal but structurally real Blu-ray folder.
fn bdmv_scratch() -> (Scratch, Vec<u8>, Vec<u8>) {
    let s = Scratch::new("bdmv");
    let index = pattern(1, 100);
    let clip = pattern(7, 5000);
    s.file("BDMV/index.bdmv", &index);
    s.file("BDMV/PLAYLIST/00000.mpls", &pattern(3, 300));
    s.file("BDMV/CLIPINF/00000.clpi", &pattern(5, 700));
    s.file("BDMV/STREAM/00000.m2ts", &clip);
    (s, index, clip)
}

/// End to end through the real scanner: a DVD folder must enumerate titles the
/// same way an ISO of the same disc would, which is the whole point of
/// synthesizing a real filesystem rather than faking a tree.
#[test]
fn scan_image_enumerates_a_bdmv_folder() {
    let (s, _, _) = bdmv_scratch();
    let mut img = DirImage::open(s.path()).unwrap();
    let cap = img.capacity_sectors();
    // Playlist is filler, no titles expected; this asserts the scan reaches the
    // BD enumerator at all (would return `UdfNotFilesystem` if unparseable).
    let disc = crate::disc::Disc::scan_image(&mut img, cap, &crate::disc::ScanOptions::default())
        .expect("scan_image must accept a synthesized BDMV image");
    assert!(!disc.encrypted, "a decrypted folder has no AACS directory");
    assert_eq!(disc.content_format, crate::disc::ContentFormat::BdTs);
    assert_eq!(disc.capacity_sectors, cap);
}

// ── Folder-level encryption verdict (`session::scan_dir`) ───────────────────

/// A one-PlayItem MPLS long enough that `parse_playlist` keeps it (it drops
/// anything under 30 s as a menu stub).
pub(crate) fn one_item_mpls(clip_id: &[u8; 5]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"MPLS0200");
    buf.extend_from_slice(&40u32.to_be_bytes()); // playlist_start
    buf.extend_from_slice(&[0u8; 28]); // mark_start placeholder + pad to 40

    let pl = buf.len();
    buf.extend_from_slice(&[0u8; 4]); // length placeholder
    buf.extend_from_slice(&[0u8; 2]); // reserved
    buf.extend_from_slice(&1u16.to_be_bytes()); // num_play_items
    buf.extend_from_slice(&[0u8; 2]); // num_sub_paths

    let mut item = Vec::new();
    item.extend_from_slice(clip_id);
    item.extend_from_slice(b"M2TS");
    item.push(0); // connection condition
    item.extend_from_slice(&[0u8; 2]);
    item.extend_from_slice(&0u32.to_be_bytes()); // in_time
    item.extend_from_slice(&(45_000u32 * 120).to_be_bytes()); // out_time: 2 min
    item.extend_from_slice(&[0u8; 8]); // UO mask
    item.push(0);
    item.push(0);
    item.extend_from_slice(&[0u8; 2]);
    // Empty STN table: length, reserved, eight zero counts, reserved.
    item.extend_from_slice(&16u16.to_be_bytes());
    item.extend_from_slice(&[0u8; 16]);
    buf.extend_from_slice(&(item.len() as u16).to_be_bytes());
    buf.extend_from_slice(&item);

    let pl_len = (buf.len() - pl - 4) as u32;
    buf[pl..pl + 4].copy_from_slice(&pl_len.to_be_bytes());

    let mark_start = buf.len() as u32;
    buf[12..16].copy_from_slice(&mark_start.to_be_bytes());
    buf.extend_from_slice(&2u32.to_be_bytes());
    buf.extend_from_slice(&0u16.to_be_bytes()); // no marks
    buf
}

/// A CLPI with only the fields `clpi::packet_count` needs: magic and the source packet count at 56.
pub(crate) fn minimal_clpi(source_packets: u32) -> Vec<u8> {
    let mut d = vec![0u8; 60];
    d[0..4].copy_from_slice(b"HDMV");
    d[4..8].copy_from_slice(b"0200");
    d[56..60].copy_from_slice(&source_packets.to_be_bytes());
    d
}

// A BD folder that enumerates a title, so the AACS content probe has an extent to sample;
// `scrambled` sets the CPI bits and withholds TS sync.
pub(crate) fn playable_bdmv(tag: &str, scrambled: bool) -> Scratch {
    let s = Scratch::new(tag);
    let packets = 4096u32;
    let mut m2ts = vec![0x5Au8; packets as usize * 192];
    for p in m2ts.chunks_mut(192) {
        p[0] = if scrambled { 0xC0 } else { 0x00 };
        p[4] = if scrambled { 0xAB } else { 0x47 };
    }
    s.file("BDMV/index.bdmv", &pattern(1, 64));
    s.file("BDMV/PLAYLIST/00000.mpls", &one_item_mpls(b"00000"));
    s.file("BDMV/CLIPINF/00000.clpi", &minimal_clpi(packets));
    s.file("BDMV/STREAM/00000.m2ts", &m2ts);
    s
}

/// The folder must enumerate a title through the real BD scanner — the whole
/// reason for synthesizing a filesystem instead of faking a tree.
#[test]
fn a_bd_folder_enumerates_its_title_through_scan_dir() {
    let s = playable_bdmv("play", false);
    let (disc, _reader) =
        crate::session::scan_dir(s.path(), crate::disc::ScanOptions::default()).unwrap();
    assert_eq!(disc.titles.len(), 1, "the playlist must produce one title");
    assert!(!disc.titles[0].extents.is_empty(), "with real extents");
    assert!(!disc.encrypted);
}

/// A folder that kept its `AACS/` directory but whose content is in the clear
/// must be treated as DECRYPTED. Tree shape claims encryption;
/// the content is the evidence that overrides it.
#[test]
fn an_aacs_directory_over_clear_content_is_treated_as_decrypted() {
    let s = playable_bdmv("aacsclear", false);
    s.file("AACS/Unit_Key_RO.inf", &[0u8; 64]);
    s.file("AACS/MKB_RO.inf", &[0u8; 64]);

    // Without the probe this is what the scan alone concludes.
    let mut img = DirImage::open(s.path()).unwrap();
    let cap = img.capacity_sectors();
    let raw =
        crate::disc::Disc::scan_image(&mut img, cap, &crate::disc::ScanOptions::default()).unwrap();
    assert!(raw.encrypted, "tree shape alone says encrypted");

    let (disc, _reader) =
        crate::session::scan_dir(s.path(), crate::disc::ScanOptions::default()).unwrap();
    assert!(
        !disc.encrypted,
        "sampled content units are clear, so the folder is decrypted"
    );
    assert!(disc.aacs_error.is_none(), "and no key is demanded");
}

/// The other verdict: a folder whose content units really are flagged and scrambled is
/// a raw encrypted copy. It keeps its AACS verdict, so it is keyed and decrypted like an
/// image of the same disc (every input passes the one decryption stage).
#[test]
fn an_aacs_folder_with_scrambled_content_scans_encrypted() {
    let s = playable_bdmv("aacsenc", true);
    s.file("AACS/Unit_Key_RO.inf", &[0u8; 64]);
    s.file("AACS/MKB_RO.inf", &[0u8; 64]);
    let (disc, _reader) =
        crate::session::scan_dir(s.path(), crate::disc::ScanOptions::default()).unwrap();
    assert!(disc.encrypted, "scrambled content keeps the AACS verdict");
    assert!(disc.aacs.is_some());
}

// ── The OTHER door: `dir://` through the PES input path ─────────────────────
// `scan_dir` and `mux::resolve::input("dir://…")` once disagreed: only `scan_dir`
// re-judged the verdict from CONTENT. Fixed via `apply_folder_encryption_verdict`.

/// The two doors must AGREE: same folder, same verdict, same extents. Stated as a differential,
/// not a bare is_ok(), so it cannot go vacuous.
#[test]
fn both_doors_agree_on_a_clear_folder_that_kept_its_aacs_directory() {
    // Spawns the prefetch producer, a Drive holder.
    let _serial = crate::sector::prefetched::holder_test_lock();
    // `s` MUST outlive `stream`: the pipeline's producer thread is still
    // reading the folder until the stream is dropped, and `Scratch::drop`
    // removes the directory out from under it.
    let s = playable_bdmv("dirdoor", false);
    s.file("AACS/Unit_Key_RO.inf", &[0u8; 64]);
    s.file("AACS/MKB_RO.inf", &[0u8; 64]);

    // Door 1 — the scan path.
    let (disc, _reader) =
        crate::session::scan_dir(s.path(), crate::disc::ScanOptions::default()).unwrap();
    assert!(
        !disc.encrypted,
        "door 1 must judge the clear folder decrypted"
    );
    let scanned_extents = disc.titles[0].extents.clone();
    assert!(
        !scanned_extents.is_empty(),
        "fixture must have real extents"
    );

    // Door 2 — the PES input path the CLI actually rips through.
    let url = format!("dir://{}", s.path().display());
    let stream = crate::input(
        &url,
        &crate::InputOptions::default(),
        &crate::ctx::Ctx::default(),
    )
    .expect("dir:// input must open a clear folder, exactly as scan_dir does");
    assert_eq!(
        stream.info().extents,
        scanned_extents,
        "the two doors selected different titles from the same folder"
    );
    drop(stream);
}

// An ISO probe runs the same verdict when encrypted with no AACS state (key file stripped):
// clear content is judged decrypted, scrambled content keeps the verdict.
#[test]
fn an_encrypted_verdict_without_aacs_state_is_rejudged_from_content() {
    for (scrambled, want) in [(false, false), (true, true)] {
        let s = playable_bdmv("noaacsstate", scrambled);
        let (mut disc, mut reader) =
            crate::session::scan_dir(s.path(), crate::disc::ScanOptions::default()).unwrap();
        disc.encrypted = true;
        disc.aacs = None;
        crate::session::apply_folder_encryption_verdict(&mut reader, &mut disc, None).unwrap();
        assert_eq!(disc.encrypted, want);
    }
}

// HP3: the `Url` arm reports read progress like every other arm (it used to pass no events).
#[test]
fn a_dir_url_mux_reports_read_progress_to_the_ctx() {
    let _serial = crate::sector::prefetched::holder_test_lock();
    let s = playable_bdmv("direvents", false);
    let read = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let seen = read.clone();
    let ctx =
        crate::Ctx::default().with_events(std::sync::Arc::new(move |e: &crate::Event<'_>| {
            if let crate::Event::BytesRead { bytes, .. } = *e {
                seen.store(bytes, std::sync::atomic::Ordering::Relaxed);
            }
        }));
    let url = format!("dir://{}", s.path().display());
    // The fixture's TS carries no PES, so the drain refuses as NoStreams after reading it all.
    let _ = crate::mux_url(&url, None, "null://", &crate::MuxOptions::default(), &ctx);
    assert_eq!(
        read.load(std::sync::atomic::Ordering::Relaxed),
        4096 * 192,
        "every byte of the title's extent was reported read"
    );
}

// An ISO (folder=false) of a decrypted BD that kept `AACS/` but lost its key file scans
// encrypted with no AACS state; `probe_image` must re-judge it from content (the
// `folder || iso` condition) so it muxes clear rather than refusing NoDiscKey/E7031.
#[test]
fn an_iso_of_a_clear_bd_with_a_stripped_key_file_probes_clear() {
    use crate::sector::SectorSource;
    let s = playable_bdmv("isostripped", false);
    s.file("AACS/MKB_RO.inf", &[0u8; 64]);
    let mut img = DirImage::open(s.path()).unwrap();
    let cap = img.capacity_sectors();
    let iso = Scratch::new("isostripped-out");
    let iso_path = iso.path().join("disc.iso");
    let mut out = std::fs::File::create(&iso_path).unwrap();
    let mut buf = vec![0u8; 64 * 2048];
    let mut lba = 0u32;
    while lba < cap {
        let n = (cap - lba).min(64);
        let b = &mut buf[..n as usize * 2048];
        img.read_sectors(lba, n as u16, b, false).unwrap();
        out.write_all(b).unwrap();
        lba += n;
    }
    drop(out);

    let probe = crate::disc::ScanOptions::default();
    let mut raw = crate::io::file_sector_source::FileSectorSource::open(&iso_path).unwrap();
    let raw_cap = raw.capacity_sectors();
    let before = crate::disc::Disc::scan_image(&mut raw, raw_cap, &probe).unwrap();
    assert!(
        before.encrypted && before.aacs.is_none(),
        "fixture must scan encrypted with no AACS state"
    );

    let (disc, _reader) = crate::mux::source::probe_image(&iso_path, false, &probe).unwrap();
    assert!(!disc.encrypted, "clear content overrides the tree shape");
    crate::keys::disc_gate(&disc, false).expect("a clear ISO passes the gate");
}

// The other verdict, same door: a truly scrambled folder with no key is refused before any
// output with the standard no-key code (E7022), never muxed as ciphertext.
#[test]
fn a_scrambled_folder_with_no_key_is_refused_through_the_dir_url_door() {
    let s = playable_bdmv("dirdoorenc", true);
    s.file("AACS/Unit_Key_RO.inf", &[0u8; 64]);
    s.file("AACS/MKB_RO.inf", &[0u8; 64]);

    let url = format!("dir://{}", s.path().display());
    let err = match crate::input(
        &url,
        &crate::InputOptions::default(),
        &crate::ctx::Ctx::default(),
    ) {
        Ok(_) => panic!("a scrambled folder must not open as a PES source"),
        Err(e) => e,
    };
    assert_eq!(
        crate::error::error_code(&err),
        Some(crate::error::E_NO_DISC_KEY),
        "expected the no-key code, got: {err}"
    );
}

// Diagnostic (opt-in): dump every title an image scan produces, with the
// numbers canonical_title_order sorts on. Run: FMKV_IMAGE=/path/to.iso
// cargo test --lib dump_titles_for_an_image -- --ignored --nocapture
#[test]
#[ignore = "diagnostic: needs FMKV_IMAGE"]
fn dump_titles_for_an_image() {
    let Ok(path) = std::env::var("FMKV_IMAGE") else {
        return;
    };
    let (disc, _r) = crate::session::scan_iso(
        std::path::Path::new(&path),
        crate::disc::ScanOptions::default(),
    )
    .expect("scan");
    println!(
        "capacity_bytes={} format={:?} css_error={:?} titles={}",
        disc.capacity_bytes,
        disc.format,
        disc.css.as_ref().map(|c| format!("{:?}", c.crack_span)),
        disc.titles.len()
    );
    for (i, t) in disc.titles.iter().enumerate() {
        println!(
            "  [{i}] playlist={:<16} dur={:>8.2}s size={:>12} extents={} streams={}",
            t.playlist,
            t.duration_secs,
            t.size_bytes,
            t.extents.len(),
            t.streams.len()
        );
        for e in t.extents.iter().take(3) {
            println!(
                "        extent lba={} sectors={}",
                e.start_lba, e.sector_count
            );
        }
    }
}

/// Diagnostic (opt-in): how many title sets survive `parse_vmg`, and how many
/// titles does each carry? Splits "the set was dropped" from "the set parsed
/// but yielded fewer titles".
#[test]
#[ignore = "diagnostic: needs FMKV_IMAGE"]
fn dump_title_sets_for_an_image() {
    let Ok(path) = std::env::var("FMKV_IMAGE") else {
        return;
    };
    let mut img =
        crate::io::file_sector_source::FileSectorSource::open(std::path::Path::new(&path))
            .expect("open");
    let fs = udf::read_filesystem(&mut img).expect("udf");
    let info = crate::ifo::parse_vmg(&mut img, &fs).expect("parse_vmg");
    let total: usize = info.title_sets.iter().map(|ts| ts.titles.len()).sum();
    println!("title_sets={} total_titles={total}", info.title_sets.len());
    for ts in &info.title_sets {
        println!("  vts={} titles={}", ts.vts_number, ts.titles.len());
    }
}

/// Build an MPLS with N PlayItems, each naming its own clip.
fn multi_item_mpls(clip_ids: &[&[u8; 5]]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"MPLS0200");
    buf.extend_from_slice(&40u32.to_be_bytes());
    buf.extend_from_slice(&[0u8; 28]);

    let pl = buf.len();
    buf.extend_from_slice(&[0u8; 4]);
    buf.extend_from_slice(&[0u8; 2]);
    buf.extend_from_slice(&(clip_ids.len() as u16).to_be_bytes());
    buf.extend_from_slice(&[0u8; 2]);

    for id in clip_ids {
        let mut item = Vec::new();
        item.extend_from_slice(*id);
        item.extend_from_slice(b"M2TS");
        item.push(0);
        item.extend_from_slice(&[0u8; 2]);
        item.extend_from_slice(&0u32.to_be_bytes());
        item.extend_from_slice(&(45_000u32 * 120).to_be_bytes());
        item.extend_from_slice(&[0u8; 8]);
        item.push(0);
        item.push(0);
        item.extend_from_slice(&[0u8; 2]);
        item.extend_from_slice(&16u16.to_be_bytes());
        item.extend_from_slice(&[0u8; 16]);
        buf.extend_from_slice(&(item.len() as u16).to_be_bytes());
        buf.extend_from_slice(&item);
    }

    let pl_len = (buf.len() - pl - 4) as u32;
    buf[pl..pl + 4].copy_from_slice(&pl_len.to_be_bytes());
    let mark_start = buf.len() as u32;
    buf[12..16].copy_from_slice(&mark_start.to_be_bytes());
    buf.extend_from_slice(&2u32.to_be_bytes());
    buf.extend_from_slice(&0u16.to_be_bytes());
    buf
}

// Clip::feed_span is the INPUT to the whole provenance feature, produced in exactly one place;
// every SeamPlan test synthesizes spans by hand, so nothing else checks the producer.
#[test]
fn a_multi_clip_playlist_produces_feed_spans_that_tile_the_feed() {
    let s = Scratch::new("spans");
    let packets = 4096u32;
    let ids: [&[u8; 5]; 3] = [b"00000", b"00001", b"00002"];
    let mut m2ts = vec![0x5Au8; packets as usize * 192];
    for p in m2ts.chunks_mut(192) {
        p[0] = 0x00;
        p[4] = 0x47;
    }
    s.file("BDMV/index.bdmv", &pattern(1, 64));
    s.file("BDMV/PLAYLIST/00000.mpls", &multi_item_mpls(&ids));
    for id in ids {
        let name = std::str::from_utf8(id).unwrap();
        s.file(&format!("BDMV/CLIPINF/{name}.clpi"), &minimal_clpi(packets));
        s.file(&format!("BDMV/STREAM/{name}.m2ts"), &m2ts);
    }

    let (disc, _reader) =
        crate::session::scan_dir(s.path(), crate::disc::ScanOptions::default()).unwrap();
    let title = disc.titles.first().expect("the playlist produces a title");
    assert_eq!(title.clips.len(), 3, "all three PlayItems are kept");

    // Every clip must carry a span, or provenance is simply off for this title.
    let spans: Vec<(u64, u64)> = title
        .clips
        .iter()
        .map(|c| c.feed_span.expect("every clip carries a feed span"))
        .collect();

    // They must tile from 0 with no gap and no overlap: `SeamPlan::from_clips`
    // refuses anything else, so a producer that drifts here silently disables
    // the feature rather than failing.
    let mut expect = 0u64;
    for (i, &(start, end)) in spans.iter().enumerate() {
        assert_eq!(
            start,
            expect,
            "clip {i} starts where clip {} ended",
            i.saturating_sub(1)
        );
        assert!(end > start, "clip {i} spans no bytes");
        expect = end;
    }

    // And the tiling must describe the bytes the muxer will actually be fed:
    // the concatenation of every clip's extents.
    let feed_bytes: u64 = title
        .extents
        .iter()
        .map(|e| e.sector_count as u64 * crate::consts::SECTOR_BYTES as u64)
        .sum();
    assert_eq!(
        expect, feed_bytes,
        "the spans must cover exactly the feed, or a byte offset lands in the wrong clip"
    );
}

// ── Disc::read_structure_files (info --share) ───────────────────────────────

/// A Stop during the file reads is a cancellation, not "file missing".
#[test]
fn read_structure_files_propagates_halt() {
    use crate::sector::SectorSource;
    use std::collections::HashSet;

    // Records every LBA read while parsing the filesystem; later reads of any other
    // LBA (the file data) are answered with Halted.
    struct HaltOnData<'a> {
        inner: &'a mut DirImage,
        seen: HashSet<u32>,
        recording: bool,
    }
    impl SectorSource for HaltOnData<'_> {
        fn read_sectors(
            &mut self,
            lba: u32,
            count: u16,
            buf: &mut [u8],
            recovery: bool,
        ) -> crate::error::Result<usize> {
            if self.recording {
                self.seen.extend(lba..lba + count as u32);
            } else if !self.seen.contains(&lba) {
                return Err(crate::error::Error::Halted);
            }
            self.inner.read_sectors(lba, count, buf, recovery)
        }
    }

    let (s, _, _) = bdmv_scratch();
    let mut img = DirImage::open(s.path()).unwrap();
    let mut rec = HaltOnData {
        inner: &mut img,
        seen: HashSet::new(),
        recording: true,
    };
    udf::read_filesystem(&mut rec).unwrap();
    rec.recording = false;
    let res = crate::disc::Disc::read_structure_files(&mut rec);
    assert!(
        matches!(res, Err(crate::error::Error::Halted)),
        "got {:?}",
        res.map(|f| f.len())
    );
}
