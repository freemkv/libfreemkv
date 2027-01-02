//! Test fixtures for libfreemkv and its consumers (feature `test-util`; also built
//! for this crate's own unit tests). Never enabled in a release build.
//!
//! - [`unit_key_ro`]: a spec-laid-out `Unit_Key_RO.inf` (KS-12, KS-13, KS-14).
//! - [`aacs_state`]: the one sanctioned way to build an [`AacsState`] outside the
//!   library (consumer guard tests ban `AacsState { .. }` literals).
//! - [`encrypted_bd_image`]: a real UDF image whose stream files are AACS-encrypted
//!   per aligned unit on each file's own grid (KS-1, KS-2, KS-3).
//! - [`CountingSource`]: a [`SectorSource`] wrapper that logs every read.
//! - [`decrypt_unit`]: the aligned-unit decrypt, for tests that check ciphertext.
//! - [`damage_unit_seed`]: an aligned unit whose first sector read back as garbage.
//! - [`synthetic_bd_clip`]: a muxable clear BD-TS clip (MPEG-2 + two AC-3) for goldens.
//! - [`FakeTransport`]: a scripted drive with a state model for Stop tests (stop §5.0).

use crate::aacs::content::ALIGNED_UNIT_LEN;
use crate::aacs::mkb::AacsVersion;
use crate::consts::{BD_SOURCE_PACKET_BYTES, SECTOR_BYTES};
use crate::disc::AacsState;
use crate::error::Result;
use crate::sector::SectorSource;
use std::sync::{Arc, Mutex};

/// Bytes before `Unit_Key_Block()` that hold the start address and the reserved
/// field: KS-12, "Unit_Key_Block_start_address … 32" then "Reserved for future use 96".
const HEADER_START: usize = 16;

/// A `Unit_Key_RO.inf` holding `encrypted_keys` (CPS units 1..=n) and one Title per
/// `title_cps` entry (its 1-based CPS unit number, KS-11), laid out per KS-12/13/14:
/// the header at byte 16, First Playback and Top Menu in CPS unit 1, then
/// `Unit_Key_Block()` at a 16-byte-aligned start address with each key after its two
/// 16-byte MACs. `version` sets the key stride (48 for AACS 1.0; 64 for 2.x, KS-25).
pub fn unit_key_ro(
    version: AacsVersion,
    encrypted_keys: &[[u8; 16]],
    title_cps: &[u16],
) -> Vec<u8> {
    let n_keys = u16::try_from(encrypted_keys.len()).expect("at most 65535 CPS units");
    let n_titles = u16::try_from(title_cps.len()).expect("at most 65535 titles");
    let header_end = HEADER_START + 10 + 4 * title_cps.len();
    let start = header_end.next_multiple_of(16);
    let stride = match version {
        AacsVersion::V10 => 48,
        AacsVersion::V20 | AacsVersion::V21 => 64,
    };
    let mut v = vec![0u8; start + 48 + stride * encrypted_keys.len().max(1)];
    v[..4].copy_from_slice(&(start as u32).to_be_bytes());
    // KS-13: Application_Type (= 01₁₆), Num_of_BD_Directory (= 01₁₆); FP @20, TM @22.
    v[HEADER_START] = 1;
    v[HEADER_START + 1] = 1;
    v[HEADER_START + 4..HEADER_START + 6].copy_from_slice(&1u16.to_be_bytes());
    v[HEADER_START + 6..HEADER_START + 8].copy_from_slice(&1u16.to_be_bytes());
    v[HEADER_START + 8..HEADER_START + 10].copy_from_slice(&n_titles.to_be_bytes());
    for (i, cps) in title_cps.iter().enumerate() {
        // KS-13: "(reserved) 16 … CPS_Unit_number for Title#J in Directory #I 16".
        let at = HEADER_START + 10 + 4 * i + 2;
        v[at..at + 2].copy_from_slice(&cps.to_be_bytes());
    }
    v[start..start + 2].copy_from_slice(&n_keys.to_be_bytes());
    for (i, key) in encrypted_keys.iter().enumerate() {
        // KS-14: 16-byte block head, "MAC of PMSN#I 128 … MAC of Device Binding Nonce#I 128".
        let at = start + 48 + stride * i;
        v[at..at + 16].copy_from_slice(key);
    }
    v
}

/// Builds an [`AacsState`] for a test: start from [`aacs_state`], set what the test
/// needs, then [`AacsStateBuilder::build`]. Defaults: AACS 1.0, no bus encryption,
/// no MKB version, empty disc hash, a zero Volume ID, and empty `uk_ro` / `mkb`.
#[must_use]
pub struct AacsStateBuilder {
    state: AacsState,
}

/// Start an [`AacsStateBuilder`] with the defaults it documents.
pub fn aacs_state() -> AacsStateBuilder {
    AacsStateBuilder {
        state: AacsState {
            version: 1,
            bus_encryption: false,
            bus_encryption_flag: Some(false),
            mkb_version: None,
            disc_hash: String::new(),
            volume_id: [0u8; 16],
            uk_ro: Vec::<u8>::new().into(),
            mkb: Vec::<u8>::new().into(),
        },
    }
}

impl AacsStateBuilder {
    pub fn version(mut self, version: u8) -> Self {
        self.state.version = version;
        self
    }
    pub fn bus_encryption(mut self, on: bool) -> Self {
        self.state.bus_encryption = on;
        self.state.bus_encryption_flag = Some(on);
        self
    }

    /// The certificate's own flag, where it differs from what `bus_encryption` set.
    pub fn bus_encryption_flag(mut self, flag: Option<bool>) -> Self {
        self.state.bus_encryption_flag = flag;
        self
    }
    pub fn mkb_version(mut self, v: Option<u32>) -> Self {
        self.state.mkb_version = v;
        self
    }
    pub fn disc_hash(mut self, hash: impl Into<String>) -> Self {
        self.state.disc_hash = hash.into();
        self
    }
    pub fn volume_id(mut self, vid: [u8; 16]) -> Self {
        self.state.volume_id = vid;
        self
    }
    pub fn uk_ro(mut self, bytes: impl Into<Arc<[u8]>>) -> Self {
        self.state.uk_ro = bytes.into();
        self
    }
    pub fn mkb(mut self, bytes: impl Into<Arc<[u8]>>) -> Self {
        self.state.mkb = bytes.into();
        self
    }
    pub fn build(self) -> AacsState {
        self.state
    }
}

/// One stream file of an [`encrypted_bd_image`]: its path under the image root
/// (e.g. `"BDMV/STREAM/00001.m2ts"`), its length in sectors (rounded up to a whole
/// number of aligned units, the tail padded), and the CPS unit key its units are encrypted with
/// (`None`: clear content, every Copy_permission_indicator `00₂`).
#[derive(Debug, Clone)]
pub struct BdFile {
    pub path: String,
    pub sectors: u32,
    pub key: Option<[u8; 16]>,
    clip: Option<Arc<Vec<u8>>>,
}

impl BdFile {
    pub fn new(path: impl Into<String>, sectors: u32, key: Option<[u8; 16]>) -> Self {
        Self {
            path: path.into(),
            sectors,
            key,
            clip: None,
        }
    }

    /// The file holds `clip` (whole aligned units of clear BD-TS, e.g.
    /// [`synthetic_bd_clip`]) instead of the varied junk payload; its length sets the file's
    /// sector count.
    pub fn with_clip(mut self, clip: Vec<u8>) -> Self {
        self.sectors = (clip.len() / SECTOR_BYTES) as u32;
        self.clip = Some(Arc::new(clip));
        self
    }
}

/// An image built by [`encrypted_bd_image`]. `image` is what a drive serves; `plain`
/// is the same image before encryption (a keyed unit still carries CPI `11₂`, KS-5,
/// so compare a CPI-clearing decrypt with byte 0 of each 192-byte packet masked by
/// `0x3F`); `files[i]` is `(start_lba, sectors)` of the i-th [`BdFile`].
#[derive(Clone)]
pub struct EncryptedBdImage {
    pub image: Vec<u8>,
    pub plain: Vec<u8>,
    pub files: Vec<(u32, u32)>,
}

impl EncryptedBdImage {
    /// A [`SectorSource`] serving `image` (reads past the end fail).
    pub fn source(&self) -> MemSource {
        MemSource {
            data: Arc::new(self.image.clone()),
        }
    }
}

/// An in-memory [`SectorSource`] over a byte image.
#[derive(Clone)]
pub struct MemSource {
    data: Arc<Vec<u8>>,
}

impl MemSource {
    pub fn new(data: Vec<u8>) -> Self {
        Self {
            data: Arc::new(data),
        }
    }
}

impl SectorSource for MemSource {
    fn capacity_sectors(&self) -> u32 {
        (self.data.len() / SECTOR_BYTES) as u32
    }
    fn read_sectors(&mut self, lba: u32, count: u16, buf: &mut [u8], _: bool) -> Result<usize> {
        let at = lba as usize * SECTOR_BYTES;
        let n = count as usize * SECTOR_BYTES;
        let Some(src) = self.data.get(at..at + n) else {
            return Err(crate::error::Error::DiscRead {
                sector: lba as u64,
                status: None,
                sense: None,
            });
        };
        buf[..n].copy_from_slice(src);
        Ok(n)
    }
}

/// A UDF image (laid out by [`crate::DirImage`]) holding `/AACS/Unit_Key_RO.inf` =
/// `uk_ro` and each of `files`. Every aligned unit of a file, counted from the file's
/// first sector (KS-1), is 32 source packets of TS (KS-2) with a varied payload; a
/// keyed file's units carry CPI `11₂` in every packet and are then encrypted
/// (KS-3, KS-4). Panics on a fixture error; test use only.
pub fn encrypted_bd_image(files: &[BdFile], uk_ro: &[u8]) -> EncryptedBdImage {
    let dir = FixtureDir(fixture_dir());
    // The UDF volume id is the root folder's name: fixed, so the image is byte-stable.
    let root = dir.0.join("FIXTURE_DISC");
    write(&root.join("AACS/Unit_Key_RO.inf"), uk_ro);
    let unit_sectors = (ALIGNED_UNIT_LEN / SECTOR_BYTES) as u32;
    for f in files {
        // A partial final unit is padded out to a whole aligned unit.
        let sectors = f.sectors.div_ceil(unit_sectors) * unit_sectors;
        write(
            &root.join(&f.path),
            &vec![0u8; sectors as usize * SECTOR_BYTES],
        );
    }
    let mut img = crate::DirImage::open(&root).expect("fixture DirImage");
    let fs = crate::udf::read_filesystem(&mut img).expect("fixture UDF");
    let extents: Vec<(u32, u32)> = files
        .iter()
        .map(|f| {
            let e = fs.file_extents(&mut img, &format!("/{}", f.path));
            let e = e.expect("fixture file extents");
            assert_eq!(e.len(), 1, "{}: one contiguous extent", f.path);
            e[0]
        })
        .collect();
    let cap = img.capacity_sectors();
    let mut image = vec![0u8; cap as usize * SECTOR_BYTES];
    for (lba, chunk) in image.chunks_mut(SECTOR_BYTES).enumerate() {
        img.read_sectors(lba as u32, 1, chunk, false)
            .expect("fixture read");
    }
    drop(img);
    drop(dir);
    let mut plain = image.clone();
    for (f, &(start, sectors)) in files.iter().zip(&extents) {
        debug_assert_eq!(sectors % unit_sectors, 0, "{}: whole aligned units", f.path);
        for u in 0..sectors / unit_sectors {
            let lba = start + u * unit_sectors;
            let mut unit = match &f.clip {
                Some(clip) => clip_unit(clip, (lba - start) / unit_sectors, f.key.is_some()),
                None => content_unit(lba, f.key.is_some()),
            };
            let at = lba as usize * SECTOR_BYTES;
            plain[at..at + ALIGNED_UNIT_LEN].copy_from_slice(&unit);
            if let Some(key) = &f.key {
                assert!(encrypt_unit(&mut unit, key), "whole aligned unit");
            }
            image[at..at + ALIGNED_UNIT_LEN].copy_from_slice(&unit);
        }
    }
    EncryptedBdImage {
        image,
        plain,
        files: extents,
    }
}

// One aligned unit of clear TS: TP_extra_header + 0x47 sync per 192-byte packet, a
// payload varied by `lba`, and CPI 11₂ (encrypted) or 00₂ in every packet (KS-5).
fn content_unit(lba: u32, encrypted: bool) -> Vec<u8> {
    let mut u: Vec<u8> = (0..ALIGNED_UNIT_LEN as u32)
        .map(|i| (lba.wrapping_mul(7919).wrapping_add(i) % 251) as u8 | 1)
        .collect();
    for p in u.chunks_mut(BD_SOURCE_PACKET_BYTES) {
        p[0] = if encrypted { p[0] | 0xC0 } else { p[0] & 0x3F };
        p[4] = 0x47;
    }
    u
}

// Aligned unit `u` of a clip, CPI-flagged when the file is keyed (KS-5).
fn clip_unit(clip: &[u8], u: u32, encrypted: bool) -> Vec<u8> {
    let at = u as usize * ALIGNED_UNIT_LEN;
    let mut unit = clip[at..at + ALIGNED_UNIT_LEN].to_vec();
    if encrypted {
        unit.chunks_mut(BD_SOURCE_PACKET_BYTES)
            .for_each(|p| p[0] |= 0xC0);
    }
    unit
}

// Removes its directory on drop, so a panicking fixture build doesn't leak it.
struct FixtureDir(std::path::PathBuf);

impl Drop for FixtureDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

thread_local! {
    // The most recent fixture dir made on this thread, so tests can observe it.
    static LAST_FIXTURE_DIR: std::cell::RefCell<Option<std::path::PathBuf>> =
        const { std::cell::RefCell::new(None) };
}

// A fresh, empty directory for one fixture (removed once the image is read).
fn fixture_dir() -> std::path::PathBuf {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("libfreemkv-test-util-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("fixture dir");
    LAST_FIXTURE_DIR.with(|d| *d.borrow_mut() = Some(dir.clone()));
    dir
}

fn write(path: &std::path::Path, bytes: &[u8]) {
    std::fs::create_dir_all(path.parent().expect("fixture path has a parent")).expect("mkdir");
    std::fs::write(path, bytes).expect("fixture write");
}

/// The shared read log of a [`CountingSource`]: `(lba, count)` per read, in order.
/// Clone it before the source moves into a reader; it sees every later read.
#[derive(Clone, Default)]
pub struct ReadLog(Arc<Mutex<Vec<(u32, u16)>>>);

impl ReadLog {
    pub fn reads(&self) -> Vec<(u32, u16)> {
        self.0.lock().expect("read log").clone()
    }
    pub fn count(&self) -> usize {
        self.0.lock().expect("read log").len()
    }
    /// Whether any logged read covered a sector in `[start, end)`.
    pub fn touched(&self, start: u32, end: u32) -> bool {
        self.reads()
            .iter()
            .any(|&(lba, n)| lba < end && lba as u64 + n as u64 > start as u64)
    }
    pub fn clear(&self) {
        self.0.lock().expect("read log").clear();
    }
}

/// A [`SectorSource`] that forwards to `inner` and logs every read into [`Self::log`].
pub struct CountingSource<S> {
    inner: S,
    log: ReadLog,
}

impl<S: SectorSource> CountingSource<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            log: ReadLog::default(),
        }
    }
    pub fn log(&self) -> ReadLog {
        self.log.clone()
    }
    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<S: SectorSource> SectorSource for CountingSource<S> {
    fn capacity_sectors(&self) -> u32 {
        self.inner.capacity_sectors()
    }
    fn read_sectors(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
    ) -> Result<usize> {
        self.log.0.lock().expect("read log").push((lba, count));
        self.inner.read_sectors(lba, count, buf, recovery)
    }
    fn read_sectors_fua(
        &mut self,
        lba: u32,
        count: u16,
        buf: &mut [u8],
        recovery: bool,
        fua: bool,
    ) -> Result<usize> {
        self.log.0.lock().expect("read log").push((lba, count));
        self.inner.read_sectors_fua(lba, count, buf, recovery, fua)
    }
    fn set_speed(&mut self, kbs: u16) {
        self.inner.set_speed(kbs)
    }
    fn set_unit_base(&mut self, lba: u32) {
        self.inner.set_unit_base(lba)
    }
    fn unmapped_stream_files(&self) -> &[crate::sector::bus_removal::UnmappedStreamFile] {
        self.inner.unmapped_stream_files()
    }
    fn random_access(&self) -> bool {
        self.inner.random_access()
    }
}

/// Decrypt one 6144-byte aligned unit in place with a CPS unit key (KS-3, KS-4). The
/// test-side door to the unit decrypt, so no consumer test needs the internal one.
pub fn decrypt_unit(unit: &mut [u8], unit_key: &[u8; 16]) {
    crate::aacs::content::decrypt_unit(unit, unit_key)
}

/// The whole-disc decrypting reader a key set builds over `inner`, keying each
/// `[start, end)` of `ranges` (one stream file each, its unit grid anchored at
/// `start`) with `unit_key`. For benches and tests that time the real read path.
pub fn keyed_reader<S: SectorSource>(
    inner: S,
    unit_key: [u8; 16],
    ranges: &[(u32, u32)],
) -> crate::whole_disc::WholeDiscReader<S> {
    let keys = crate::decrypt::DecryptKeys::Aacs {
        unit_keys: vec![(0, unit_key)],
        format: crate::disc::ContentFormat::BdTs,
    };
    let map = crate::decrypt::AacsKeyMap::key_zero_over(ranges);
    let spans: Vec<crate::whole_disc::UnitSpan> = ranges
        .iter()
        .map(|&(s, e)| (s, e.saturating_sub(s), s as u64))
        .collect();
    let content = crate::whole_disc::merge_ranges(spans.iter().map(|&(s, n, _)| (s, n)).collect());
    let keying = crate::sector::Keying::ring(keys, Arc::new(map), None);
    let dec = crate::sector::DecryptingSectorSource::new(inner, keying)
        .with_content_ranges(Arc::from(content));
    crate::whole_disc::UnitAligned::new(dec, spans)
}

/// Encrypt one 6144-byte aligned unit in place with a CPS unit key — the exact
/// inverse of [`decrypt_unit`]. The test-side door for building ciphertext
/// fixtures, so no consumer test needs the internal one. Returns `false` if the
/// slice is too short to encrypt.
#[must_use]
pub fn encrypt_unit(unit: &mut [u8], unit_key: &[u8; 16]) -> bool {
    crate::aacs::content::encrypt_unit(unit, unit_key)
}

/// Overwrite the first sector of an aligned unit with garbage that keeps the encrypted flag
/// (CPI 11₂, KS-5) but not the seed's TS sync at byte 4 (KS-2, KS-4): read damage that no
/// key opens, as a drive returning the wrong bytes leaves it.
pub fn damage_unit_seed(unit: &mut [u8]) {
    for (i, b) in unit[..SECTOR_BYTES].iter_mut().enumerate() {
        *b = (i as u8).wrapping_mul(37) ^ 0xA5;
    }
    unit[0] |= 0xC0;
    unit[4] = 0x00;
}

/// Bench seam for the live scan's metadata prefetch (`benches/scan.rs`): reads the UDF
/// filesystem of `src`, bulk-loads the metadata partition and every file a live BD scan
/// parses, as `Disc::scan` does, then reads back through the buffered reader what the scan
/// reads: each `/BDMV/PLAYLIST` file whole and each `/BDMV/CLIPINF` file's header.
/// Returns `(prefetched ranges, bytes read back)`.
pub fn prefetch_scan_files(src: &mut dyn SectorSource, batch: u16) -> Result<(usize, usize)> {
    let fs = crate::udf::read_filesystem(src)?;
    let mut buffered = crate::udf::BufferedSectorReader::new(src, batch);
    buffered.prefetch(fs.metadata_start(), fs.metadata_sectors())?;
    let bd = fs.find_dir("/BDMV").is_some();
    let ranges =
        fs.metadata_sector_ranges_for(&mut buffered, &|p| crate::disc::scan_prefetch_bytes(bd, p))?;
    buffered.prefetch_ranges(&ranges)?;
    let mut bytes = 0;
    for (dir, limit) in [
        ("/BDMV/PLAYLIST", None),
        ("/BDMV/CLIPINF", Some(crate::clpi::HEADER_BYTES)),
    ] {
        let Some(d) = fs.find_dir(dir) else { continue };
        for e in d.entries.iter().filter(|e| !e.is_dir) {
            let path = format!("{dir}/{}", e.name);
            bytes += match limit {
                Some(n) => fs.read_file_prefix(&mut buffered, &path, n)?,
                None => fs.read_file(&mut buffered, &path)?,
            }
            .len();
        }
    }
    Ok((ranges.len(), bytes))
}

// Sectors `0..sectors` of `reader`, in the batches a whole-disc copy reads.
#[cfg(test)]
pub(crate) fn read_image(reader: &mut dyn SectorSource, sectors: u32) -> Result<Vec<u8>> {
    let batch = crate::sector::read_stage::READ_BATCH_SECTORS as usize * SECTOR_BYTES;
    let mut image = vec![0u8; sectors as usize * SECTOR_BYTES];
    let mut lba = 0;
    for chunk in image.chunks_mut(batch) {
        let count = (chunk.len() / SECTOR_BYTES) as u16;
        assert_eq!(reader.read_sectors(lba, count, chunk, false)?, chunk.len());
        lba += u32::from(count);
    }
    Ok(image)
}

#[path = "test_util_golden.rs"]
mod golden;
pub use golden::{BLESS_ENV, Golden};

#[path = "test_util_media.rs"]
mod media;
pub use media::{CLIP_AUDIO_PIDS, CLIP_VIDEO_PID, synthetic_bd_clip};

#[path = "test_util_mirror.rs"]
mod mirror;
pub use mirror::{
    MetadataMirrorLayout, add_metadata_mirror, mirrored_aacs_image, rename_key_file_like_1_8_6,
};

#[cfg(test)]
#[path = "test_util_parts.rs"]
pub(crate) mod parts;

#[path = "test_util_fake.rs"]
mod fake;
pub use fake::{FakeCdb, FakeHandle, FakeMode, FakeTransport};

#[cfg(test)]
#[path = "test_util_tests.rs"]
mod tests;
