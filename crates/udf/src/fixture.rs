//! Discs made in memory, for tests: a [`DirSpec`] tree laid out on a [`MemDisc`].

pub use crate::dirimage::blu_ray_image;
use crate::{Fault, SectorRead};
use std::collections::HashMap;

/// PART_START == META_START: file LBAs (partition-relative) and ICB/dir LBAs
/// (metadata-relative) share one address space (abs = PART_START + lba), so
/// `read_filesystem` takes the single-partition path.
pub const PART_START: u32 = 2000;

/// In-memory [`SectorRead`] (absolute-LBA → 2048-byte sector map); unmapped
/// sectors read as zeroes.
#[derive(Default)]
pub struct MemDisc {
    sectors: HashMap<u32, [u8; 2048]>,
}

impl MemDisc {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn put(&mut self, lba: u32, data: [u8; 2048]) {
        self.sectors.insert(lba, data);
    }
    /// The sector at `lba`.
    pub fn sector(&self, lba: u32) -> [u8; 2048] {
        self.sectors.get(&lba).copied().unwrap_or([0u8; 2048])
    }
    /// A copy holding only the sectors inside `ranges` (`(lba, sectors)`): what an image
    /// staged with that scope holds, everything else reading as zeroes.
    pub fn scoped(&self, ranges: &[(u32, u32)]) -> Self {
        let inside = |lba: u32| ranges.iter().any(|&(s, n)| lba >= s && lba - s < n);
        Self {
            sectors: self
                .sectors
                .iter()
                .filter(|(lba, _)| inside(**lba))
                .map(|(&lba, s)| (lba, *s))
                .collect(),
        }
    }
    /// Write arbitrary-length bytes at `lba`, split across 2048-byte sectors.
    pub fn put_bytes(&mut self, lba: u32, bytes: &[u8]) {
        for (i, chunk) in bytes.chunks(2048).enumerate() {
            let mut s = [0u8; 2048];
            s[..chunk.len()].copy_from_slice(chunk);
            self.put(lba + i as u32, s);
        }
    }
}

impl SectorRead for MemDisc {
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], _retry: bool) -> std::io::Result<usize> {
        let (sectors, _) = buf.as_chunks_mut::<2048>();
        for (i, s) in sectors.iter_mut().enumerate() {
            *s = self.sector(lba + i as u32);
        }
        Ok(sectors.len() * 2048)
    }

    /// Not known.
    fn capacity_sectors(&self) -> u32 {
        0
    }
}

/// One file's placement: ICB metadata LBA, data-extent LBA, byte length,
/// Long-AD (16-byte, real BD-ROM layout) vs Short-AD, optional contents.
pub struct FileSpec {
    pub name: String,
    pub icb_lba: u32,
    pub data_lba: u32,
    pub size: u64,
    pub long_ad: bool,
    pub contents: Vec<u8>,
    /// When non-empty, the file's ICB carries exactly these `(partition-relative
    /// LBA, byte length)` allocation descriptors (in order) instead of the single
    /// `data_lba`/`size` one. A zero length terminates the list, as on a real disc.
    pub ads: Vec<(u32, u32)>,
}

/// A directory node: ICB LBA, FID-list LBA, child files and subdirectories.
pub struct DirSpec {
    pub name: String,
    pub icb_lba: u32,
    pub dir_data_lba: u32,
    pub files: Vec<FileSpec>,
    pub subdirs: Vec<DirSpec>,
}

/// Directory `name`, its FID list in the block after its ICB.
pub fn dir(name: &str, icb_lba: u32, files: Vec<FileSpec>, subdirs: Vec<DirSpec>) -> DirSpec {
    dir_at(name, icb_lba, icb_lba + 1, files, subdirs)
}

pub fn dir_at(
    name: &str,
    icb_lba: u32,
    dir_data_lba: u32,
    files: Vec<FileSpec>,
    subdirs: Vec<DirSpec>,
) -> DirSpec {
    DirSpec {
        name: name.to_string(),
        icb_lba,
        dir_data_lba,
        files,
        subdirs,
    }
}

/// Build an Extended File Entry ICB (tag 266) with one allocation descriptor. A `size` past what
/// that can state is in the entry alone, as on a hostile disc.
pub fn build_file_icb(size: u64, data_lba: u32, long_ad: bool) -> [u8; 2048] {
    let mut s = build_file_icb_ads(&[(data_lba, size.min(u32::MAX as u64) as u32)], long_ad);
    s[56..64].copy_from_slice(&size.to_le_bytes());
    s
}

/// Extended File Entry ICB carrying every `(lba, byte_len)` in `ads` as a recorded AD.
pub fn build_file_icb_ads(ads: &[(u32, u32)], long_ad: bool) -> [u8; 2048] {
    let mut s = [0u8; 2048];
    s[0..2].copy_from_slice(&266u16.to_le_bytes());
    if long_ad {
        s[34..36].copy_from_slice(&1u16.to_le_bytes());
    }
    let total: u64 = ads.iter().map(|a| a.1 as u64).sum();
    s[56..64].copy_from_slice(&total.to_le_bytes());
    let ad_size: usize = if long_ad { 16 } else { 8 };
    s[212..216].copy_from_slice(&((ads.len() * ad_size) as u32).to_le_bytes());
    let mut off = 216;
    for &(lba, len) in ads {
        s[off..off + 4].copy_from_slice(&(len & 0x3FFF_FFFF).to_le_bytes());
        s[off + 4..off + 8].copy_from_slice(&lba.to_le_bytes());
        off += ad_size;
    }
    s
}

/// Append one File Identifier Descriptor (tag 257) to `buf`, with `l_iu` bytes of implementation
/// use before its name. An empty name, as a parent's entry has, takes no byte.
pub fn push_fid(
    buf: &mut Vec<u8>,
    name: &str,
    icb_lba: u32,
    is_dir: bool,
    is_parent: bool,
    l_iu: u16,
) {
    let start = buf.len();
    let name_field: Vec<u8> = match name {
        "" => Vec::new(),
        _ => [&[0x08], name.as_bytes()].concat(),
    };
    let l_fi = name_field.len();
    let mut fid = vec![0u8; 38];
    fid[0..2].copy_from_slice(&257u16.to_le_bytes()); // FID tag
    let mut file_chars = 0u8;
    if is_dir {
        file_chars |= 0x02;
    }
    if is_parent {
        file_chars |= 0x08;
    }
    fid[18] = file_chars;
    fid[19] = l_fi as u8;
    fid[24..28].copy_from_slice(&icb_lba.to_le_bytes()); // ICB long_ad LBA @24
    fid[36..38].copy_from_slice(&l_iu.to_le_bytes());
    fid.resize(38 + usize::from(l_iu), 0xC3);
    buf.extend_from_slice(&fid);
    buf.extend_from_slice(&name_field);
    let used = buf.len() - start;
    let pad = (used + 3) & !3;
    buf.resize(start + pad, 0);
}

/// Recursively lay a [`DirSpec`] into the [`MemDisc`].
pub fn lay_dir(disc: &mut MemDisc, dir: &DirSpec) {
    let mut fids = Vec::new();
    push_fid(&mut fids, "", dir.icb_lba, true, true, 0);
    for f in &dir.files {
        push_fid(&mut fids, &f.name, f.icb_lba, false, false, 0);
        disc.put(
            PART_START + f.icb_lba,
            if f.ads.is_empty() {
                build_file_icb(f.size, f.data_lba, f.long_ad)
            } else {
                build_file_icb_ads(&f.ads, f.long_ad)
            },
        );
        if !f.contents.is_empty() {
            disc.put_bytes(PART_START + f.data_lba, &f.contents);
        }
    }
    for sub in &dir.subdirs {
        push_fid(&mut fids, &sub.name, sub.icb_lba, true, false, 0);
    }
    disc.put(
        PART_START + dir.icb_lba,
        build_file_icb(fids.len() as u64, dir.dir_data_lba, false),
    );
    disc.put_bytes(PART_START + dir.dir_data_lba, &fids);
    for sub in &dir.subdirs {
        lay_dir(disc, sub);
    }
}

/// Build the static UDF anchor/VDS/FSD so `read_filesystem` reaches
/// `root_icb_lba` (single partition map → metadata_start == PART_START).
pub fn build_udf_skeleton(disc: &mut MemDisc, root_icb_lba: u32) {
    let mut avdp = [0u8; 2048];
    avdp[0..2].copy_from_slice(&2u16.to_le_bytes());
    disc.put(256, avdp);

    disc.put(32, partition_descriptor(0, 0, PART_START));

    let mut lvd = [0u8; 2048];
    lvd[0..2].copy_from_slice(&6u16.to_le_bytes());
    lvd[268..272].copy_from_slice(&1u32.to_le_bytes());
    disc.put(33, lvd);

    let mut td = [0u8; 2048];
    td[0..2].copy_from_slice(&8u16.to_le_bytes());
    disc.put(34, td);

    let mut fsd = [0u8; 2048];
    fsd[0..2].copy_from_slice(&256u16.to_le_bytes());
    fsd[404..408].copy_from_slice(&root_icb_lba.to_le_bytes());
    disc.put(PART_START, fsd);
}

/// An anchor naming `main` and `reserve` descriptor sequences of 16 sectors, tagged as sector `at`.
pub fn anchor(at: u32, main: Option<u32>, reserve: Option<u32>) -> [u8; 2048] {
    let mut s = [0u8; 2048];
    s[0..2].copy_from_slice(&2u16.to_le_bytes());
    s[12..16].copy_from_slice(&at.to_le_bytes());
    for (off, lba) in [(16, main), (24, reserve)] {
        if let Some(lba) = lba {
            s[off..off + 4].copy_from_slice(&(16u32 * 2048).to_le_bytes());
            s[off + 4..off + 8].copy_from_slice(&lba.to_le_bytes());
        }
    }
    s
}

/// A Partition Descriptor of partition `number`, sequence number `seq`.
pub fn partition_descriptor(number: u16, seq: u32, start: u32) -> [u8; 2048] {
    let mut s = [0u8; 2048];
    s[0..2].copy_from_slice(&5u16.to_le_bytes());
    s[16..20].copy_from_slice(&seq.to_le_bytes());
    s[22..24].copy_from_slice(&number.to_le_bytes());
    s[188..192].copy_from_slice(&start.to_le_bytes());
    s
}

/// A disc holding only the tree under `root`.
pub fn volume(root: &DirSpec) -> MemDisc {
    let mut disc = MemDisc::new();
    build_udf_skeleton(&mut disc, root.icb_lba);
    lay_dir(&mut disc, root);
    disc
}

/// [`volume`], and the filesystem read back from it.
pub fn mount(root: &DirSpec) -> (MemDisc, crate::UdfFs) {
    let mut disc = volume(root);
    let fs = crate::read_filesystem(&mut disc).expect("fs");
    (disc, fs)
}

pub fn file(name: &str, icb_lba: u32, data_lba: u32, size: u64, long_ad: bool) -> FileSpec {
    FileSpec {
        name: name.to_string(),
        icb_lba,
        data_lba,
        size,
        long_ad,
        contents: Vec::new(),
        ads: Vec::new(),
    }
}

pub fn file_with(
    name: &str,
    icb_lba: u32,
    data_lba: u32,
    contents: Vec<u8>,
    long_ad: bool,
) -> FileSpec {
    FileSpec {
        size: contents.len() as u64,
        contents,
        ..file(name, icb_lba, data_lba, 0, long_ad)
    }
}

/// A file whose ICB lists exactly `ads` as `(partition-relative LBA, byte length)`.
pub fn file_ads(name: &str, icb_lba: u32, ads: &[(u32, u32)], long_ad: bool) -> FileSpec {
    FileSpec {
        ads: ads.to_vec(),
        ..file(name, icb_lba, 0, 0, long_ad)
    }
}

/// Serves a generated File Entry for every LBA (`ads` short ADs at LBAs derived from the
/// ICB's own LBA, so distinct ICBs never overlap); `over` replaces chosen sectors.
pub struct GenReader {
    pub ads: usize,
    pub reads: HashMap<u32, usize>,
    pub over: HashMap<u32, [u8; 2048]>,
}

impl GenReader {
    pub fn new(ads: usize) -> Self {
        Self {
            ads,
            reads: HashMap::new(),
            over: HashMap::new(),
        }
    }
}

pub fn efe(l_ad: usize) -> [u8; 2048] {
    let mut s = [0u8; 2048];
    s[0..2].copy_from_slice(&266u16.to_le_bytes());
    s[212..216].copy_from_slice(&(l_ad as u32).to_le_bytes());
    s
}

pub fn put_ad(s: &mut [u8; 2048], i: usize, len: u32, lba: u32) {
    let o = 216 + i * 8;
    s[o..o + 4].copy_from_slice(&len.to_le_bytes());
    s[o + 4..o + 8].copy_from_slice(&lba.to_le_bytes());
}

impl SectorRead for GenReader {
    fn capacity_sectors(&self) -> u32 {
        0
    }
    fn fault(&self, _: &std::io::Error) -> Fault {
        Fault::Ended
    }

    fn read_sectors(
        &mut self,
        lba: u32,
        buf: &mut [u8],
        _recovery: bool,
    ) -> std::io::Result<usize> {
        let count = (buf.len() / 2048) as u32;
        for i in 0..count {
            *self.reads.entry(lba + i).or_default() += 1;
            let s = match self.over.get(&(lba + i)) {
                Some(s) => *s,
                None => {
                    let mut s = efe(self.ads * 8);
                    for k in 0..self.ads {
                        put_ad(&mut s, k, 2048, (lba + i) * 1000 + k as u32 * 2);
                    }
                    s
                }
            };
            let off = i as usize * 2048;
            buf[off..off + 2048].copy_from_slice(&s);
        }
        Ok(count as usize * 2048)
    }
}

/// A file of one sector, as a mount lists it.
pub fn listed_file(name: &str, meta_lba: u32) -> crate::DirEntry {
    crate::DirEntry {
        name: name.to_string(),
        is_dir: false,
        meta_lba,
        size: 2048,
        entries: Vec::new(),
    }
}

/// A folder, as a mount lists it.
pub fn listed_dir(name: &str, meta_lba: u32, entries: Vec<crate::DirEntry>) -> crate::DirEntry {
    crate::DirEntry {
        name: name.to_string(),
        is_dir: true,
        meta_lba,
        size: 0,
        entries,
    }
}

/// A mounted file system of these `entries`, in partition 0.
pub fn fs_of(
    meta_start: u32,
    metadata_sectors: u32,
    entries: Vec<crate::DirEntry>,
) -> crate::UdfFs {
    crate::UdfFs {
        root: listed_dir("", 0, entries),
        volume_id: String::new(),
        volume_set_id: [0; 128],
        partition_start: 0,
        meta: crate::MetaMap::contiguous(meta_start),
        metadata_sectors,
        meta_file_lba: None,
        meta_mirror: None,
        mount_ranges: Vec::new(),
        incomplete: Default::default(),
    }
}

/// A chain of 255 Allocation Extent Descriptors from block 2000.
pub fn lay_aed_chain(r: &mut GenReader) {
    for lba in 2000..2255u32 {
        let mut s = [0u8; 2048];
        s[0..2].copy_from_slice(&258u16.to_le_bytes());
        if lba < 2254 {
            s[20..24].copy_from_slice(&8u32.to_le_bytes());
            s[24..28].copy_from_slice(&((3u32 << 30) | 2048).to_le_bytes());
            s[28..32].copy_from_slice(&(lba + 1).to_le_bytes());
        }
        r.over.insert(lba, s);
    }
}

/// One with `files` in `/BDMV/STREAM`.
pub fn stream_fs(files: Vec<crate::DirEntry>) -> crate::UdfFs {
    let stream = listed_dir("STREAM", 51, files);
    fs_of(0, 1, vec![listed_dir("BDMV", 50, vec![stream])])
}

/// How a [`FaultyDisc`] goes on after a read of its bad sectors failed.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum AfterFault {
    /// Every read of those sectors fails, every other one works.
    SameSectors,
    /// Nothing fails any more.
    Clears,
    /// Every read fails.
    Dead,
}

/// `inner`, except that a read covering a sector in `at` fails, which means `fault`, and leaves
/// rubbish in the buffer.
pub struct FaultyDisc<S> {
    after: AfterFault,
    /// `reads` up to the first failed one, that one included.
    pub failed_at: Option<usize>,
    /// How many reads failed.
    pub failures: u32,
    pub inner: S,
    pub at: Vec<u32>,
    pub fault: Fault,
    /// The size it states.
    pub sectors: u32,
    /// The first sector of every read.
    pub reads: Vec<u32>,
}

impl<S> FaultyDisc<S> {
    pub fn new(inner: S, at: &[u32], fault: Fault, sectors: u32) -> Self {
        FaultyDisc {
            after: AfterFault::SameSectors,
            failed_at: None,
            failures: 0,
            inner,
            at: at.to_vec(),
            fault,
            sectors,
            reads: Vec::new(),
        }
    }

    pub fn after(mut self, after: AfterFault) -> Self {
        self.after = after;
        self
    }
}

impl<S: SectorRead> SectorRead for FaultyDisc<S> {
    fn read_sectors(&mut self, lba: u32, buf: &mut [u8], retry: bool) -> std::io::Result<usize> {
        self.reads.push(lba);
        let covered = lba..lba.saturating_add((buf.len() / 2048) as u32);
        let hit = self.at.iter().any(|at| covered.contains(at));
        let fails = match self.after {
            AfterFault::SameSectors => hit,
            AfterFault::Clears => hit && self.failed_at.is_none(),
            AfterFault::Dead => hit || self.failed_at.is_some(),
        };
        if fails {
            self.failed_at.get_or_insert(self.reads.len());
            self.failures += 1;
            buf.fill(0xEE);
            return Err(failed(self.fault));
        }
        self.inner.read_sectors(lba, buf, retry)
    }

    fn capacity_sectors(&self) -> u32 {
        self.sectors
    }

    // The error says what it means, so a disc inside another one is heard too.
    fn fault(&self, error: &std::io::Error) -> Fault {
        meant(error)
    }
}

/// The error of a failed read that means `fault`.
pub fn failed(fault: Fault) -> std::io::Error {
    std::io::Error::other(Meant(fault))
}

/// What an error of [`failed`] means.
pub fn meant(error: &std::io::Error) -> Fault {
    let meant = error.get_ref().and_then(|e| e.downcast_ref::<Meant>());
    meant.map_or(Fault::Sector, |m| m.0)
}

#[derive(Debug)]
struct Meant(Fault);

impl std::fmt::Display for Meant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.0)
    }
}

impl std::error::Error for Meant {}
