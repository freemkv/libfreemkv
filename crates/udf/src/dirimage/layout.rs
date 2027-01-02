//! Layout planner: a host directory tree in, a full block assignment out.
//!
//! Two phases, kept apart because they fail for different reasons:
//!
//! 1. **Walk** the folder into a tree of names and sizes. Rejects what the
//!    image model cannot represent (3D SSIF, an unrecognized tree, a
//!    case-collision inside one directory).
//! 2. **Assign** blocks. Metadata first, then file data — see
//!    [`place_video_ts`] for the DVD placement constraint.

use super::encode::{ANCHOR_LBA, MIN_PART_START, SECTOR, encode_cs0, put_dstring};
use crate::bytes::be32_at;
use crate::error::{Error, Result};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

// First block file data may be in, counted from the start of the image. Readers take an extent at
// sector 0 for none.
const DATA_FLOOR: u32 = 4096;

// Largest byte length a single AD may record: 30-bit length field, rounded down to a whole
// number of blocks.
pub(super) const MAX_AD_BYTES: u64 = 0x3FFF_F800;

// Deepest directory nesting represented: the reader records anything deeper but never
// descends into it, so refuse rather than silently drop the files under it.
const MAX_DEPTH: u32 = crate::image::MAX_DIR_DEPTH;

/// Upper bound on entries in the synthesized tree: the reader's own.
const MAX_ENTRIES: usize = crate::image::MAX_TOTAL_DIR_ENTRIES;

// Longest OSTA CS0 encoding a FID can describe: its name-length field is one byte (ECMA-167
// 4/14.4).
const MAX_CS0_NAME_BYTES: usize = 255;

// Most subdirectories one directory may hold: link count is u16 (children + self), so `u16::MAX
// - 1` is the last usable value. Lowered under cfg(test) only so the guard is actually
// exercisable.
#[cfg(not(test))]
const MAX_SUBDIRS: usize = (u16::MAX - 1) as usize;
#[cfg(test)]
const MAX_SUBDIRS: usize = 4;

// One entry per child plus the parent's own must fit the 16-bit field.
#[cfg(not(test))]
const _: () = assert!(MAX_SUBDIRS + 1 == u16::MAX as usize);

// Largest image this planner will synthesize, in sectors (128 GiB). A
// regenerated/hand-assembled folder can name a DVD VOB offset far beyond the content; without a
// ceiling the image grows to wherever it points.
const MAX_IMAGE_SECTORS: u32 = (128u64 * 1024 * 1024 * 1024 / SECTOR as u64) as u32;

// Most metadata held in memory (64 MiB): the entry cap alone permits ~205 MB, and a program may
// have the folder open twice.
const MAX_META_BYTES: u64 = 64 * 1024 * 1024;

/// The fan-out cap must bite before the global entry cap, or it never fires.
const _: () = assert!(MAX_SUBDIRS < MAX_ENTRIES);

/// One contiguous run of a file's bytes at a partition-relative block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Extent {
    pub(super) lba: u32,
    pub(super) bytes: u32,
}

/// A planned file: where its bytes come from on the host, and where they live
/// in the synthesized image.
#[derive(Debug)]
pub(super) struct FileNode {
    pub(super) name: String,
    /// Disc path (`/BDMV/STREAM/00000.m2ts`): names the file in errors, and its extension decides
    /// whether `DirImage::open` checks the mtime again (IFO, BUP).
    pub(super) disc_path: String,
    pub(super) host: PathBuf,
    pub(super) size: u64,
    /// The host's mtime when planned, where it has one. An IFO rewritten in place keeps its size,
    /// and the places of the VOBs come from its bytes: they would no longer be right.
    pub(super) mtime: Option<std::time::SystemTime>,
    pub(super) icb_lba: u32,
    pub(super) unique_id: u64,
    pub(super) extents: Vec<Extent>,
}

/// A planned directory.
#[derive(Debug)]
pub(super) struct DirNode {
    pub(super) name: String,
    pub(super) icb_lba: u32,
    pub(super) parent_icb_lba: u32,
    pub(super) data_lba: u32,
    pub(super) data_bytes: u32,
    pub(super) unique_id: u64,
    pub(super) dirs: Vec<DirNode>,
    pub(super) files: Vec<FileNode>,
}

/// A complete image plan.
#[derive(Debug)]
pub(super) struct Layout {
    pub(super) part_start: u32,
    pub(super) part_sectors: u32,
    pub(super) total_sectors: u32,
    pub(super) volume_id: String,
    pub(super) file_count: u32,
    pub(super) dir_count: u32,
    pub(super) next_unique_id: u64,
    pub(super) root: DirNode,
}

/// Serialized length of one File Identifier Descriptor, its 4-byte alignment padding included.
/// Shared with the encoder so the planner's directory size and the encoder's output cannot
/// drift apart.
pub(super) fn fid_len(name: &str, is_parent: bool) -> usize {
    let l_fi = if is_parent { 0 } else { encode_cs0(name).len() };
    (38 + l_fi).div_ceil(4) * 4
}

/// Total FID bytes a directory's data extent must hold.
fn dir_bytes(dirs: &[DirNode], files: &[FileNode]) -> usize {
    let names = (dirs.iter().map(|d| &d.name)).chain(files.iter().map(|f| &f.name));
    fid_len("", true) + names.map(|n| fid_len(n, false)).sum::<usize>()
}

// `dir` and every directory below it, each ahead of its own subdirectories.
fn every_dir(dir: &DirNode) -> Vec<&DirNode> {
    let mut all = vec![dir];
    all.extend(dir.dirs.iter().flat_map(every_dir));
    all
}

// Sectors of every directory's entry list: the reader refuses a tree past its own limit.
fn dir_sectors(dir: &DirNode) -> u64 {
    let own = |d: &&DirNode| dir_bytes(&d.dirs, &d.files).div_ceil(SECTOR) as u64;
    every_dir(dir).iter().map(own).sum()
}

// Metadata is materialized up front and held for the image's life, so bound its
// size here rather than at OOM. Count the FULL footprint — File Entries AND each
// directory's FID-list sectors (a wide, shallow tree's dir data can dwarf them).
fn check_footprint(tree: &DirNode) -> Result<()> {
    let meta_bytes = metadata_block_count(tree).saturating_mul(SECTOR as u64);
    if meta_bytes > MAX_META_BYTES
        || dir_sectors(tree) > u64::from(crate::image::MAX_TOTAL_DIR_SECTORS)
    {
        return Err(Error::DirImageTooLarge);
    }
    Ok(())
}

// ── Phase 1: walk ───────────────────────────────────────────────────────────

// Whether a host directory entry belongs in the synthesized image (Finder's `.DS_Store`/`._*`,
// or freemkv's own `.partial`).
fn is_excluded(name: &str) -> bool {
    name.starts_with('.') || name.ends_with(".partial")
}

// Logs the host path an I/O error is about: the error carries none.
fn io_at(path: &Path) -> impl Fn(std::io::Error) -> Error + '_ {
    move |e| {
        log_io(path, &e);
        Error::Read(e)
    }
}

fn log_io(path: &Path, e: &std::io::Error) {
    tracing::warn!(target: "udf", path = ?path, error = %e, "cannot read from the source folder");
}

fn walk(dir: &Path, disc_path: &str, depth: u32, entries: &mut usize) -> Result<DirNode> {
    if depth > MAX_DEPTH {
        return Err(Error::DirImageTooLarge);
    }
    let mut dirs = Vec::new();
    let mut files = Vec::new();
    let mut names: Vec<(String, String)> = Vec::new();
    let fanout = || Error::DirImageFanout {
        path: if disc_path.is_empty() {
            "/".to_string()
        } else {
            disc_path.to_string()
        },
    };

    let mut read = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(io_at(dir))? {
        let entry = entry.map_err(io_at(dir))?;
        if is_excluded(&entry.file_name().to_string_lossy()) {
            continue;
        }
        // Counted as read: the names waiting at every level share one cap.
        if *entries >= MAX_ENTRIES {
            return Err(Error::DirImageTooLarge);
        }
        *entries += 1;
        read.push(entry);
    }
    // Deterministic order: the same folder must always produce the same image
    // (readdir order is filesystem- and even mount-dependent).
    read.sort_by_key(|e| e.file_name());

    for entry in read {
        let name = entry.file_name().to_string_lossy().into_owned();
        // `file_type()` does NOT follow symlinks; `metadata()` does. A symlink to
        // a file is materialized as that file; a symlink to a directory is
        // skipped — following one can loop, and UDF has no link this maps onto.
        let ft = entry.file_type().map_err(io_at(&entry.path()))?;
        let child_path = format!("{}/{}", disc_path.trim_end_matches('/'), name);
        // A FID records the encoded name length in one byte; a longer name would wrap it and
        // desynchronise the directory. 255 ASCII bytes (legal on ext4, APFS and NTFS) are one too
        // many: CS0 adds a byte.
        let encoded = encode_cs0(&name);
        if encoded.len() > MAX_CS0_NAME_BYTES {
            return Err(Error::DirNameTooLong { path: child_path });
        }
        // The name as it reads back, without control characters: two names may become one.
        let as_read = crate::parse_udf_name(&encoded);
        // Nothing is left of it, so no path would find it.
        if as_read.is_empty() {
            tracing::warn!(
                target: "udf",
                path = %child_path.escape_debug(),
                "name is unrepresentable in UDF after encoding; entry omitted from the image"
            );
            continue;
        }
        let key = as_read.to_ascii_uppercase();
        if ft.is_dir() {
            if dirs.len() >= MAX_SUBDIRS {
                return Err(fanout());
            }
            names.push((key, name));
            dirs.push(walk(&entry.path(), &child_path, depth + 1, entries)?);
        } else {
            let meta = match std::fs::metadata(entry.path()) {
                Ok(m) => m,
                // A broken symlink, or a file gone since. Another error is of a file that is there.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    tracing::warn!(
                        target: "udf",
                        path = %child_path.escape_debug(),
                        "entry is a dangling link or vanished mid-walk; omitted from the image"
                    );
                    continue;
                }
                Err(e) => return Err(io_at(&entry.path())(e)),
            };
            if !meta.is_file() {
                tracing::warn!(
                    target: "udf",
                    path = %child_path.escape_debug(),
                    kind = if meta.is_dir() { "directory link" } else { "special file" },
                    "entry is not a plain file; omitted from the image"
                );
                continue;
            }
            names.push((key, name.clone()));
            files.push(FileNode {
                name,
                disc_path: child_path,
                host: entry.path(),
                size: meta.len(),
                mtime: meta.modified().ok(),
                icb_lba: 0,
                unique_id: 0,
                extents: Vec::new(),
            });
        }
    }

    let dir_len = dir_bytes(&dirs, &files);
    if dir_len.div_ceil(SECTOR) > (crate::image::MAX_DIR_BYTES as usize) / SECTOR {
        // The UDF reader rejects a larger directory; refuse it here, naming it.
        return Err(fanout());
    }
    // Paths are matched without regard to case: of two such names only the first would be found.
    names.sort();
    for pair in names.windows(2) {
        if pair[0].0 == pair[1].0 {
            return Err(Error::NameCollision {
                path: format!("{}/{}", disc_path.trim_end_matches('/'), pair[1].1),
            });
        }
    }

    Ok(DirNode {
        name: dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default(),
        icb_lba: 0,
        parent_icb_lba: 0,
        data_lba: 0,
        data_bytes: 0,
        unique_id: 0,
        dirs,
        files,
    })
}

/// Find a child directory by ASCII-case-insensitive name.
fn child_dir<'a>(dir: &'a DirNode, name: &str) -> Option<&'a DirNode> {
    dir.dirs.iter().find(|d| d.name.eq_ignore_ascii_case(name))
}

// ── Phase 2: block assignment ───────────────────────────────────────────────

/// Assign metadata blocks depth-first: this node's File Entry, then its
/// children's, then the directory data extents. Returns the next free block.
fn assign_metadata(dir: &mut DirNode, parent_icb: u32, next: &mut u32, uid: &mut u64) {
    dir.icb_lba = *next;
    *next += 1;
    dir.parent_icb_lba = parent_icb;
    dir.unique_id = *uid;
    *uid += 1;
    for f in &mut dir.files {
        f.icb_lba = *next;
        *next += 1;
        f.unique_id = *uid;
        *uid += 1;
    }
    let icb = dir.icb_lba;
    for sub in &mut dir.dirs {
        assign_metadata(sub, icb, next, uid);
    }
    // Directory data after every File Entry of this subtree, so a directory's
    // FIDs can name ICBs that were assigned after it.
    let bytes = dir_bytes(&dir.dirs, &dir.files);
    dir.data_bytes = bytes as u32;
    dir.data_lba = *next;
    *next += bytes.div_ceil(SECTOR) as u32;
}

/// Split a file into allocation descriptors and place them starting at `lba`.
/// Returns the first free block after the file.
fn place_file(f: &mut FileNode, lba: u32) -> Result<u32> {
    f.extents.clear();
    if f.size == 0 {
        return Ok(lba);
    }
    let (mut remaining, mut cur) = (f.size, lba);
    while remaining > 0 {
        let chunk = remaining.min(MAX_AD_BYTES);
        f.extents.push(Extent {
            lba: cur,
            bytes: chunk as u32,
        });
        let blocks = chunk.div_ceil(SECTOR as u64);
        cur = u32::try_from(cur as u64 + blocks).map_err(|_| Error::DirImageTooLarge)?;
        remaining -= chunk;
    }
    Ok(cur)
}

// Read the first `n` bytes of an IFO so its placement offsets can be resolved. Errors propagate
// — an empty buffer would record NO placement constraint and the rip would read the wrong
// sectors.
fn read_head(path: &Path, disc_path: &str, n: usize) -> Result<Vec<u8>> {
    use std::io::Read;
    let mut buf = vec![0u8; n];
    let mut f = std::fs::File::open(path).map_err(io_at(path))?;
    f.read_exact(&mut buf).map_err(|e| match e.kind() {
        // A short IFO cannot resolve placement; other errors stay errors of the read.
        std::io::ErrorKind::UnexpectedEof => Error::DirImagePlacement {
            path: disc_path.to_string(),
        },
        _ => io_at(path)(e),
    })?;
    Ok(buf)
}

// Longest VOB part (the 1 GiB file limit), in sectors.
const MAX_VOB_SECTORS: u64 = 524_288;

// Padding an authoring tool leaves before the BUP: up to two ECC blocks.
const BUP_PAD_SECTORS: u32 = 32;

// Sectors searched for a part's first navigation pack. A VOBU lasts at most 1.2 s: under 740
// sectors at DVD's top rate.
const NAV_SEARCH_SECTORS: usize = 1024;

// The first twelve bytes of `VIDEO_TS.IFO` and of `VTS_nn_0.IFO`.
const VMG_MAGIC: &[u8] = b"DVDVIDEO-VMG";
const VTS_MAGIC: &[u8] = b"DVDVIDEO-VTS";

/// Whether `sector` is a DVD navigation pack: a pack header, and the DSI packet at 0x400.
pub fn is_nav_pack(sector: &[u8; SECTOR]) -> bool {
    sector[..4] == [0, 0, 1, 0xBA]
        && sector[0x400..0x404] == [0, 0, 1, 0xBF]
        && sector[0x406] == 0x01
}

// The sector a navigation pack gives as its own, within its title set's VOBs (`nv_pck_lbn`).
fn nav_pack_lbn(pack: &[u8; SECTOR]) -> Option<u32> {
    be32_at(pack, 0x40B)
}

// The sector a part says it starts at, from its first readable navigation pack. `Err` only
// when the file does not open or nothing of its head could be read.
fn recorded_start(part: &FileNode) -> std::io::Result<Option<u32>> {
    use std::io::{Read, Seek, SeekFrom};
    const STEP: usize = 32;
    let mut f = std::fs::File::open(&part.host)?;
    let (mut any, mut failed) = (false, None);
    for at in (0..NAV_SEARCH_SECTORS).step_by(STEP) {
        let mut head = Vec::with_capacity(STEP * SECTOR);
        let read = f
            .seek(SeekFrom::Start((at * SECTOR) as u64))
            .and_then(|_| (&f).take((STEP * SECTOR) as u64).read_to_end(&mut head));
        any |= !head.is_empty();
        let packs = head.as_chunks::<SECTOR>().0;
        if let Some(i) = packs.iter().position(is_nav_pack) {
            let lbn = nav_pack_lbn(&packs[i]);
            return Ok(lbn.and_then(|n| n.checked_sub((at + i) as u32)));
        }
        match read {
            Ok(0) => break,
            Ok(_) => {}
            Err(e) => {
                failed.get_or_insert(e);
            }
        }
    }
    match failed {
        Some(e) if !any => Err(e),
        Some(e) => {
            log_io(&part.host, &e);
            Ok(None)
        }
        None => Ok(None),
    }
}

// The head of the file the scanner will take a set's VOB offsets from: the IFO, or its BUP when
// the IFO is not one. `None` when neither is, as the scanner rejects the set too; a short IFO with
// no usable BUP is an error.
fn placement_head(ifo: &FileNode, bup: Option<&FileNode>, group: u32) -> Result<Option<Vec<u8>>> {
    use std::io::ErrorKind::{NotFound, PermissionDenied};
    let magic = if group == 0 { VMG_MAGIC } else { VTS_MAGIC };
    let short = match read_head(&ifo.host, &ifo.disc_path, 0xC8) {
        Ok(head) if head.starts_with(magic) => return Ok(Some(head)),
        Ok(_) => None,
        Err(e @ Error::DirImagePlacement { .. }) => Some(e),
        Err(e) => return Err(e),
    };
    let backup = match bup.map(|f| read_head(&f.host, &f.disc_path, 0xC8)) {
        Some(Ok(head)) if head.starts_with(magic) => Some(head),
        // The scan may read this BUP later and take offsets the plan never saw.
        Some(Err(Error::Read(e))) if !matches!(e.kind(), NotFound | PermissionDenied) => {
            return Err(Error::Read(e));
        }
        _ => None,
    };
    tracing::warn!(
        target: "udf",
        path = %ifo.disc_path.escape_debug(),
        backup = backup.is_some(),
        "damaged IFO; VOB offsets come from its backup when that is readable"
    );
    match (backup, short) {
        (None, Some(e)) => Err(e),
        (backup, _) => Ok(backup),
    }
}

// Placement order and constraints for a `VIDEO_TS` folder. DVD-Video records VOB positions
// INSIDE the IFOs, as offsets from the IFO's own first sector; placement must reproduce them
// exactly or fail.
fn place_video_ts(vts: &mut DirNode, start: u32) -> Result<u32> {
    let classes: Vec<Option<Class>> = vts.files.iter().map(|f| classify(&f.name)).collect();
    let mut order: Vec<usize> = (0..vts.files.len()).collect();
    // Canonical on-disc order. Files the naming scheme does not cover (stray
    // extras) sort last and are placed unconstrained.
    order.sort_by_key(|&i| (classes[i].is_none(), classes[i].map(|c| (c.group, c.order))));

    // Sectors of each continuation part and the ones after it in its set, and each set's BUP.
    let mut later = vec![0u64; vts.files.len()];
    let mut sums: HashMap<u32, u64> = HashMap::new();
    for &i in order.iter().rev() {
        if let Some(c) = classes[i].filter(|c| c.role == Role::Continuation) {
            let sum = sums.entry(c.group).or_default();
            *sum += vts.files[i].size.div_ceil(SECTOR as u64);
            later[i] = *sum;
        }
    }
    let mut backups: HashMap<u32, usize> = HashMap::new();
    for (i, c) in classes.iter().enumerate() {
        if let Some(c) = c.filter(|c| c.role == Role::Backup) {
            backups.entry(c.group).or_insert(i);
        }
    }

    // Required start blocks, resolved as each IFO is placed.
    let mut menu_req: HashMap<u32, u32> = HashMap::new();
    let mut title_req: HashMap<u32, u32> = HashMap::new();
    // The groups whose IFO is placed: one without offsets is in neither map.
    let mut seen_ifo: HashSet<u32> = HashSet::new();

    let mut cursor = start;
    // The last title VOB part placed, as `(group, order)`.
    let mut last_vob: Option<(u32, u32)> = None;
    // Where the title VOBs of the set being placed end by its IFO, as (group, block).
    let mut set_end: Option<(u32, u32)> = None;
    for &i in &order {
        let class = classes[i];
        let same_set = class.is_some_and(|c| {
            set_end.is_some_and(|(g, _)| g == c.group)
                && matches!(
                    c.role,
                    Role::Ifo | Role::MenuVob | Role::TitleVob | Role::Continuation
                )
        });
        if !same_set {
            cursor = past_set_end(cursor, set_end.take());
        }
        // Cell addresses run on across the parts: behind a missing one nothing lies where the
        // IFO says. A hole those cells cannot reach past reads as zeros, not as another file.
        if let Some(c) = class
            && c.role == Role::Continuation
            && last_vob != Some((c.group, c.order - 1))
        {
            // With no first part, the set still starts where its IFO points.
            let (from, start) = match last_vob {
                Some((g, o)) if g == c.group => (o + 1, None),
                _ => (2, title_req.get(&c.group).copied()),
            };
            let hole = u64::from(c.order.saturating_sub(from)) * MAX_VOB_SECTORS + later[i];
            // A damaged offset can point past any image: ignore it rather than refuse the folder.
            if let Some(start) = start
                && u64::from(start) + hole <= u64::from(MAX_IMAGE_SECTORS)
            {
                cursor = cursor.max(start);
            }
            cursor =
                u32::try_from(u64::from(cursor) + hole).map_err(|_| Error::DirImageTooLarge)?;
            tracing::warn!(
                target: "udf",
                path = %vts.files[i].disc_path.escape_debug(),
                "VOB parts are not consecutive; the title set reads as blank from there on"
            );
        } else if let Some(c) = class
            && c.role == Role::Continuation
            && vts.files[i].size > 0
            && let Some((_, end)) = set_end.filter(|&(g, _)| g == c.group)
            && let Some(&first) = title_req.get(&c.group)
            && u64::from(cursor) + later[i] < u64::from(end)
        {
            use std::io::ErrorKind::{NotFound, PermissionDenied};
            // Up to BUP_PAD_SECTORS may be the authoring tool's padding: then only a pack that
            // says otherwise moves the part.
            let short = u64::from(cursor) + later[i] + u64::from(BUP_PAD_SECTORS) < u64::from(end);
            // The set may be short: a part before this one may be cut. Its first pack says
            // where it belongs.
            let start = match recorded_start(&vts.files[i]) {
                Ok(start) => start,
                // Placement is never guessed; the caller may try again.
                Err(e) if short && !matches!(e.kind(), NotFound | PermissionDenied) => {
                    return Err(io_at(&vts.files[i].host)(e));
                }
                Err(e) => {
                    log_io(&vts.files[i].host, &e);
                    None
                }
            };
            match start.and_then(|s| first.checked_add(s)) {
                Some(at) if at == cursor => {}
                Some(at)
                    if at > cursor
                        && u64::from(at) + later[i] <= u64::from(end)
                        && u64::from(at - cursor) <= MAX_VOB_SECTORS =>
                {
                    tracing::warn!(
                        target: "udf",
                        path = %vts.files[i].disc_path.escape_debug(),
                        missing_sectors = at - cursor,
                        "the VOB part before this one is cut short; its missing end reads as blank"
                    );
                    cursor = at;
                }
                _ if short => tracing::warn!(
                    target: "udf",
                    path = %vts.files[i].disc_path.escape_debug(),
                    "VOB parts are missing sectors and this one does not say where it belongs; it may be read at the wrong place"
                ),
                _ => {}
            }
        }
        if let Some(c) = class
            && matches!(c.role, Role::TitleVob | Role::Continuation)
        {
            last_vob = Some((c.group, c.order));
        }
        let required = match class.map(|c| (c.group, c.role)) {
            Some((g, Role::MenuVob)) => menu_req.get(&g).copied(),
            Some((g, Role::TitleVob)) => title_req.get(&g).copied(),
            _ => None,
        };
        let lba = match required {
            // The VOB would have to begin inside the file before it.
            Some(req) if req < cursor => {
                return Err(Error::DirImagePlacement {
                    path: vts.files[i].disc_path.clone(),
                });
            }
            Some(req) => req,
            None => cursor,
        };
        cursor = place_file(&mut vts.files[i], lba)?;

        // An IFO just landed: resolve the offsets it declares. Both are
        // relative to the IFO's own first sector.
        if let Some(c) = class
            && c.role == Role::Ifo
        {
            let bup = backups.get(&c.group).map(|&b| &vts.files[b]);
            let head = placement_head(&vts.files[i], bup, c.group)?;
            // `VTS_01_0.IFO` and `VTS_1_0.IFO` are one title set, with two places for its VOBs.
            if !seen_ifo.insert(c.group) {
                return Err(Error::NameCollision {
                    path: vts.files[i].disc_path.clone(),
                });
            }
            if let Some(head) = head {
                let menu = be32_at(&head, 0xC0).unwrap_or(0);
                if menu != 0 {
                    menu_req.insert(c.group, lba.saturating_add(menu));
                }
                // At 0xC4 a title set's IFO has the place of its title VOBs, the VMG that of a
                // table in the IFO itself (TT_SRPT).
                if c.group > 0 {
                    let title = be32_at(&head, 0xC4).unwrap_or(0);
                    if title != 0 {
                        title_req.insert(c.group, lba.saturating_add(title));
                        // VTSI_MAT: the set's last sector at 0x0C, the IFO's at 0x1C. The
                        // BUP is as long as the IFO and ends the set.
                        let ends = be32_at(&head, 0x0C).unwrap_or(0);
                        set_end = ends
                            .checked_sub(be32_at(&head, 0x1C).unwrap_or(0))
                            .filter(|&n| ends != 0 && n > title)
                            .and_then(|n| lba.checked_add(n))
                            .map(|end| (c.group, end));
                    }
                }
            }
        }
    }
    Ok(past_set_end(cursor, set_end))
}

// The cursor moved to the end a set's IFO gives its title VOBs: behind a missing or cut last part
// its cells read blank, not the next file. An end no set can have is a damaged IFO's: ignored.
fn past_set_end(cursor: u32, set_end: Option<(u32, u32)>) -> u32 {
    let Some((group, end)) = set_end.filter(|&(_, end)| end > cursor) else {
        return cursor;
    };
    if u64::from(end - cursor) > 9 * MAX_VOB_SECTORS || end > MAX_IMAGE_SECTORS / 2 {
        return cursor;
    }
    if end - cursor > BUP_PAD_SECTORS {
        tracing::warn!(
            target: "udf",
            vts = group - 1,
            missing_sectors = end - cursor,
            "title set is shorter than its IFO says; the missing end reads as blank"
        );
    }
    end
}

/// What a DVD-Video filename is, for placement purposes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    /// `VIDEO_TS.IFO` / `VTS_nn_0.IFO` — the file the offsets are relative to.
    Ifo,
    /// `VIDEO_TS.VOB` / `VTS_nn_0.VOB` — constrained by the 0xC0 offset.
    MenuVob,
    /// `VTS_nn_1.VOB` — constrained by the 0xC4 offset. For `_2 … _9` see
    /// [`Role::Continuation`].
    TitleVob,
    /// `VTS_nn_2 … _9.VOB`: directly follows the part before it; a missing part leaves a
    /// hole.
    Continuation,
    /// `VIDEO_TS.BUP` / `VTS_nn_0.BUP`: the IFO's copy.
    Backup,
    /// Placed after the rest of its set, no constraint.
    Sequential,
}

#[derive(Debug, Clone, Copy)]
struct Class {
    /// 0 = the Video Manager (`VIDEO_TS.*`), n = title set n.
    group: u32,
    /// Sort key within the group.
    order: u32,
    role: Role,
}

fn classify(name: &str) -> Option<Class> {
    let up = name.to_ascii_uppercase();
    if let Some(ext) = up.strip_prefix("VIDEO_TS.") {
        let (order, role) = match ext {
            "IFO" => (0, Role::Ifo),
            "VOB" => (1, Role::MenuVob),
            "BUP" => (2, Role::Backup),
            _ => return None,
        };
        return Some(Class {
            group: 0,
            order,
            role,
        });
    }
    let rest = up.strip_prefix("VTS_")?;
    let (num, rest) = rest.split_once('_')?;
    let set: u32 = num.parse().ok()?;
    let (part, ext) = rest.split_once('.')?;
    let part: u32 = part.parse().ok()?;
    let (order, role) = match (ext, part) {
        ("IFO", 0) => (0, Role::Ifo),
        ("VOB", 0) => (1, Role::MenuVob),
        ("VOB", 1) => (2, Role::TitleVob),
        ("VOB", n @ 2..=9) => (n + 1, Role::Continuation),
        // Checked, here and below: any number may be in a file name.
        ("VOB", n) => (n.checked_add(1)?, Role::Sequential),
        ("BUP", 0) => (100, Role::Backup),
        _ => return None,
    };
    Some(Class {
        group: set.checked_add(1)?,
        order,
        role,
    })
}

/// Place every file's data, depth-first, packed with no gaps.
fn place_generic(dir: &mut DirNode, cursor: &mut u32) -> Result<()> {
    for f in &mut dir.files {
        *cursor = place_file(f, *cursor)?;
    }
    for sub in &mut dir.dirs {
        place_generic(sub, cursor)?;
    }
    Ok(())
}

// Reject a Blu-ray 3D tree: a real 3D disc's `.ssif` ALIASES the same sectors as its
// base/dependent `.m2ts`, which this planner cannot express (it would allocate disjoint
// copies).
fn reject_ssif(root: &DirNode) -> Result<()> {
    let stream = child_dir(root, "BDMV").and_then(|bdmv| child_dir(bdmv, "STREAM"));
    match stream.and_then(|stream| child_dir(stream, "SSIF")) {
        Some(_) => Err(Error::DirImageSsifUnsupported),
        None => Ok(()),
    }
}

// Plan an image over `root`. `total_sectors` feeds the oversize gate that decides what `-t 1`
// selects; it is the image's OWN size, never padded to a media tier.
pub(super) fn plan(root: &Path) -> Result<Layout> {
    let mut tree = walk(root, "", 0, &mut 0)?;
    tree.name = String::new();

    if child_dir(&tree, "BDMV").is_none() && child_dir(&tree, "VIDEO_TS").is_none() {
        return Err(Error::DirImageUnsupportedTree);
    }
    reject_ssif(&tree)?;

    // Metadata: block 0 is the FSD, block 1 its Terminating Descriptor.
    let mut next = 2u32;
    // UDF 3.2.1.1 reserves Unique IDs 1-15: the root is 0, the rest start at 16.
    let mut uid = 16u64;
    assign_metadata(&mut tree, 0, &mut next, &mut uid);
    tree.unique_id = 0;
    tree.parent_icb_lba = tree.icb_lba; // root's parent FID points at itself

    let part_start = MIN_PART_START;
    debug_assert!(part_start > ANCHOR_LBA);
    // Data starts after the metadata region AND above the floor, so nothing
    // lands at a low LBA a consumer treats as "no extent".
    let meta_end = part_start as u64 + next as u64;
    let data_start_abs = meta_end.max(DATA_FLOOR as u64);
    let mut cursor =
        u32::try_from(data_start_abs - part_start as u64).map_err(|_| Error::DirImageTooLarge)?;

    let video_ts = tree
        .dirs
        .iter()
        .position(|d| d.name.eq_ignore_ascii_case("VIDEO_TS"));
    if let Some(idx) = video_ts {
        cursor = place_video_ts(&mut tree.dirs[idx], cursor)?;
        // That placed the files of VIDEO_TS itself.
        for sub in tree.dirs[idx].dirs.iter_mut() {
            place_generic(sub, &mut cursor)?;
        }
    }
    for f in &mut tree.files {
        cursor = place_file(f, cursor)?;
    }
    for (i, sub) in tree.dirs.iter_mut().enumerate() {
        if Some(i) != video_ts {
            place_generic(sub, &mut cursor)?;
        }
    }

    let (dir_count, file_count) = (every_dir(&tree).len() as u32, files(&tree).len() as u32);

    let part_sectors = cursor;
    let total = part_start as u64 + part_sectors as u64 + 1; // + trailing anchor
    let total_sectors = u32::try_from(total).map_err(|_| Error::DirImageTooLarge)?;
    if total_sectors > MAX_IMAGE_SECTORS {
        return Err(Error::DirImageTooLarge);
    }
    check_footprint(&tree)?;

    let volume_id = root
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        // `.` and `..` have no name of their own; a drive's root has none at all.
        .or_else(|| {
            let real = root.canonicalize().ok()?;
            Some(real.file_name()?.to_string_lossy().into_owned())
        })
        .unwrap_or_else(|| "FREEMKV".to_string());
    // A 32-byte d-string holds 30 ASCII characters or 15 UTF-16 units. Written and read back: it
    // is the name a reader of the image sees.
    let (mut units, room) = (0, if volume_id.is_ascii() { 30 } else { 15 });
    let fits = |c: &char| {
        units += c.len_utf16();
        units <= room
    };
    let cut: String = volume_id.chars().take_while(fits).collect();
    let mut field = [0u8; 32];
    put_dstring(&mut field, &cut);
    let volume_id = crate::parse_dstring(&field);

    Ok(Layout {
        part_start,
        part_sectors,
        total_sectors,
        volume_id,
        file_count,
        dir_count,
        next_unique_id: uid,
        root: tree,
    })
}

/// Every file in the tree, in the order of [`every_dir`].
pub(super) fn files(root: &DirNode) -> Vec<&FileNode> {
    let dirs = every_dir(root).into_iter();
    dirs.flat_map(|d| &d.files).collect()
}

/// Metadata footprint in blocks, which `plan` bounds against `MAX_META_BYTES`: the FSD and its
/// Terminating Descriptor, and each directory's File Entries and FID list.
pub(super) fn metadata_block_count(root: &DirNode) -> u64 {
    let entries = every_dir(root)
        .into_iter()
        .map(|d| 1 + d.files.len() as u64);
    2 + entries.sum::<u64>() + dir_sectors(root)
}

#[cfg(test)]
#[path = "layout_tests.rs"]
mod tests;
