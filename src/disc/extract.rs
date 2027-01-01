//! `Disc::extract_tree` — decrypted file-tree extraction (`dir://`).
//!
//! The filesystem enumeration and decryption are entirely reused: `udf::read_filesystem_sized`
//! yields the recursive [`UdfFs`] tree (BD and DVD alike), and `whole_disc::PreparedReader`
//! applies AACS / CSS in-place. This module is the focused per-file producer:
//! tree walk, host-path mapping, sparse-gap handling and file publication.
//! Decryption, alignment and read recovery belong to the prepared reader and Read stage.

use super::{Disc, ScanReads};
use crate::error::{Error, Result};
use crate::io::tree_sink::TreeSink;
use crate::sector::SectorSource;
use crate::udf::{self, DirEntry, UdfFs};
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use crate::consts::{SECTOR_BYTES, SECTOR_BYTES_U64};
const READ_BATCH_SECTORS: u32 = crate::sector::read_stage::READ_BATCH_SECTORS;

/// Options for [`Disc::extract_tree`].
#[derive(Default)]
pub struct ExtractOptions<'a> {
    /// Overwrite into a non-empty destination directory. Without it a
    /// non-empty target is refused (mixing two discs' trees).
    pub force: bool,
    /// The rip's up-front key set (KU §3.1), scope `WholeDisc`. For an AACS disc every file is
    /// read through the set's reader: proven files by its map, the rest proven on arrival. A
    /// readable unit no held key opens is zero-filled and counted unreadable, as is every
    /// encrypted BD unit with `None` (an HD DVD read then fails with E7013);
    /// `check_decryptable` refuses such a disc first.
    pub keys: Option<&'a crate::keys::KeyRing>,
}

/// Per-file extraction outcome.
#[derive(Debug, Clone)]
pub struct FileResult {
    /// Host-relative path (the mirrored disc path, sanitized).
    pub path: PathBuf,
    /// Bytes written that decrypted cleanly.
    pub bytes_good: u64,
    /// Bytes lost: unreadable sectors and units that do not decrypt. The read leaves zeros for
    /// both; they are counted here.
    pub bytes_unreadable: u64,
    /// True when the file was fully written (renamed from `.partial`).
    pub complete: bool,
}

/// Aggregate result of an [`extract_tree`](Disc::extract_tree) run.
#[derive(Debug, Clone, Default)]
pub struct ExtractResult {
    /// Per-file results, in extraction order.
    pub files: Vec<FileResult>,
    /// Aggregate good bytes across all files.
    pub bytes_good: u64,
    /// Aggregate lost bytes — bad sectors AND undecryptable units (one bucket).
    pub bytes_unreadable: u64,
    /// True when the run was not stopped, every file completed, no loss was recorded and every
    /// folder's file list could be read whole.
    pub complete: bool,
    /// True when the run stopped early on an interrupt / progress halt.
    pub halted: bool,
    /// What the copy did with its root `AACS` folder (renamed `SCAA`, or kept). `None` for a
    /// halted run, a disc without one, or a reader that keeps the disc's own names (a raw copy).
    pub names: Option<crate::whole_disc::DecryptedNames>,
}

impl ExtractResult {
    /// Total bytes lost. A non-zero value means the extraction is holed; the CLI
    /// exits non-zero so a script can re-run through the `iso://` multipass path.
    pub fn bytes_lost(&self) -> u64 {
        self.bytes_unreadable
    }
}

/// One file scheduled for extraction, resolved against the reader in the
/// structure phase, before any file data is read.
struct PlannedFile {
    /// Host-relative path (sanitized, collision-checked).
    host_rel: PathBuf,
    /// Declared file size in bytes (trim target).
    size: u64,
    /// Inline (ICB-embedded) data, if any. When `Some`, `extents` is empty.
    inline: Option<Vec<u8>>,
    /// Absolute disc extents, each carrying whether it was ever RECORDED (an
    /// ECMA-167 4/14.14.1.1 type-1 extent is allocated but not recorded: it
    /// occupies the file's byte space and its contents are zeros).
    extents: Vec<crate::udf::AbsExtent>,
    /// Lost whole: its data cannot be located (an unreadable File Entry, or a bus-encrypted
    /// stream file the reader's bus map could not map), or it has more extents than the plan
    /// may hold. Never read or written, only counted lost.
    unmapped: bool,
}

impl Disc {
    /// Extract this disc's **decrypted file tree** to `dest`. 1-shot,
    /// decrypt-only, no recovery loop.
    ///
    /// `reader` is consumed for content reads. `dest` receives the tree
    /// STRAIGHT IN (no auto-named subfolder). The caller must have run the
    /// pre-flight decrypt gate ([`check_decryptable`](crate::keys::check_decryptable)).
    ///
    /// Bad sectors become zero-filled holes; files are written `<name>.partial` and renamed
    /// on success. Progress is `PassKind::Extract` events, loss goes to `ctx.stats`; a Stop
    /// ends the run at a file or batch boundary, the in-flight file left `.partial`.
    pub fn extract_tree(
        &self,
        reader: &mut dyn SectorSource,
        dest: &Path,
        opts: &ExtractOptions,
        ctx: &crate::ctx::Ctx,
    ) -> Result<ExtractResult> {
        // Output dir policy (pre-flight, before any read).
        let mut sink = TreeSink::create(dest, opts.force)?;
        let empty = crate::keys::KeyRing::none();
        let keys = opts.keys.unwrap_or(&empty);
        let mut prepared = match keys.whole_disc_reader(self, reader, Some(&ctx.halt)) {
            Ok(reader) => reader,
            Err(Error::Halted) => {
                return Ok(ExtractResult {
                    halted: true,
                    ..Default::default()
                });
            }
            Err(e) => return Err(e),
        };
        self.extract_into(&mut prepared, &mut sink, ctx)
    }

    /// Extract files from an already-prepared reader. This adapter never acquires keys,
    /// configures decryption or implements a read/recovery policy.
    pub fn extract_into<S: SectorSource>(
        &self,
        reader: &mut crate::whole_disc::PreparedReader<S>,
        sink: &mut TreeSink,
        ctx: &crate::ctx::Ctx,
    ) -> Result<ExtractResult> {
        sink.set_halt(&ctx.halt);
        // A folder holds listed files only, so its filesystem reads are not refused. A stream
        // file the reader has no place for is lost whole below: it would pass as ciphertext.
        let hidden = reader.hidden_streams.take().is_some();

        // ── Phase 1: read the FS structure + all file extents (raw) ──────
        let mut reads = ScanReads::new(reader).with_halt(Some(&ctx.halt));
        let mounted = udf::read_filesystem_sized(&mut reads, self.capacity_sectors);
        let fs = match reads.verdict(mounted) {
            Ok(fs) => fs,
            // Stopped before anything was written.
            Err(Error::Halted) => {
                return Ok(ExtractResult {
                    halted: true,
                    ..Default::default()
                });
            }
            Err(e) => return Err(e),
        };
        let unmapped: Vec<u32> = reader
            .unmapped_stream_files()
            .iter()
            .map(|u| u.icb)
            .collect();
        let mut planned: Vec<PlannedFile> = Vec::new();
        let mut dirs: Vec<PathBuf> = Vec::new();
        // The collision fold depends on the REAL target volume: fold case only
        // where the host would (APFS/NTFS), never on a case-sensitive volume.
        sink.probe_case();
        let mut room = MAX_PLANNED_EXTENTS;
        let mut reads = ScanReads::new(reader).with_halt(Some(&ctx.halt));
        let planned_all = plan_tree(
            &mut reads,
            &fs,
            &fs.root,
            Path::new(""),
            "",
            sink,
            &unmapped,
            &mut planned,
            &mut dirs,
            &mut room,
            &ctx.halt,
        );
        let planned_all = reads.verdict(planned_all).and_then(|()| ctx.halt.check());
        match planned_all {
            Ok(()) => {}
            // Stopped before anything was written.
            Err(Error::Halted) => {
                return Ok(ExtractResult {
                    halted: true,
                    ..Default::default()
                });
            }
            Err(e) => return Err(e),
        }

        if hidden {
            for pf in &mut planned {
                if !pf.unmapped && is_stream_file(&pf.host_rel) && !placed(pf, reader) {
                    tracing::warn!(target: "freemkv::extract", file = %pf.host_rel.display(), "stream file was not located when the disc was read for its keys; file lost whole");
                    pf.unmapped = true;
                    pf.extents = Vec::new();
                }
            }
        }

        // Free-space pre-check: refuse up front if the tree won't fit, before
        // writing a single file (best-effort; only enforced where the platform
        // exposes free space).
        let total_bytes = planned
            .iter()
            .fold(0u64, |sum, p| sum.saturating_add(p.size));
        // A file lost whole takes no space.
        let to_write: Vec<(&Path, u64)> = planned
            .iter()
            .filter(|p| !p.unmapped)
            .map(|p| (p.host_rel.as_path(), p.size))
            .collect();
        sink.reserve(&to_write)?;

        // Create directories up-front so a leaf write never races a missing
        // parent. The root itself already exists.
        sink.make_dirs(&dirs)?;

        reader.observe(ctx);

        let mut result = ExtractResult::default();
        let mut done_bytes: u64 = 0;
        // Cumulative zero-filled-unreadable bytes, so the live progress channel
        // can report the good/unreadable split instead of pinning unreadable at 0.
        let mut done_unreadable: u64 = 0;

        for pf in &planned {
            if ctx.halt.is_cancelled() {
                result.halted = true;
                break;
            }
            // Lost whole: an unreadable File Entry, too many extents, or a bus-encrypted stream
            // the bus map lacks (§3.7 Note: "PC Host shall decrypt bus-encrypted Clip AV stream
            // file"), which would be written still encrypted.
            if pf.unmapped {
                let (fr, halted) =
                    unmapped_file(pf, total_bytes, &mut done_bytes, &mut done_unreadable, ctx);
                result.bytes_unreadable =
                    result.bytes_unreadable.saturating_add(fr.bytes_unreadable);
                result.files.push(fr);
                if halted {
                    result.halted = true;
                    break;
                }
                continue;
            }
            // Bad sectors and units that do not decrypt arrive as zeros and are only counted. An
            // error ends the run and abandons the file.
            let extracted = extract_one_file(
                reader,
                sink,
                pf,
                total_bytes,
                &mut done_bytes,
                &mut done_unreadable,
                ctx,
            );
            let (fr, halted) = match extracted {
                Ok(r) => r,
                Err(e) => {
                    sink.sync_last_dir_aside();
                    return Err(e);
                }
            };

            result.bytes_good = result.bytes_good.saturating_add(fr.bytes_good);
            result.bytes_unreadable = result.bytes_unreadable.saturating_add(fr.bytes_unreadable);
            result.files.push(fr);
            if halted {
                result.halted = true;
                break;
            }
        }

        // The files published before a Stop keep their names too.
        if result.halted {
            sink.sync_last_dir_aside();
        } else if !sink.sync_last_dir() {
            // Nothing more is asked of a folder that may not answer.
            result.halted = true;
        }

        // Only a copy read under the decrypted-name policy renames (never a raw one).
        if !result.halted && reader.decrypted_names() {
            result.names = host_names(&fs, sink.dest(), &mut result.files);
        }
        if fs.listing_incomplete() {
            tracing::warn!(target: "freemkv::extract", "a folder was listed without its files; they are missing from the copy");
        }
        result.complete = !result.halted
            && !fs.listing_incomplete()
            && result.bytes_unreadable == 0
            && result.files.iter().all(|f| f.complete);
        Ok(result)
    }
}

// Most extents a planned tree holds: many names can share one fragmented File Entry.
const MAX_PLANNED_EXTENTS: usize = if cfg!(test) { 1024 } else { 1 << 22 };

/// Recursively plan the host tree: collect directories to create and files to
/// extract, sanitizing each component and detecting host-path collisions.
/// Preserves every directory, including protection and BD-J identity metadata.
#[allow(clippy::too_many_arguments)]
fn plan_tree(
    reader: &mut dyn SectorSource,
    fs: &UdfFs,
    dir: &DirEntry,
    host_rel: &Path,
    disc_path: &str,
    sink: &mut TreeSink,
    unmapped: &[u32],
    files: &mut Vec<PlannedFile>,
    dirs: &mut Vec<PathBuf>,
    room: &mut usize,
    halt: &crate::halt::Halt,
) -> Result<()> {
    for entry in &dir.entries {
        if halt.is_cancelled() {
            return Err(Error::Halted);
        }
        if entry.name.is_empty() {
            // The "parent" FID (".") has an empty name — skip.
            continue;
        }
        let child_disc = format!("{disc_path}/{}", entry.name);
        let child_rel = sink.claim(host_rel, &entry.name, &child_disc, entry.is_dir)?;
        if entry.is_dir {
            dirs.push(child_rel.clone());
            plan_tree(
                reader,
                fs,
                entry,
                &child_rel,
                &child_disc,
                sink,
                unmapped,
                files,
                dirs,
                room,
                halt,
            )?;
        } else if unmapped.contains(&entry.meta_lba) {
            files.push(PlannedFile {
                host_rel: child_rel,
                size: entry.size,
                inline: None,
                extents: Vec::new(),
                unmapped: true,
            });
        } else {
            // A File Entry damaged when it was listed has size 0 too: ask again before the file
            // is taken for an empty one.
            let size = match entry.size {
                0 => fs.file_size_at(reader, entry.meta_lba),
                n => Ok(n),
            };
            // One read of the File Entry; only an embedded file needs the second.
            let mut located = match size {
                Ok(size) => match fs.extents_abs_at(reader, entry.meta_lba) {
                    Ok(extents) => Ok((size, None, extents)),
                    Err(Error::UdfEmbeddedData) => fs
                        .inline_data_at(reader, entry.meta_lba)
                        .map(|inline| (size, inline, Vec::new())),
                    Err(e) => Err(e),
                },
                Err(e) => Err(e),
            };
            let mut lost = false;
            if let Ok((size, _, extents)) = &located {
                match room.checked_sub(extents.len()) {
                    Some(left) => *room = left,
                    None => {
                        tracing::warn!(
                            target: "freemkv::extract",
                            file = %child_rel.display(),
                            extents = extents.len(),
                            "too many extents to plan; file lost whole"
                        );
                        located = Ok((*size, None, Vec::new()));
                        lost = true;
                    }
                }
            }
            match located {
                Ok((size, inline, extents)) => files.push(PlannedFile {
                    host_rel: child_rel,
                    size,
                    inline,
                    extents,
                    unmapped: lost,
                }),
                // A Stop, a dead bus or a gone source ends the run; it is not a damaged entry.
                Err(e) if crate::whole_disc::fatal(&e) => return Err(e),
                // A damaged File Entry loses that one file, not the tree around it.
                Err(e) => {
                    tracing::warn!(
                        target: "freemkv::extract",
                        file = %child_rel.display(),
                        code = e.code(),
                        "file entry unreadable; file lost whole"
                    );
                    files.push(PlannedFile {
                        host_rel: child_rel,
                        size: entry.size,
                        inline: None,
                        extents: Vec::new(),
                        unmapped: true,
                    });
                }
            }
        }
    }
    Ok(())
}

// Whether `rel` is a file of AACS content: in `BDMV/STREAM`, or an EVO in `HVDVD_TS`.
fn is_stream_file(rel: &Path) -> bool {
    let mut parts = rel.iter().map(|c| c.to_string_lossy().to_ascii_uppercase());
    match parts.next().as_deref() {
        Some("BDMV") => parts.next().as_deref() == Some("STREAM"),
        Some("HVDVD_TS") => parts.next_back().is_some_and(|n| n.ends_with(".EVO")),
        _ => false,
    }
}

// Whether all that is read of `pf` lies in the content the reader was built over.
fn placed<S: SectorSource>(
    pf: &PlannedFile,
    reader: &crate::whole_disc::PreparedReader<S>,
) -> bool {
    let mut at = 0u64;
    pf.extents.iter().all(|e| {
        let left = pf.size.saturating_sub(at);
        at = at.saturating_add(u64::from(e.len).next_multiple_of(SECTOR_BYTES_U64));
        let read = u64::from(e.len).min(left).div_ceil(SECTOR_BYTES_U64);
        !e.recorded || reader.covers(e.lba, read)
    })
}

// The root folder names at `dest`. A read view `fs` that could not rename (mirror needs
// rebuilding) extracted `AACS`: renamed here, `files` following. A second folder is replaced
// only if it is an earlier extract of this disc (`earlier_copy`); else the copy keeps `AACS`.
fn host_names(
    fs: &UdfFs,
    dest: &Path,
    files: &mut [FileResult],
) -> Option<crate::whole_disc::DecryptedNames> {
    use crate::whole_disc::{DecryptedNames, NamesKept};
    let rule = crate::whole_disc::DECRYPTED_NAME_RULES[0];
    let on_disc = |name: &str| {
        fs.root
            .entries
            .iter()
            .any(|e| e.is_dir && e.name.eq_ignore_ascii_case(name))
    };
    let (disc_from, disc_to) = (on_disc(rule.from), on_disc(rule.to));
    if !disc_from && !disc_to {
        return None;
    }
    let kept = |cause| Some(DecryptedNames::Kept { cause });
    let listed = || -> std::io::Result<(Option<OsString>, Option<OsString>)> {
        let mut found = (None, None);
        for e in std::fs::read_dir(dest)? {
            let e = e?;
            if !e.file_type()?.is_dir() {
                continue;
            }
            let n = e.file_name();
            match n.to_str() {
                Some(s) if s.eq_ignore_ascii_case(rule.from) => found.0 = Some(n),
                Some(s) if s.eq_ignore_ascii_case(rule.to) => found.1 = Some(n),
                _ => {}
            }
        }
        Ok(found)
    };
    let Ok((from, to)) = listed() else {
        return kept(NamesKept::Unexpected);
    };
    // The view lists both only when the disc itself has both: its rename was refused.
    let mut collision = disc_from && disc_to;
    if !collision {
        // `disc_from`: the view kept `AACS`, so the extracted folder is `from` and a host
        // `to` is the earlier one; else the view renamed, and a host `from` is.
        let stale = if disc_from { to.clone() } else { from.clone() };
        let fresh = if disc_from { from.clone() } else { to.clone() };
        let disc = fs.find_dir(&format!("/{}", if disc_from { rule.from } else { rule.to }));
        if let (Some(fresh), Some(disc)) = (&fresh, disc) {
            drop_1_8_6_bak(&dest.join(fresh), disc);
        }
        if let (Some(stale), Some(fresh), Some(disc)) = (stale, fresh, disc) {
            let whole = !files.iter().any(|f| {
                f.path
                    .components()
                    .next()
                    .is_some_and(|c| c.as_os_str().eq_ignore_ascii_case(&fresh))
                    && (f.bytes_unreadable > 0 || !f.complete)
            });
            if whole && earlier_copy(&dest.join(&stale), &dest.join(&fresh), disc) {
                if let Err(e) = std::fs::remove_dir_all(dest.join(&stale)) {
                    tracing::warn!(target: "freemkv::extract", error = %e, "earlier folder not removed");
                }
            } else {
                collision = true;
            }
        }
        if !collision
            && disc_from
            && let Some(from) = &from
            && !dest.join(rule.to).exists()
        {
            match std::fs::rename(dest.join(from), dest.join(rule.to)) {
                Ok(()) => rehome(files, from, rule.to),
                Err(e) => {
                    tracing::warn!(target: "freemkv::extract", error = %e, "AACS folder rename failed")
                }
            }
        }
    }
    match listed() {
        Err(_) => kept(NamesKept::Unexpected),
        Ok((Some(_), _)) if collision => kept(NamesKept::Collision),
        Ok((Some(_), _)) => kept(NamesKept::Unexpected),
        Ok((None, Some(_))) => Some(DecryptedNames::Renamed {
            mirror_sectors_restored: 0,
        }),
        Ok((None, None)) => None,
    }
}

// Files the OS drops into any folder it shows; never this disc's, never a reason to keep one.
const OS_DROPPINGS: [&str; 3] = [".ds_store", "thumbs.db", "desktop.ini"];

// The disc entry and host path in `fresh` (extracted from `disc`) that stale entry `name`
// stands for: the same name, or 1.8.6's `Unit_Key_RO.bak` for `Unit_Key_RO.inf`.
fn counterpart<'a>(
    disc: &'a DirEntry,
    fresh: &Path,
    name: &str,
) -> Option<(&'a DirEntry, PathBuf)> {
    let name = if name.eq_ignore_ascii_case("Unit_Key_RO.bak") {
        "Unit_Key_RO.inf"
    } else {
        name
    };
    let entry = disc
        .entries
        .iter()
        .find(|e| e.name.eq_ignore_ascii_case(name))?;
    let host = std::fs::read_dir(fresh)
        .ok()?
        .filter_map(|e| e.ok())
        .find(|e| {
            e.file_name()
                .to_str()
                .is_some_and(|n| n.eq_ignore_ascii_case(&entry.name))
        })?;
    Some((entry, host.path()))
}

fn same_bytes(a: &Path, b: &Path) -> bool {
    use std::io::Read;
    let (Ok(ma), Ok(mb)) = (std::fs::metadata(a), std::fs::metadata(b)) else {
        return false;
    };
    if ma.len() != mb.len() {
        return false;
    }
    let (Ok(mut fa), Ok(mut fb)) = (std::fs::File::open(a), std::fs::File::open(b)) else {
        return false;
    };
    let mut ba = [0u8; 64 * 1024];
    let mut bb = [0u8; 64 * 1024];
    loop {
        let Ok(na) = fa.read(&mut ba) else {
            return false;
        };
        if na == 0 {
            return matches!(fb.read(&mut bb[..1]), Ok(0));
        }
        if fb.read_exact(&mut bb[..na]).is_err() || ba[..na] != bb[..na] {
            return false;
        }
    }
}

// Whether `stale` is an earlier extract of this disc: every entry is one the disc's folder
// `disc` lists (OS droppings aside), and every file holds the bytes of its freshly extracted
// twin under `fresh`. A link, an unlisted name or different bytes is someone else's.
fn earlier_copy(stale: &Path, fresh: &Path, disc: &DirEntry) -> bool {
    let Ok(entries) = std::fs::read_dir(stale) else {
        return false;
    };
    entries.into_iter().all(|e| {
        let Ok(e) = e else { return false };
        let (Ok(kind), Some(name)) = (e.file_type(), e.file_name().to_str().map(String::from))
        else {
            return false;
        };
        if kind.is_file() && OS_DROPPINGS.contains(&name.to_ascii_lowercase().as_str()) {
            return true;
        }
        match counterpart(disc, fresh, &name) {
            Some((entry, twin)) if kind.is_dir() && entry.is_dir => {
                earlier_copy(&e.path(), &twin, entry)
            }
            Some((entry, twin)) if kind.is_file() && !entry.is_dir => same_bytes(&e.path(), &twin),
            _ => false,
        }
    })
}

// A 1.8.6 extract's `Unit_Key_RO.bak` left in the fresh folder beside the key file it was
// renamed from: dropped when the disc has no `.bak` and its bytes are the key file's.
fn drop_1_8_6_bak(fresh: &Path, disc: &DirEntry) {
    let lists = |n: &str| disc.entries.iter().any(|e| e.name.eq_ignore_ascii_case(n));
    if lists("Unit_Key_RO.bak") || !lists("Unit_Key_RO.inf") {
        return;
    }
    let Some(bak) = std::fs::read_dir(fresh).ok().and_then(|d| {
        d.filter_map(|e| e.ok()).find(|e| {
            e.file_name()
                .to_str()
                .is_some_and(|n| n.eq_ignore_ascii_case("Unit_Key_RO.bak"))
        })
    }) else {
        return;
    };
    if let Some((_, inf)) = counterpart(disc, fresh, "Unit_Key_RO.inf")
        && bak.file_type().is_ok_and(|t| t.is_file())
        && same_bytes(&bak.path(), &inf)
        && let Err(e) = std::fs::remove_file(bak.path())
    {
        tracing::warn!(target: "freemkv::extract", error = %e, "1.8.6 Unit_Key_RO.bak not removed");
    }
}

// Point each result path under top-level folder `from` at `to`.
fn rehome(files: &mut [FileResult], from: &OsString, to: &str) {
    for f in files {
        let mut parts = f.path.components();
        if parts
            .next()
            .is_some_and(|c| c.as_os_str().eq_ignore_ascii_case(from))
        {
            f.path = Path::new(to).join(parts.as_path());
        }
    }
}

// Accounts a file planned as lost whole (`PlannedFile::unmapped`): nothing is written for it.
fn unmapped_file(
    pf: &PlannedFile,
    total_bytes: u64,
    done_bytes: &mut u64,
    done_unreadable: &mut u64,
    ctx: &crate::ctx::Ctx,
) -> (FileResult, bool) {
    tracing::warn!(
        target: "freemkv::extract",
        file = %pf.host_rel.display(),
        "file lost whole; not extracted"
    );
    *done_bytes = done_bytes.saturating_add(pf.size);
    *done_unreadable = done_unreadable.saturating_add(pf.size);
    if pf.size > 0 {
        ctx.stats.add_skip(pf.size);
    }
    report(ctx, *done_bytes, *done_unreadable, total_bytes);
    let fr = FileResult {
        path: pf.host_rel.clone(),
        bytes_good: 0,
        bytes_unreadable: pf.size,
        complete: false,
    };
    (fr, ctx.halt.is_cancelled())
}

// Extracts one file via `<host>.partial` (bad sectors -> zero holes), then renames.
// Returns `(FileResult, halted)`; `halted` stops the run (an unfinished file stays
// `.partial`; a finished inline file is already renamed).
fn extract_one_file<S: SectorSource>(
    dec: &mut crate::whole_disc::PreparedReader<S>,
    sink: &TreeSink,
    pf: &PlannedFile,
    total_bytes: u64,
    done_bytes: &mut u64,
    done_unreadable: &mut u64,
    ctx: &crate::ctx::Ctx,
) -> Result<(FileResult, bool)> {
    let mut file = sink.begin(&pf.host_rel, pf.size)?;

    let mut fr = FileResult {
        path: pf.host_rel.clone(),
        bytes_good: 0,
        bytes_unreadable: 0,
        complete: false,
    };

    // Inline (ICB-embedded) file: data already in hand, never read through the
    // extent walk (nav files are clear). Write verbatim, trimmed to size.
    if let Some(bytes) = &pf.inline {
        let n = (pf.size as usize).min(bytes.len());
        if stopped(file.write(&bytes[..n]))? {
            return Ok((fr, true));
        }
        fr.bytes_good = n as u64;
        // Data shorter than the declared size: the padded tail is lost, not good.
        let gap = pf.size - n as u64;
        fr.bytes_unreadable = gap;
        *done_unreadable = done_unreadable.saturating_add(gap);
        if gap > 0 {
            ctx.stats.add_skip(gap);
        }
        if stopped(file.finish())? {
            return Ok((fr, true));
        }
        fr.complete = true;
        *done_bytes = done_bytes.saturating_add(pf.size);
        report(ctx, *done_bytes, *done_unreadable, total_bytes);
        return Ok((fr, ctx.halt.is_cancelled()));
    }

    let mut written: u64 = 0;
    let mut buf = vec![0u8; READ_BATCH_SECTORS as usize * SECTOR_BYTES];
    'extents: for &crate::udf::AbsExtent {
        lba: abs_lba,
        len: byte_len,
        recorded,
    } in &pf.extents
    {
        if written >= pf.size {
            break;
        }
        // ECMA-167 4/14.14.1.1 type 1: allocated but NOT recorded. Write zeros
        // WITHOUT reading the media (mirrors `UdfFs::read_file_limited`) — skipping
        // the extent entirely would slide every later extent's bytes down.
        if !recorded {
            let sectors = (byte_len as u64).div_ceil(SECTOR_BYTES_U64);
            let hole_bytes = (sectors * SECTOR_BYTES_U64).min(pf.size.saturating_sub(written));
            let mut left = hole_bytes;
            // Zeros up to a batch: the walk leaves `buf` at its last read's length.
            let batch = u64::from(READ_BATCH_SECTORS) * SECTOR_BYTES_U64;
            buf.clear();
            buf.resize(hole_bytes.min(batch) as usize, 0);
            #[cfg(test)]
            tests::HOLE_ZEROED.with(|n| n.set(n.get() + buf.len() as u64));
            while left > 0 {
                let n = left.min(buf.len() as u64) as usize;
                if stopped(file.write(&buf[..n]))? {
                    return Ok((fr, true));
                }
                written = written.saturating_add(n as u64);
                fr.bytes_good = fr.bytes_good.saturating_add(n as u64);
                *done_bytes = done_bytes.saturating_add(n as u64);
                left -= n as u64;
                report(ctx, *done_bytes, *done_unreadable, total_bytes);
                if ctx.halt.is_cancelled() {
                    return Ok((fr, true));
                }
            }
            if written >= pf.size {
                break 'extents;
            }
            continue;
        }
        let sectors = (byte_len as u64).div_ceil(SECTOR_BYTES_U64) as u32;
        let extent = crate::disc::Extent {
            start_lba: abs_lba,
            sector_count: sectors,
        };
        let mut walk = match dec.walk(vec![extent], ctx) {
            Ok(walk) => walk,
            Err(e) => return Err(file.abandon(e)),
        };
        let loss = walk.loss();
        let mut accounted_loss = 0;
        loop {
            let blanked_before = dec.blanked_bytes();
            match walk.next(dec, &mut buf) {
                Ok(false) => break,
                Ok(true) => {}
                Err(Error::Halted) => return Ok((fr, true)),
                Err(e) => return Err(file.abandon(e)),
            }
            dec.host_lost = walk.host_lost;
            let want = buf.len();
            let lost = loss.bytes().saturating_sub(accounted_loss);
            accounted_loss = loss.bytes();
            let chunk_bytes = want as u64;
            // Clip the chunk to the remaining file size on the final extent.
            let remaining = pf.size.saturating_sub(written);
            let usable = chunk_bytes.min(remaining) as usize;
            {
                // Unreadable ranges were zero-filled by the extent walk; record the
                // holes and keep going (no abort).
                // Past the file's end the walk's zeros are not the file's loss.
                let lost = if usable < want {
                    walk.lost_before(usable as u64)
                } else {
                    lost.min(usable as u64)
                };
                if stopped(file.write(&buf[..usable]))? {
                    return Ok((fr, true));
                }
                // Encrypted data the reader blanked is unreadable, not good bytes.
                let blanked = (dec.blanked_bytes() - blanked_before).min(usable as u64 - lost);
                let bad = lost + blanked;
                fr.bytes_good = fr.bytes_good.saturating_add(usable as u64 - bad);
                fr.bytes_unreadable = fr.bytes_unreadable.saturating_add(bad);
                *done_unreadable = done_unreadable.saturating_add(bad);
            }
            written = written.saturating_add(usable as u64);
            *done_bytes = done_bytes.saturating_add(usable as u64);
            report(ctx, *done_bytes, *done_unreadable, total_bytes);
            if ctx.halt.is_cancelled() {
                // Leave the `.partial`; do NOT rename — this file stays incomplete.
                return Ok((fr, true));
            }
            if written >= pf.size {
                break 'extents;
            }
        }
    }

    // Extents that under-cover the declared size leave a zero-padded tail: count it lost
    // so the file is not reported clean.
    if written < pf.size {
        let gap = pf.size - written;
        fr.bytes_unreadable = fr.bytes_unreadable.saturating_add(gap);
        *done_unreadable = done_unreadable.saturating_add(gap);
        *done_bytes = done_bytes.saturating_add(gap);
        ctx.stats.add_skip(gap);
        report(ctx, *done_bytes, *done_unreadable, total_bytes);
    }
    if stopped(file.finish())? {
        return Ok((fr, true));
    }
    fr.complete = true;
    Ok((fr, false))
}

// Whether a Stop ended the output's own wait: the file then stays `.partial`.
fn stopped(r: Result<()>) -> Result<bool> {
    match r {
        Ok(()) => Ok(false),
        Err(Error::Halted) => Ok(true),
        Err(e) => Err(e),
    }
}

/// Emit the run's progress as an [`Event::Pass`](crate::Event::Pass).
fn report(ctx: &crate::ctx::Ctx, done: u64, unreadable: u64, total: u64) {
    let pp = crate::progress::PassProgress {
        kind: crate::progress::PassKind::Extract,
        work_done: done,
        work_total: total,
        // `done` counts good AND unreadable bytes together; split them so a
        // live-progress-only consumer sees a holed extraction as holed,
        // not a clean climb to 100% (this used to pin unreadable at 0).
        bytes_good_total: done.saturating_sub(unreadable),
        bytes_unreadable_total: unreadable,
        bytes_pending_total: 0,
        bytes_retryable_total: 0,
        bytes_total_disc: total,
        disc_duration_secs: None,
        bytes_bad_in_main_title: 0,
        main_title_duration_secs: None,
        main_title_size_bytes: None,
        located: Default::default(),
    };
    ctx.emit(crate::event::Event::Pass(&pp));
}

#[cfg(test)]
#[path = "extract_tests.rs"]
mod tests;
