//! Whether a disc is structurally AACS-encrypted, shared by identify and the scan.

use super::ContentFormat;
use crate::error::Result;
use crate::sector::SectorSource;
use crate::udf;

// THE ONE definition of "structurally AACS-encrypted", shared by identify and the full scan.
// Root `AACS/` or the HD DVD dir the key reads use; never `/BDMV/AACS`, which no key reader
// (nor libaacs) reads and no disc has.
pub(crate) fn aacs_dir_present(udf_fs: &crate::udf::UdfFs) -> bool {
    // A root folder of an HD DVD whose list is damaged may be the one that holds the keys; the
    // packs then tell a clear disc (`hddvd_content_scrambled`).
    let hidden = || {
        udf_fs.find_dir("/HVDVD_TS").is_some()
            && udf_fs.root.entries.iter().any(|e| {
                e.is_dir
                    && !["HVDVD_TS", "ADV_OBJ"]
                        .iter()
                        .any(|n| e.name.eq_ignore_ascii_case(n))
                    && udf_fs.cut_short(e).is_some()
            })
    };
    udf_fs.find_dir("/AACS").is_some()
        || crate::aacs::find_hddvd_aacs_dir(udf_fs).is_some()
        || hidden()
}

// [`aacs_dir_present`], or a damaged root list with ciphertext in the content: the list may hide
// the AACS folder. Only ciphertext counts; content that is clear or cannot be read does not.
pub(super) fn aacs_present(
    reader: &mut dyn SectorSource,
    udf_fs: &udf::UdfFs,
    halt: Option<&crate::halt::Halt>,
) -> Result<bool> {
    if aacs_dir_present(udf_fs) {
        return Ok(true);
    }
    if udf_fs.cut_short(&udf_fs.root).is_none() {
        return Ok(false);
    }
    let hidden = aacs_hidden_content(reader, udf_fs, halt)?;
    if hidden {
        tracing::warn!(
            target: "freemkv::scan",
            "the root folder's list is damaged and lists no AACS folder, but the content is encrypted"
        );
    }
    Ok(hidden)
}

// Content files sampled for ciphertext, largest first, and the shortest run worth sampling.
const HIDDEN_AACS_FILES: usize = 3;
const HIDDEN_AACS_MIN_SECTORS: u32 = 45;

// Whether ciphertext is found in the largest content files.
pub(super) fn aacs_hidden_content(
    reader: &mut dyn SectorSource,
    udf_fs: &udf::UdfFs,
    halt: Option<&crate::halt::Halt>,
) -> Result<bool> {
    let bd = udf_fs.find_dir("/BDMV/STREAM");
    let (dir, format, exts): (_, _, &[&str]) = match (bd, udf_fs.find_dir("/HVDVD_TS")) {
        (Some(dir), _) => (dir, ContentFormat::BdTs, &[".m2ts", ".fmts"]),
        (None, Some(dir)) => (dir, ContentFormat::MpegPs, &[".evo"]),
        (None, None) => return Ok(false),
    };
    let content = |e: &&udf::DirEntry| {
        let name = e.name.to_ascii_lowercase();
        !e.is_dir && exts.iter().any(|x| name.ends_with(x))
    };
    let mut files: Vec<&udf::DirEntry> = dir.entries.iter().filter(content).collect();
    files.sort_by_key(|e| std::cmp::Reverse(e.size));
    for file in files.into_iter().take(HIDDEN_AACS_FILES) {
        let extents = match udf_fs.extents_abs_at(reader, file.meta_lba) {
            Ok(extents) => extents,
            Err(e) if crate::keys::evidence::fatal_read_of(reader, &e) => return Err(e),
            Err(_) => continue,
        };
        // The longest recorded run, cut to the file's 3-sector unit grid for a BD.
        let (mut off, mut run) = (0u64, (0u32, 0u32));
        for e in &extents {
            let sectors = e.len.div_ceil(2048);
            let skip = match format {
                ContentFormat::BdTs => ((3 - off % 3) % 3) as u32,
                _ => 0,
            };
            off += u64::from(sectors);
            if !e.recorded {
                continue;
            }
            let (Some(lba), Some(n)) = (e.lba.checked_add(skip), sectors.checked_sub(skip)) else {
                continue;
            };
            if n > run.1 {
                run = (lba, n);
            }
        }
        if run.1 >= HIDDEN_AACS_MIN_SECTORS
            && crate::session::judge_run(reader, run, format, halt)? == Some(true)
        {
            return Ok(true);
        }
    }
    Ok(false)
}
