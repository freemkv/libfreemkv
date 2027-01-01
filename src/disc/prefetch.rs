//! Which files a live scan parses, and how much of each its metadata prefetch loads.

/// How many bytes of the file at `path` the live scan's metadata prefetch loads: `None`
/// for a file [`scan_parses`] leaves out, the header for a BD `/BDMV/CLIPINF` file (the
/// scan reads only its packet count, never the EP map), else the whole file.
pub(crate) fn scan_prefetch_bytes(bd: bool, path: &str) -> Option<u64> {
    if !scan_parses(bd, path) {
        return None;
    }
    let clpi = bd
        && path.len() > "/BDMV/CLIPINF/".len()
        && path.as_bytes()[.."/BDMV/CLIPINF/".len()].eq_ignore_ascii_case(b"/BDMV/CLIPINF/");
    Some(if clpi {
        crate::clpi::HEADER_BYTES as u64
    } else {
        crate::udf::WHOLE_FILE
    })
}

/// Whether a live scan parses the file at `path` (absolute, any case), so the metadata
/// prefetch bulk-loads it. On a BD tree only what the scan reads: the nav and clip files,
/// BD-J objects, jar archives and the config files the labels read beside them, META XML,
/// and the AACS files the capture reads first. Not /BDMV/BACKUP, BD-J image assets,
/// /AACS/DUPLICATE or the other AACS files: a fallback read of one still works, unprefetched.
/// On any other tree: a DVD's IFO and BUP files, an HD DVD's VTI, playlists and AACS key
/// files, and the AACS files above.
pub(crate) fn scan_parses(bd: bool, path: &str) -> bool {
    let p = path.to_ascii_uppercase();
    let aacs = [
        crate::aacs::PATH_UNIT_KEY_RO,
        crate::aacs::PATH_UNIT_KEY_RO_DECRYPTED,
        crate::aacs::PATH_CONTENT_CERT,
        crate::aacs::PATH_CONTENT_CERT_ALT,
        crate::aacs::PATH_MKB_RO,
    ]
    .iter()
    .any(|f| f.eq_ignore_ascii_case(path));
    let in_dir = |dir: &str| {
        p.strip_prefix(dir)
            .and_then(|rest| rest.strip_prefix('/'))
            .filter(|name| !name.contains('/'))
    };
    if !bd {
        if let Some(name) = in_dir("/VIDEO_TS") {
            return name.ends_with(".IFO") || name.ends_with(".BUP");
        }
        if let Some(name) = in_dir("/HVDVD_TS") {
            return name.ends_with(".VTI");
        }
        if let Some(name) = in_dir("/ADV_OBJ") {
            return name.starts_with("VPLST") && name.ends_with(".XPL");
        }
        // An HD DVD's AACS folder is any root folder (`aacs::find_hddvd_aacs_dir`).
        let in_root_dir = p.strip_prefix('/').and_then(|r| r.split_once('/'));
        return aacs
            || in_root_dir.is_some_and(|(_, name)| {
                matches!(name, "MKBROM.AACS" | "CONTENT_CERT.AACS")
                    || (name.starts_with("VTKF") && name.ends_with(".AACS"))
            });
    }
    if let Some(name) = in_dir("/BDMV") {
        return matches!(name, "INDEX.BDMV" | "MOVIEOBJECT.BDMV");
    }
    if ["/BDMV/PLAYLIST", "/BDMV/CLIPINF", "/BDMV/BDJO"]
        .iter()
        .any(|d| in_dir(d).is_some())
    {
        return true;
    }
    if p.starts_with("/BDMV/META/") {
        return p.ends_with(".XML");
    }
    if let Some(name) = in_dir("/BDMV/JAR") {
        return name.ends_with(".JAR");
    }
    if let Some(rest) = p.strip_prefix("/BDMV/JAR/") {
        // A jar subdirectory's own files: only those a label reads.
        return rest.split_once('/').is_some_and(|(_, name)| {
            !name.contains('/')
                && crate::labels::JAR_DIR_FILES
                    .iter()
                    .any(|f| f.eq_ignore_ascii_case(name))
        });
    }
    aacs
}
