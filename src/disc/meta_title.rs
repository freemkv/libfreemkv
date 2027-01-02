//! The name of a Blu-ray from the XML files under `BDMV/META`.

use super::*;
use crate::keys::evidence::fatal_read_of;

// Title files tried per folder: one per language.
const MAX_META_FILES: usize = 32;
// Folders of META looked at, and title files read over all of them: room for three full
// folders, so the one with the name is reached in any order.
const MAX_META_FOLDERS: usize = 32;
const MAX_META_TRIES: usize = 3 * MAX_META_FILES;
// Most bytes of a disc-title XML file read, and characters of the title kept: a real file is a
// few KB, and 255 characters bounds a crafted name.
const MAX_META_BYTES: usize = 1024 * 1024;
const MAX_TITLE_CHARS: usize = 255;

impl Disc {
    /// The disc title from the XML files of every folder under `BDMV/META`: a `bdmt_*.xml`
    /// (Blu-ray Disc Meta Table) title, or a literal `<di:name>` in any other. In a folder
    /// English goes first, then the listed order. `None` when no file states a usable title.
    pub(super) fn read_meta_title(
        reader: &mut dyn SectorSource,
        udf_fs: &udf::UdfFs,
    ) -> Option<String> {
        let meta_dir = udf_fs.find_dir("/BDMV/META")?;
        let mut tries = MAX_META_TRIES;
        let folders = meta_dir.entries.iter().filter(|e| e.is_dir);
        for sub in folders.take(MAX_META_FOLDERS) {
            let dl_path = format!("/BDMV/META/{}", sub.name);
            if let Some(dl_dir) = udf_fs.find_dir(&dl_path) {
                let mut xml_files: Vec<_> = dl_dir
                    .entries
                    .iter()
                    .filter(|e| !e.is_dir && e.name.to_ascii_lowercase().ends_with(".xml"))
                    .collect();

                // English first, then the listed order.
                xml_files.sort_by_key(|e| !e.name.to_lowercase().contains("eng"));
                for entry in xml_files.into_iter().take(MAX_META_FILES.min(tries)) {
                    tries -= 1;
                    let path = format!("{}/{}", dl_path, entry.name);
                    let data = match udf_fs
                        .read_file_prefix(reader, &path, MAX_META_BYTES)
                        .map_err(Error::from)
                    {
                        Ok(data) => data,
                        // The scan's reads keep a Stop or a dead bus and end with it.
                        Err(e) if fatal_read_of(reader, &e) => return None,
                        Err(e) => {
                            // Only this file's name is lost; the volume id can stand in.
                            tracing::warn!(
                                target: "freemkv::scan",
                                phase = "meta_title",
                                error_code = e.code(),
                                "disc title file unreadable"
                            );
                            continue;
                        }
                    };
                    let xml = xml_text(&data);
                    // Other metadata may name a chapter or a scene: there only a literal `di:name`
                    // counts.
                    let stated = if crate::labels::is_bdmt_filename(&entry.name) {
                        Some(&*xml)
                    } else {
                        xml.find("<di:name>").and_then(|at| {
                            let len = xml[at..].find("</di:name>")? + "</di:name>".len();
                            Some(&xml[at..at + len])
                        })
                    };
                    // Control characters are dropped there: this text reaches terminals and
                    // file names.
                    if let Some(title) = stated.and_then(crate::labels::title_element) {
                        return Some(title.chars().take(MAX_TITLE_CHARS).collect());
                    }
                }
            }
        }
        None
    }
}

#[cfg(test)]
#[path = "meta_title_tests.rs"]
mod tests;
