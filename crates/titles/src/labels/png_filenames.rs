//! Menu-graphic filename language hints.
//!
//! Some BD-J discs encode per-language menu artwork with the language in the
//! filename (e.g. `Feature_UHD01_Eng_Composite1.png`). The
//! `_UHD01_{LANG}_Composite` marker is authored deliberately, so the set of
//! `{LANG}` tokens found is the set of menu languages the disc ships.

use super::{ParseResult, StreamLabel, StreamLabelType, vocab};
use udf::{DirEntry, SectorRead, UdfFs};

pub fn detect(_reader: &mut dyn SectorRead, udf: &UdfFs) -> bool {
    udf.find_dir("/BDMV/JAR")
        .is_some_and(|dir| menu_images(&dir.entries).next().is_some())
}

pub fn parse(_reader: &mut dyn SectorRead, udf: &UdfFs) -> Option<ParseResult> {
    let labels = labels_from_folders(&udf.find_dir("/BDMV/JAR")?.entries);
    // Low: a language and nothing else. Any parser that reads the streams says more.
    (!labels.is_empty()).then(|| ParseResult::low(labels))
}

// Name and language of every menu image directly in one of the folders among `entries`.
fn menu_images(entries: &[DirEntry]) -> impl Iterator<Item = (&str, &'static str)> {
    let folders = entries.iter().filter(|e| e.is_dir);
    let files = folders.flat_map(|d| &d.entries).filter(|e| !e.is_dir);
    files.filter_map(|e| Some((e.name.as_str(), filename_lang(&e.name)?)))
}

// One audio label per menu language, numbered from 1 in the order of the file names.
fn labels_from_folders(entries: &[DirEntry]) -> Vec<StreamLabel> {
    let mut images: Vec<_> = menu_images(entries).collect();
    images.sort_unstable();
    let mut languages: Vec<&str> = Vec::new();
    for (_, language) in images {
        if !languages.contains(&language) {
            languages.push(language);
        }
    }
    (1..)
        .zip(languages)
        .map(|(slot, language)| StreamLabel::slot(StreamLabelType::Audio, slot, language))
        .collect()
}

// The ISO 639-2 code of a `{title}_UHD01_{LANG}_Composite` filename, in any case.
fn filename_lang(name: &str) -> Option<&'static str> {
    const MARKER: &str = "_uhd01_";
    let lower = name.to_ascii_lowercase();
    let start = lower.find(MARKER)? + MARKER.len();
    let (token, rest) = lower[start..].split_once('_')?;
    rest.starts_with("composite")
        .then(|| vocab::menu_lang(token))?
}

#[cfg(test)]
#[path = "png_filenames_tests.rs"]
mod tests;
