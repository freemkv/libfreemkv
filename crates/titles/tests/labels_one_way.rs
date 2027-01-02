//! What follows from a standard does not depend on what publishers put in their own files.

use std::path::Path;

/// `labels` uses the rest of the crate, never the other way round: outside it, no code but the line
/// that declares the module has the word.
#[test]
fn nothing_outside_labels_names_it() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut read = 0;
    let mut dirs = vec![src.clone()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).expect("a source folder") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                if path != src.join("labels") {
                    dirs.push(path);
                }
                continue;
            }
            read += 1;
            let text = std::fs::read_to_string(&path).expect("a source file");
            for (n, line) in text.lines().enumerate() {
                let code = line.split("//").next().unwrap_or_default();
                let mut words = code.split(|c: char| !c.is_alphanumeric() && c != '_');
                let named = words.any(|w| w == "labels") && code != "pub mod labels;";
                assert!(!named, "{}:{}: {line}", path.display(), n + 1);
            }
        }
    }
    assert!(read > 20, "only {read} files were read");
}
