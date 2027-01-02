use super::*;

#[test]
fn the_keydb_is_looked_for_next_to_the_exe_and_nowhere_else() {
    let exe = std::env::current_exe().unwrap();
    let path = exe.parent().unwrap().join("keydb.cfg");
    assert_eq!(default_keydb_path(), Some(path.clone()));

    let was_there = path.exists();
    if !was_there {
        assert_eq!(existing_keydb_path(), None);
        std::fs::write(&path, b"").unwrap();
    }
    let found = existing_keydb_path();
    if !was_there {
        std::fs::remove_file(&path).unwrap();
    }
    assert_eq!(found, Some(path));
}
