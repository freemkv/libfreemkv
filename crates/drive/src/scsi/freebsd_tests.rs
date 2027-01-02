use super::*;

#[test]
fn a_node_that_is_not_there_is_not_found() {
    for path in ["/dev/pass9999", "/dev/cd9999", "cd9999", "/dev/null", "/"] {
        let error = open(Path::new(path), &Halt::new()).err();
        assert!(
            matches!(error, Some(Error::DeviceNotFound { .. })),
            "{path}: {error:?}"
        );
        let error = presence_probe(Path::new(path)).err();
        assert!(
            matches!(error, Some(Error::DeviceNotFound { .. })),
            "{path}: {error:?}"
        );
    }
}

#[test]
fn every_name_of_a_drive_is_looked_up() {
    assert_eq!(names_of("cd3"), ["cd3", "/dev/cd3"]);
    assert_eq!(names_of("/dev/pass1"), ["/dev/pass1", "/dev/pass1"]);
}
