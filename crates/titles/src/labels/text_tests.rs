use super::*;

#[test]
fn a_string_is_a_whole_run_of_printable_ascii() {
    let all: Vec<u8> = PRINTABLE.collect();
    let all_text = std::str::from_utf8(&all).expect("ASCII");
    for (data, min_len, want) in [
        (&b"hello\0world\0"[..], 3, &["hello", "world"][..]),
        // Nothing ends the last one.
        (b"prefix\0tail", 3, &["prefix", "tail"]),
        (b"\0\0\0hello\0\0\0world\0\0", 3, &["hello", "world"]),
        (b"alpha\tbeta\ngamma", 3, &["alpha", "beta", "gamma"]),
        // The bytes beside the printable range.
        (b"abc\x1Fdefg\x7Fhij", 3, &["abc", "defg", "hij"]),
        (b"good\xC3\xA9more", 3, &["good", "more"]),
        (&all, 1, &[all_text]),
        (b"abc\0abcd\0abcde\0", 4, &["abcd", "abcde"]),
        (b"A\0B\0C", 1, &["A", "B", "C"]),
        (b"", 1, &[]),
    ] {
        assert_eq!(extract_ascii_strings(data, min_len), want, "{data:?}");
    }
}

#[test]
fn a_cut_string_list_is_logged() {
    for (count, logged) in [(MAX_STRINGS, 0), (MAX_STRINGS + 1, 1)] {
        let data = b"abcd\0".repeat(count);
        let (got, events) = crate::testlog::capture(|| extract_ascii_strings(&data, 4).len());
        assert_eq!(got, MAX_STRINGS);
        assert_eq!(events.len(), logged, "{events:?}");
        assert!(
            events.iter().all(|e| e.field("cap").is_some()),
            "{events:?}"
        );
    }
}
