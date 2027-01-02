//! Containers as tables 4-10 to 4-14 of `[HD]` have them.

use super::*;
use crate::crypto::aes_cbc_encrypt;
use crate::test_util::encapsulated;

const KEY: [u8; 16] = [0x3C; 16];

fn head(file: &[u8]) -> &[u8; HEAD_LEN] {
    file.first_chunk().expect("a head")
}

// The parts of `file` decrypted in blocks of `step` bytes.
fn decrypt(file: &[u8], step: usize) -> Vec<u8> {
    let key = PackCipher::new(&KEY);
    let container = Container::parse(file).expect("a container");
    let mut out = file.to_vec();
    out[..HEAD_LEN].copy_from_slice(&decrypted_head(&key, head(file)).expect("the key"));
    let end = START_LEN + container.encrypted_len() as usize;
    for at in (HEAD_LEN..end).step_by(step) {
        let before = file[at - 16..].first_chunk().expect("a block");
        key.decrypt_after(before, &mut out[at..end.min(at + step)]);
    }
    out
}

#[test]
fn the_data_comes_out_whatever_it_is_cut_into() {
    for len in [0, 1, 15, 16, 17, 500, 4096] {
        let data: Vec<u8> = (0..len).map(|i| i as u8 ^ 0x5A).collect();
        for kind in [0x01, 0x11] {
            let file = encapsulated(kind, 3, b"MENU.XAS.AACS", &data, &KEY);
            let want = encapsulated(0x21, 3, b"MENU.XAS", &data, &KEY);
            for step in [16, 48, 4096] {
                let out = decrypt(&file, step);
                assert!(
                    out[..want.len()] == want,
                    "{kind:#x}, {len} bytes by {step}"
                );
                // The hash pointers stay.
                assert!(out[want.len()..] == file[want.len()..] && out.len() == file.len());
            }
        }
    }
}

// What was made clear says so, and nothing decrypts it again.
#[test]
fn a_decrypted_container_is_not_encrypted() {
    let file = encapsulated(0x01, 3, b"A.JPG.AACS", &[7; 100], &KEY);
    let clear = decrypt(&file, 4096);
    let container = Container::parse(&clear).expect("a container");
    assert_eq!(container.protection, Protection::None);
    assert!(!container.is_encrypted() && container.size() == clear.len() as u64);
    let key = PackCipher::new(&KEY);
    assert_eq!(decrypted_head(&key, head(&clear)), None);
    assert!(!key.decrypt_file(&mut clear.clone()));
}

#[test]
fn only_the_right_key_gives_the_name() {
    let file = encapsulated(0x01, 3, b"A.JPG.AACS", &[7; 100], &KEY);
    assert!(decrypted_head(&PackCipher::new(&KEY), head(&file)).is_some());
    assert_eq!(
        decrypted_head(&PackCipher::new(&[9; 16]), head(&file)),
        None
    );
    // A name of another form was not written by this book.
    for name in [&b"A.JPG"[..], b".AACS", b"", b"A.AACS\0B"] {
        let file = encapsulated(0x01, 3, name, &[7; 100], &KEY);
        let head = decrypted_head(&PackCipher::new(&KEY), head(&file));
        assert_eq!(head, None, "{name:?}");
    }
}

#[test]
fn each_container_has_its_size_and_its_key() {
    let of = |kind, len| {
        let file = encapsulated(kind, 64, b"A.AACS", &vec![7; len], &KEY);
        let container = Container::parse(&file).expect("a container");
        assert_eq!(container.size(), file.len() as u64, "{kind:#x}");
        assert_eq!((container.title_key_ptr, container.len), (64, len as u32));
    };
    for kind in [0x01, 0x11, 0x02, 0x12, 0x21] {
        for len in [0, 240, 241, 5000] {
            of(kind, len);
        }
    }
}

// Table 4-10: byte 5 is reserved and byte 6 the pointer.
#[test]
fn the_reserved_byte_is_no_part_of_the_key_number() {
    let mut file = encapsulated(0x01, 3, b"A.JPG.AACS", &[7; 100], &KEY);
    file[5] = 1;
    let container = Container::parse(&file).expect("one");
    assert_eq!((container.title_key_ptr, container.reserved), (3, 1));
    assert_eq!(
        crate::hddvd::file_header(&file).expect("one").title_key_ptr,
        3
    );
}

#[test]
fn anything_else_is_no_container() {
    let file = encapsulated(0x01, 3, b"A.JPG.AACS", &[7; 100], &KEY);
    let with = |at: usize, byte| {
        let mut file = file.clone();
        file[at] = byte;
        file
    };
    for other in [
        with(0, b'B'),
        with(4, 0),
        with(4, 0x22),
        with(6, 0),
        with(6, 65),
    ] {
        assert_eq!(Container::parse(&other), None);
    }
    assert_eq!(Container::parse(&file[..START_LEN - 1]), None);
}

#[test]
fn blocks_chain_from_the_one_before() {
    let plain: Vec<u8> = (0..64).collect();
    let mut file = plain.clone();
    aes_cbc_encrypt(&KEY, &mut file);
    let before = *file.first_chunk().expect("a block");
    PackCipher::new(&KEY).decrypt_after(&before, &mut file[16..]);
    assert_eq!(file[16..], plain[16..]);
    PackCipher::new(&KEY).decrypt_after(&before, &mut []);
}
