use super::*;
use crate::crypto::aes_g;
use crate::test_util::{audio_pack, cpi, hl_pack, nav_pack, pack_header, pad_to_pack, video_pack};

const KT: [u8; 16] = [0x42; 16];

fn content_key(title_key: &[u8; 16], pack: &[u8], cpi: &Cpi) -> [u8; 16] {
    super::content_key(&new_cipher_for(title_key), pack, cpi)
}

fn decrypt_pack(pack: &mut [u8], title_key: &[u8; 16], cpi: &Cpi) {
    PackCipher::new(title_key).decrypt(pack, cpi);
}

#[test]
fn nav_pack_yields_its_cpi_and_fields() {
    let c = cpi(17, 9);
    assert_eq!(classify(&nav_pack(&c)), PackKind::Nav(Some(c)));
    assert_eq!(c.key_vf(), 0b10);
    assert_eq!(c.title_key_ptr(), 17);
}

#[test]
fn content_key_is_aes_g_of_dtk_and_cpi_lsb96() {
    let c = cpi(1, 0x0102_0304);
    let pack = audio_pack(3);
    let mut d = [0u8; 16];
    d[..4].copy_from_slice(&pack[84..88]);
    d[4..].copy_from_slice(&c.0[4..16]);
    assert_eq!(content_key(&KT, &pack, &c), aes_g(&KT, &d));
    // CPI msb bytes (KMI) are not key input; Dtk and CH_PTR are.
    let mut other = c;
    other.0[3] ^= 0xFF;
    assert_eq!(content_key(&KT, &pack, &other), aes_g(&KT, &d));
    assert_ne!(content_key(&KT, &pack, &cpi(1, 5)), aes_g(&KT, &d));
}

#[test]
fn encrypt_keeps_the_clear_head_and_decrypt_restores_the_pack() {
    let c = cpi(3, 77);
    let plain = audio_pack(5);
    let mut p = plain.clone();
    encrypt_pack(&mut p, &KT, &c);
    assert_eq!(classify(&p), PackKind::Scrambled);
    assert_eq!(p[..20], plain[..20]);
    assert_eq!(p[21..CLEAR_LEN], plain[21..CLEAR_LEN]);
    assert_ne!(p[CLEAR_LEN..], plain[CLEAR_LEN..]);
    assert_eq!(p[..4], PACK_START, "an encrypted pack keeps its start code");
    decrypt_pack(&mut p, &KT, &c);
    assert_eq!(p, plain);
    assert_eq!(classify(&p), PackKind::Clear);
}

#[test]
fn payload_check_judges_only_bytes_past_the_clear_head() {
    assert_eq!(payload_check(&audio_pack(9)), Some(true));
    assert_eq!(payload_check(&video_pack(9)), None);
    let mut bad = audio_pack(9);
    bad[400] ^= 1;
    assert_eq!(payload_check(&bad), Some(false));
    let mut bad_pad = audio_pack(9);
    bad_pad[1800] = 0x47;
    assert_eq!(payload_check(&bad_pad), Some(false));
}

#[test]
fn scrambling_is_read_per_pack_from_the_pes_header() {
    let mut v = video_pack(1);
    assert_eq!(classify(&v), PackKind::Clear);
    v[20] |= 0x10;
    assert_eq!(classify(&v), PackKind::Scrambled);
    // A system header's byte 20 is rate_bound, never a scrambling flag.
    let mut nav = nav_pack(&cpi(1, 1));
    nav[20] = 0xB2;
    assert!(matches!(classify(&nav), PackKind::Nav(_)));
}

#[test]
fn highlight_packs_need_a_key_only_under_a_valid_key_pointer() {
    let hl = hl_pack();
    assert_eq!(classify(&hl), PackKind::Highlight);
    assert!(needs_key(classify(&hl), Some(&cpi(1, 1))));
    let mut none = cpi(1, 1);
    none.0[0] = 0;
    assert!(!needs_key(classify(&hl), Some(&none)));
    assert!(!needs_key(classify(&hl), None));
}

// A private_stream_1 PES at `q` whose header data is `h` bytes, an AC-3 sub-stream `sub`
// pointing `ptr` bytes on, and `sync` where the pointer lands. Returns the pack.
fn ac3_pes_pack(q: usize, h: u8, sub: u8, ptr: u16, sync: [u8; 2]) -> Vec<u8> {
    let mut p = vec![0u8; PACK_LEN];
    p[q + 6] = 0x80;
    p[q + 8] = h;
    let hd = q + 9 + usize::from(h);
    p[hd] = sub;
    p[hd + 2..hd + 4].copy_from_slice(&ptr.to_be_bytes());
    let at = hd + 3 + usize::from(ptr);
    p[at..at + 2].copy_from_slice(&sync);
    p
}

#[test]
fn ac3_sync_is_checked_where_the_pointer_lands() {
    let ok = ac3_pes_pack(120, 0, 0x80, 10, [0x0B, 0x77]);
    assert_eq!(ac3_sync_check(&ok, 120, 200), Some(true));
    let bad = ac3_pes_pack(120, 0, 0x80, 10, [0x0B, 0x78]);
    assert_eq!(ac3_sync_check(&bad, 120, 200), Some(false));
    // The header data length moves the sub-stream header.
    let long = ac3_pes_pack(120, 5, 0x80, 10, [0x0B, 0x77]);
    assert_eq!(ac3_sync_check(&long, 120, 200), Some(true));
    // The sync word must lie inside the PES packet: its end is q + 6 + len.
    assert_eq!(
        ac3_sync_check(&ok, 120, 18),
        Some(true),
        "ends exactly after the sync"
    );
    assert_eq!(ac3_sync_check(&ok, 120, 17), None, "one byte short");
}

#[test]
fn ac3_sync_is_not_checked_without_a_usable_pointer() {
    let ok = ac3_pes_pack(120, 0, 0x80, 10, [0x0B, 0x77]);
    // No PES optional header.
    let mut no_flags = ok.clone();
    no_flags[126] = 0x00;
    assert_eq!(ac3_sync_check(&no_flags, 120, 200), None);
    // Pointer zero: no access unit starts in this packet.
    let mut zero = ac3_pes_pack(120, 0, 0x80, 10, [0x0B, 0x77]);
    zero[131] = 0;
    zero[132] = 0;
    assert_eq!(ac3_sync_check(&zero, 120, 200), None);
    // Sub-stream ids: 0x80-0x87 and 0xC0-0xC7 only.
    for (sub, want) in [
        (0x87, true),
        (0xC0, true),
        (0xC7, true),
        (0x88, false),
        (0xBF, false),
        (0xC8, false),
        (0x7F, false),
    ] {
        let p = ac3_pes_pack(120, 0, sub, 10, [0x0B, 0x77]);
        assert_eq!(
            ac3_sync_check(&p, 120, 200).is_some(),
            want,
            "sub-stream {sub:#x}"
        );
    }
    // The sync word may not sit inside the always-clear first 128 bytes.
    let at_clear = ac3_pes_pack(100, 0, 0x80, 16, [0x0B, 0x77]);
    assert_eq!(
        ac3_sync_check(&at_clear, 100, 200),
        Some(true),
        "first byte past the clear part"
    );
    let inside = ac3_pes_pack(100, 0, 0x80, 15, [0x0B, 0x77]);
    assert_eq!(ac3_sync_check(&inside, 100, 200), None);
}

#[test]
fn a_nav_packs_cpi_must_fit_its_gci_packet() {
    let pack = vec![0u8; PACK_LEN];
    assert!(nav_cpi(&pack, 0).is_none());
    // A GCI-sized private_stream_2 packet.
    let gci = |len: u16| {
        let mut p = vec![0u8; PACK_LEN];
        p[..4].copy_from_slice(&[0, 0, 1, PRIVATE_STREAM_2]);
        p[4..6].copy_from_slice(&len.to_be_bytes());
        p[6] = GCI_SUB_STREAM_ID;
        for (i, b) in p[7 + CPI_IN_GCI..7 + CPI_IN_GCI + 16]
            .iter_mut()
            .enumerate()
        {
            *b = 0x10 + i as u8;
        }
        p
    };
    let want = (1 + CPI_IN_GCI + 16) as u16;
    let cpi = nav_cpi(&gci(want), 0).expect("a whole GCI carries a CPI");
    assert_eq!(cpi.0[0], 0x10);
    assert_eq!(cpi.0[15], 0x1F);
    assert!(
        nav_cpi(&gci(want - 1), 0).is_none(),
        "GCI too short for the CPI"
    );
    // Packets before the GCI are walked past.
    let mut p = gci(want);
    let mut walked = vec![0u8; PACK_LEN];
    walked[..4].copy_from_slice(&[0, 0, 1, 0xBB]);
    walked[4..6].copy_from_slice(&10u16.to_be_bytes());
    walked[16..16 + 7 + CPI_IN_GCI + 16].copy_from_slice(&p[..7 + CPI_IN_GCI + 16]);
    p = walked;
    assert!(nav_cpi(&p, 0).is_some());
}

/// per spec; do not change without a spec citation — KS-30: the boundary is the fixed 128th
/// byte, not the end of the PES header.
#[test]
fn hddvd_clear_head_is_128_bytes() {
    use crate::spec::keys::{KS_30_HDDVD_PACK_ENCRYPTION, KS_31_HDDVD_CPI_EVIDENCE};
    assert!(
        KS_30_HDDVD_PACK_ENCRYPTION
            .text
            .contains("the first 128 bytes are called the Unencrypted Portion")
    );
    assert_eq!(
        KS_31_HDDVD_CPI_EVIDENCE.kind,
        crate::spec::QuoteKind::Evidence
    );
    let plain = audio_pack(5);
    let mut p = plain.clone();
    encrypt_pack(&mut p, &KT, &cpi(1, 0));
    // Byte 20 carries the scrambling flag the encryption sets.
    assert_eq!(p[21..128], plain[21..128]);
    assert_ne!(p[128..144], plain[128..144]);
}

#[test]
fn a_packet_without_a_pes_header_is_not_scrambled() {
    for sid in [0xF0, 0xF1, 0xF2, 0xF8, 0xFF] {
        let mut v = pack_header();
        v.extend_from_slice(&[0, 0, 1, sid, 0, 10, 0x90, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(classify(&pad_to_pack(v)), PackKind::Clear, "sid {sid:#x}");
    }
}

#[test]
fn a_container_opens_with_its_title_key() {
    let key = [0x3C; 16];
    for len in [0, 1, 7, 8, 500] {
        let data: Vec<u8> = (0..len).map(|i| i as u8 ^ 0x5A).collect();
        let plain = crate::test_util::container(0x11, 3, &data);
        let header = file_header(&plain).expect("header");
        assert_eq!((header.title_key_ptr, header.len), (3, len));
        let mut file = plain.clone();
        // What follows the container is none of it.
        file.extend([0xEE; 40]);
        encrypt_file(&mut file, &key);
        assert_ne!(file[11..27], plain[11..27]);
        // Encrypted from byte 11 on, but for the last block when it is not whole.
        let clear = (FILE_DATA + len - 11) % 16;
        assert_eq!(
            file[plain.len() - clear..][..clear],
            plain[plain.len() - clear..]
        );
        assert!(PackCipher::new(&key).decrypt_file(&mut file));
        assert!(file[..plain.len()] == plain[..] && file[plain.len()..] == [0xEE; 40]);
    }
}

#[test]
fn what_is_no_encrypted_container_is_left_alone() {
    let container = crate::test_util::container;
    let whole = container(0x01, 1, &[7; 64]);
    let clear = container(0x00, 1, &[7; 64]);
    let mut other = whole.clone();
    other[0] = b'B';
    for file in [
        &whole[..whole.len() - 1],
        &clear,
        &other,
        &whole[..282],
        &[],
    ] {
        assert_eq!(file_header(file), None);
        let mut same = file.to_vec();
        assert!(!PackCipher::new(&[1; 16]).decrypt_file(&mut same));
        assert!(same == file);
    }
}

#[test]
fn a_playlist_decrypts_each_pack_with_the_key_of_its_evobu() {
    let keys = [(1, [0x11; 16]), (2, [0x22; 16])];
    let mut playlist = Playlist::new(&keys);
    for (n, key) in keys {
        let lead = cpi(n as u16, 7);
        let mut nav = nav_pack(&lead);
        let same = nav.clone();
        assert!(playlist.decrypt(&mut nav) && nav == same);
        for plain in [video_pack(3), audio_pack(5), hl_pack()] {
            let mut pack = plain.clone();
            encrypt_pack(&mut pack, &key, &lead);
            assert!(playlist.decrypt(&mut pack) && pack == plain);
        }
    }
}

#[test]
fn a_playlist_leaves_alone_what_it_has_no_key_for() {
    let mut playlist = Playlist::new(&[(1, [0x11; 16])]);
    let mut sealed = video_pack(3);
    encrypt_pack(&mut sealed, &[0x33; 16], &cpi(3, 7));
    let mut file = crate::test_util::container(0x11, 3, &[7; 64]);
    encrypt_file(&mut file, &[0x33; 16]);
    let same = (sealed.clone(), file.clone());
    // No NV_PCK yet, then one that names a key that is not there.
    assert!(!playlist.decrypt(&mut sealed));
    assert!(playlist.decrypt(&mut nav_pack(&cpi(3, 7))));
    assert!(!playlist.decrypt(&mut sealed));
    assert!(!playlist.decrypt_file(&mut file));
    assert!((sealed, file) == same);
    assert!(!playlist.decrypt(&mut [0; PACK_LEN]));
}
