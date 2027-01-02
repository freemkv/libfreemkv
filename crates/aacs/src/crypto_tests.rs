use super::*;

// s0 transcribed independently from `[C]` §3.2.2, not read from AESG3_SEED, so this can't
// assert the production constant against itself.
const S0: [u8; 16] = [
    0x7B, 0x10, 0x3C, 0x5D, 0xCB, 0x08, 0xC4, 0xE5, 0x1A, 0x27, 0xB0, 0x17, 0x99, 0x05, 0x3B, 0xD9,
];

/// An arbitrary non-degenerate key. Nothing about it is secret or special;
/// the AES-G3 relation holds for every key, and a constant-returning body
/// cannot satisfy it for any.
const K: [u8; 16] = [
    0x0F, 0x1E, 0x2D, 0x3C, 0x4B, 0x5A, 0x69, 0x78, 0x87, 0x96, 0xA5, 0xB4, 0xC3, 0xD2, 0xE1, 0xF0,
];

// aesg3 is the SD-tree node function; a wrong `^` or a constant body would derive a
// plausible-but-wrong Processing Key. Pinned via the spec relation.
#[test]
fn aesg3_inverts_to_the_spec_seed_under_aes_encrypt() {
    for inc in 0u8..=2 {
        let mut seed = S0;
        seed[15] = seed[15].wrapping_add(inc);

        let out = aesg3(&K, inc);

        // out == AES-128D(K, seed) XOR seed, so out XOR seed is the raw
        // decryption and re-encrypting it must land back on the seed.
        let mut pre = [0u8; 16];
        for i in 0..16 {
            pre[i] = out[i] ^ seed[i];
        }
        assert_eq!(
            aes_ecb_encrypt(&K, &pre),
            seed,
            "AES-G3 inc={inc} must satisfy out = AES-128D(k, s0+inc) XOR (s0+inc)"
        );
    }
}

// The Triple Generator's three outputs are one node's two children plus its Processing Key;
// if `inc` were ignored a descent would revisit its own parent.
#[test]
fn aesg3_yields_three_distinct_subkeys_for_the_three_increments() {
    let left = aesg3(&K, 0);
    let pk = aesg3(&K, 1);
    let right = aesg3(&K, 2);
    assert_ne!(left, pk, "left child and Processing Key must differ");
    assert_ne!(pk, right, "Processing Key and right child must differ");
    assert_ne!(left, right, "left and right children must differ");
}

/// Distinct parent keys must yield distinct subkeys — the tree would
/// collapse otherwise.
#[test]
fn aesg3_separates_distinct_parent_keys() {
    let mut other = K;
    other[0] ^= 0x01;
    assert_ne!(aesg3(&K, 1), aesg3(&other, 1));
}

// The batched CBC decrypt inverts the (block-at-a-time) CBC encrypt at every
// batch-boundary shape: one block, exactly one batch, a batch plus one, and a
// whole de-bussed sector body.
#[test]
fn batched_cbc_decrypt_inverts_cbc_encrypt_across_batch_boundaries() {
    for blocks in [1usize, 31, 32, 33, 64, 383] {
        let plain: Vec<u8> = (0..blocks * 16).map(|i| (i * 7 + 3) as u8).collect();
        let mut data = plain.clone();
        aes_cbc_encrypt(&K, &mut data);
        assert_ne!(data, plain);
        aes_cbc_decrypt(&K, &mut data);
        assert_eq!(data, plain, "{blocks} blocks must round-trip");
    }
}

// The out-of-place batch decrypt matches a block-at-a-time CBC decrypt, and leaves a
// trailing partial block untouched (the decrypt-only schedule and `Aes128` agree).
#[test]
fn batched_cbc_decrypt_matches_block_at_a_time_and_skips_a_partial_tail() {
    for len in [16usize, 16 * 32 + 5, 16 * 65, 6128] {
        let data: Vec<u8> = (0..len).map(|i| (i * 13 + 1) as u8).collect();
        let cipher = Aes128::new(&K.into());
        let mut want = data.clone();
        let mut prev = AACS_IV;
        for c in want.as_chunks_mut::<16>().0 {
            let ct: [u8; 16] = *c;
            let mut b: Array<u8, _> = ct.into();
            cipher.decrypt_block(&mut b);
            c.iter_mut()
                .zip(b.iter().zip(prev))
                .for_each(|(d, (x, v))| *d = x ^ v);
            prev = ct;
        }
        let mut got = data.clone();
        cbc_decrypt_blocks(&new_decrypt_cipher(&K), &mut got);
        assert_eq!(got, want, "{len} bytes");
        let mut also = data.clone();
        cbc_decrypt_blocks(&cipher, &mut also);
        assert_eq!(also, want, "{len} bytes under Aes128");
    }
}

// The four examples of RFC 4493, section 4.
#[test]
fn cmac_gives_the_values_of_its_standard() {
    let hex = |text: &str| {
        let digits = text.as_bytes().chunks(2);
        let byte = |d| u8::from_str_radix(std::str::from_utf8(d).expect("hex"), 16);
        digits.map(|d| byte(d).expect("hex")).collect::<Vec<u8>>()
    };
    let key: [u8; 16] = hex("2b7e151628aed2a6abf7158809cf4f3c")
        .try_into()
        .expect("key");
    let message = hex(
        "6bc1bee22e409f96e93d7e117393172aae2d8a571e03ac9c9eb76fac45af8e51\
         30c81c46a35ce411e5fbc1191a0a52eff69f2445df4f9b17ad2b417be66c3710",
    );
    for (len, mac) in [
        (0, "bb1d6929e95937287fa37d129b756746"),
        (16, "070a16b46b4d4144f79bdd9dd04a287c"),
        (40, "dfa66747de9ae63030ca32611497c827"),
        (64, "51f0bebf7e3b9d92fc49741779363cfe"),
    ] {
        assert_eq!(cmac(&key, &message[..len])[..], hex(mac), "{len}");
    }
}

/// AES-128-ECB decrypt against the FIPS-197 Appendix B / NIST known-answer
/// test vector: decrypting the published ciphertext with the published key
/// must recover the published plaintext.
#[test]
fn aes_ecb_decrypt_matches_fips197_test_vector() {
    let key: [u8; 16] = [
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E,
        0x0F,
    ];
    let ciphertext: [u8; 16] = [
        0x69, 0xC4, 0xE0, 0xD8, 0x6A, 0x7B, 0x04, 0x30, 0xD8, 0xCD, 0xB7, 0x80, 0x70, 0xB4, 0xC5,
        0x5A,
    ];
    let expected_plaintext: [u8; 16] = [
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE,
        0xFF,
    ];
    let out = aes_ecb_decrypt(&key, &ciphertext);
    assert_eq!(out, expected_plaintext);
}

/// Decrypting a different ciphertext under the same key must not produce
/// the same plaintext — pins that the function actually decrypts the
/// given block rather than returning a constant.
#[test]
fn aes_ecb_decrypt_varies_with_input() {
    let key = [0u8; 16];
    let a = aes_ecb_decrypt(&key, &[0u8; 16]);
    let b = aes_ecb_decrypt(&key, &[1u8; 16]);
    assert_ne!(a, b);
}
