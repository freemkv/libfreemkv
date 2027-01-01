use super::*;
use crate::aacs::content::ALIGNED_UNIT_LEN;
use crate::consts::BD_SOURCE_PACKET_BYTES;
use crate::decrypt::{AacsKeyMap, DecryptKeys};
use crate::sector::{DecryptingSectorSource, Keying, SectorSource};
use crate::test_util::MemSource;

const KEY: [u8; 16] = [0x3C; 16];

// `units` clear BD-TS units flagged encrypted (CPI 11), varied by index.
fn plain_units(units: usize) -> Vec<u8> {
    let mut v: Vec<u8> = (0..units * ALIGNED_UNIT_LEN)
        .map(|i| (i % 251) as u8 | 1)
        .collect();
    for p in v.chunks_mut(BD_SOURCE_PACKET_BYTES) {
        p[0] |= 0xC0;
        p[4] = 0x47;
    }
    v
}

fn encrypted(plain: &[u8]) -> Vec<u8> {
    let mut v = plain.to_vec();
    for u in v.chunks_mut(ALIGNED_UNIT_LEN) {
        assert!(crate::aacs::content::encrypt_unit(u, &KEY));
    }
    v
}

// What a decrypt leaves: the plaintext with every packet's CPI cleared (KS-5).
fn cleared(plain: &[u8]) -> Vec<u8> {
    let mut v = plain.to_vec();
    for p in v.chunks_mut(BD_SOURCE_PACKET_BYTES) {
        p[0] &= 0x3F;
    }
    v
}

fn reader(image: Vec<u8>, map: AacsKeyMap) -> DecryptingSectorSource<MemSource> {
    let keys = DecryptKeys::Aacs {
        unit_keys: vec![(0, KEY)],
        format: crate::disc::ContentFormat::BdTs,
    };
    let keying = Keying::ring(keys, Arc::new(map), None);
    let mut r = DecryptingSectorSource::new(MemSource::new(image), keying);
    r.set_unit_base(0);
    r
}

// A blank count reaches the reader's tally and, when observed, the run's stats and events.
#[test]
fn blanked_units_count_into_the_tally_and_the_run() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let rec = seen.clone();
    let ctx =
        crate::ctx::Ctx::default().with_events(Arc::new(move |e: &crate::event::Event<'_>| {
            if let crate::event::Event::UnitBlanked { lba, units } = *e {
                rec.lock().unwrap().push((lba, units));
            }
        }));
    let t = Tally {
        blanked: Blanked::default(),
        ctx: Some(ctx.clone()),
    };
    t.add(30, 0);
    t.add(30, 6);
    assert_eq!(t.blanked.units(), 2);
    assert_eq!(ctx.stats.snapshot().units_blanked, 2);
    assert_eq!(
        *seen.lock().unwrap(),
        vec![(30, 2)],
        "no event for zero units"
    );
}

// A decrypting reader over another one sees plaintext.
#[test]
fn a_reader_over_a_decrypting_reader_sees_plaintext() {
    let plain = plain_units(3);
    let inner = reader(encrypted(&plain), AacsKeyMap::key_zero_over(&[(0, 9)]));
    let mut outer = DecryptingSectorSource::new(inner, DecryptKeys::None);
    let mut buf = vec![0u8; plain.len()];
    assert_eq!(
        outer.read_sectors(0, 9, &mut buf, false).unwrap(),
        plain.len()
    );
    assert_eq!(buf, cleared(&plain));
}

// A read counts the unit its decrypt blanks.
#[test]
fn a_read_counts_the_unit_it_blanks() {
    let plain = plain_units(4);
    let mut image = encrypted(&plain);
    let unit = &mut image[2 * ALIGNED_UNIT_LEN..3 * ALIGNED_UNIT_LEN];
    crate::test_util::damage_unit_seed(unit);
    unit[4] = 0x47;
    let mut r = reader(image, AacsKeyMap::key_zero_even(0, 12));
    let mut buf = vec![0u8; plain.len()];
    r.read_sectors(0, 12, &mut buf, false)
        .expect("damage is blanked, not an error");
    assert!(
        buf[2 * ALIGNED_UNIT_LEN..3 * ALIGNED_UNIT_LEN]
            .iter()
            .all(|&b| b == 0)
    );
    assert_eq!(r.blanked_units(), 1);
}

#[test]
fn a_read_keeps_the_readers_content_ranges() {
    let plain = plain_units(2);
    let image = encrypted(&plain);
    let mut r = reader(image.clone(), AacsKeyMap::key_zero_over(&[(0, 6)]))
        .with_content_ranges(Arc::from(vec![(0u32, 3u32)]));
    let mut buf = vec![0u8; plain.len()];
    r.read_sectors(0, 6, &mut buf, false).unwrap();
    assert_eq!(buf[..ALIGNED_UNIT_LEN], cleared(&plain)[..ALIGNED_UNIT_LEN]);
    assert_eq!(buf[ALIGNED_UNIT_LEN..], image[ALIGNED_UNIT_LEN..]);
}
