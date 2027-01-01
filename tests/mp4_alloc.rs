//! An MP4's tables are the file's claim, not a size to allocate.

#![cfg(feature = "rip")]

#[allow(dead_code)]
#[path = "../benches/common/alloc.rs"]
mod alloc;

#[global_allocator]
static ALLOCATOR: alloc::Counting = alloc::Counting;

const MIB: u64 = 1 << 20;

fn mp4_box(typ: &[u8; 4], payload: &[u8]) -> Vec<u8> {
    let mut b = (payload.len() as u32 + 8).to_be_bytes().to_vec();
    b.extend_from_slice(typ);
    b.extend_from_slice(payload);
    b
}

// A full box of 32-bit words.
fn full(typ: &[u8; 4], words: &[u32]) -> Vec<u8> {
    let mut p = vec![0u8; 4];
    for w in words {
        p.extend_from_slice(&w.to_be_bytes());
    }
    mp4_box(typ, &p)
}

// A `moov` with one 48 kHz AC-3 track holding the given sample tables.
fn moov(tables: &[Vec<u8>]) -> Vec<u8> {
    let mut entry = vec![0u8; 28];
    entry[16..18].copy_from_slice(&2u16.to_be_bytes());
    entry[24..28].copy_from_slice(&(48_000u32 << 16).to_be_bytes());
    let mut stsd = vec![0, 0, 0, 0, 0, 0, 0, 1];
    stsd.extend(mp4_box(b"ac-3", &entry));
    let stbl = [mp4_box(b"stsd", &stsd), tables.concat()].concat();
    let mut mdhd = vec![0u8; 24];
    mdhd[12..16].copy_from_slice(&48_000u32.to_be_bytes());
    let mut hdlr = vec![0u8; 12];
    hdlr[8..12].copy_from_slice(b"soun");
    let mdia = [
        mp4_box(b"mdhd", &mdhd),
        mp4_box(b"hdlr", &hdlr),
        mp4_box(b"minf", &mp4_box(b"stbl", &stbl)),
    ]
    .concat();
    mp4_box(b"moov", &mp4_box(b"trak", &mp4_box(b"mdia", &mdia)))
}

// One 8-byte sample, with `stco` and `stsc` tables of the given lengths.
fn long_tables(chunks: u32, runs: u32) -> Vec<u8> {
    let mut stco = vec![8u32; chunks as usize + 1];
    stco[0] = chunks;
    let mut stsc = vec![runs];
    stsc.extend((1..=runs).flat_map(|first| [first, 1, 1]));
    let mut file = mp4_box(b"mdat", &[0; 8]);
    file.extend(moov(&[
        full(b"stsz", &[0, 1, 8]),
        full(b"stco", &stco),
        full(b"stsc", &stsc),
        full(b"stts", &[1, 1, 1536]),
    ]));
    file
}

// The bytes requested to open the file at `path`, and the damage it reports.
fn open(path: &std::path::Path) -> (u64, u64) {
    let url = format!("mp4://{}", path.display());
    let (_, requested, source) =
        alloc::measure(|| libfreemkv::mux::input(&url, &Default::default(), &Default::default()));
    let source = source.expect("opens");
    (requested, source.errors())
}

// One test: the allocation counters are process-wide.
#[test]
fn opening_an_mp4_does_not_allocate_what_its_tables_claim() {
    let dir = tempfile::tempdir().unwrap();

    for (name, chunks, runs) in [("stco.mp4", 2_000_000, 1), ("stsc.mp4", 500_000, 500_000)] {
        let file = long_tables(chunks, runs);
        let path = dir.path().join(name);
        std::fs::write(&path, &file).unwrap();
        let (requested, errors) = open(&path);
        assert!(
            requested < 2 * file.len() as u64 + MIB,
            "{name}: requested {requested} bytes for a {} byte file",
            file.len()
        );
        assert_eq!(errors, 0, "{name}");
    }

    // 2^24 one-byte samples stated by a few words, in a sparse file long enough to hold them.
    let n = 1 << 24;
    let moov = moov(&[
        full(b"stsz", &[1, n]),
        full(b"stco", &[1, 0]),
        full(b"stsc", &[1, 1, n, 1]),
        full(b"stts", &[1, n, 1]),
    ]);
    let path = dir.path().join("sparse.mp4");
    std::fs::write(&path, &moov).unwrap();
    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.set_len(256 * MIB).unwrap();
    let (requested, errors) = open(&path);
    assert!(
        requested < MIB + 2 * moov.len() as u64,
        "requested {requested} bytes"
    );
    assert_eq!(errors, 0, "no sample is left out");
}
