//! End-to-end ISO read bench, no drive: a synthetic AACS image on disk, read through
//! `FileSectorSource` and the keyed whole-disc reader into one reused buffer, as the mux's
//! read thread does.
//!
//! `cargo bench --bench iso_read_path` (`FREEMKV_BENCH_MIB` sets the image size;
//! `FREEMKV_BENCH_DIR` the directory it is written to, default the temp dir).
//! Each line reports MiB/s, CPU seconds per GiB and the process peak RSS so far.

mod common;

use common::{bench_mib, encrypted_unit, measure, on_disk, repeat, report, setup, wanted};
use libfreemkv::sector::{FileSectorSource, SectorSource};
use libfreemkv::test_util::keyed_reader;
use std::io::Write;

// The allocator the app uses.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const KEY: [u8; 16] = [0xA5; 16];
const SECTOR: usize = 2048;
// Clear sectors before the stream file, as a UDF image's metadata sits before its data.
const LEAD: u32 = 300;

fn main() {
    let cases = [0, 1].into_iter().flat_map(|threads| {
        [510u16, 1536, 3072, 8190].map(|batch| (name(batch, threads), batch, threads))
    });
    let cases: Vec<_> = cases
        .filter(|c| wanted(&format!("iso_read/{}", c.0)))
        .collect();
    if cases.is_empty() {
        return;
    }
    let mib = bench_mib(1024);
    let dir = match std::env::var_os("FREEMKV_BENCH_DIR") {
        Some(d) => tempfile::tempdir_in(d),
        None => tempfile::tempdir(),
    }
    .expect("bench dir");
    let path = dir.path().join("bench.iso");
    let units = (mib * 1024 * 1024 / 6144) as u32;
    setup(|| write_image(&path, units));
    let file_sectors = units * 3;
    println!("iso read path bench: {mib} MiB image at {}", path.display());
    for (name, batch, threads) in cases {
        for _ in 0..repeat() {
            run(&name, &path, file_sectors, batch, threads);
        }
    }
    libfreemkv::set_decrypt_threads(0);
}

fn name(batch: u16, threads: usize) -> String {
    libfreemkv::set_decrypt_threads(threads);
    let threads = match threads {
        0 => format!("default({})", libfreemkv::decrypt_threads()),
        n => n.to_string(),
    };
    format!("iso read batch {batch} threads {threads}")
}

fn write_image(path: &std::path::Path, units: u32) {
    let f = std::fs::File::create(path).expect("create image");
    let mut w = std::io::BufWriter::with_capacity(8 << 20, f);
    for _ in 0..LEAD {
        w.write_all(&[0u8; SECTOR]).expect("write lead");
    }
    for n in 0..units {
        w.write_all(&encrypted_unit(n, &KEY)).expect("write unit");
    }
    on_disk(w);
}

fn run(name: &str, path: &std::path::Path, file_sectors: u32, batch: u16, threads: usize) {
    libfreemkv::set_decrypt_threads(threads);
    let file = FileSectorSource::open(path).expect("open image");
    let mut reader = keyed_reader(file, KEY, &[(LEAD, LEAD + file_sectors)]);
    let mut buf = vec![0u8; batch as usize * SECTOR];
    let mut bytes = 0u64;
    let (wall, cpu) = measure(|| {
        let end = LEAD + file_sectors;
        let mut lba = LEAD;
        while lba < end {
            let count = u32::from(batch).min(end - lba) as u16;
            let chunk = &mut buf[..count as usize * SECTOR];
            let n = reader
                .read_sectors(lba, count, chunk, false)
                .expect("batch");
            std::hint::black_box(&chunk[..n]);
            bytes += n as u64;
            lba += (n / SECTOR) as u32;
        }
    });
    assert_eq!(
        bytes,
        u64::from(file_sectors) * SECTOR as u64,
        "whole file read"
    );
    report(name, bytes, wall, cpu);
}
