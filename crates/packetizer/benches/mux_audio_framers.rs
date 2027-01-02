// Audio framers against access units per PES: TrueHD, DTS core and AC-3 PES built
// with k = 1, 4, 16 units. A per-AU cost that grows with k is the front-drain memmove.

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use packetizer::codec::{ac3::ac3_frame_size, crc};
use titles::Codec;

#[path = "../../../benches/common/alloc.rs"]
mod alloc;
mod common;
use common::Parser;

#[global_allocator]
static GLOBAL: alloc::Counting = alloc::Counting;

// Access units parsed per measured iteration.
const UNITS: usize = 4096;

// `UNITS` access units, the `cycle` over and over, in PES of `k` units.
fn packets(cycle: &[Vec<u8>], k: usize) -> Vec<Vec<u8>> {
    let units: Vec<&Vec<u8>> = cycle.iter().cycle().take(UNITS).collect();
    units
        .chunks(k)
        .map(|pes| pes.iter().flat_map(|u| u.iter().copied()).collect())
        .collect()
}

fn run(codec: Codec, packets: &[Vec<u8>]) -> (usize, usize) {
    let mut parser = Parser::new(codec);
    let (mut frames, mut bytes) = (0, 0);
    for (i, pes) in packets.iter().enumerate() {
        let (n, b) = parser.parse(Some(90_000 + i as i64 * 960), pes.clone());
        frames += n;
        bytes += b;
    }
    let (n, b) = parser.flush();
    (frames + n, bytes + b)
}

fn audio_framers(c: &mut Criterion) {
    // A disc repeats the major sync about every 128 units.
    let mut truehd = vec![truehd_unit(400); 128];
    truehd[0] = truehd_sync_unit(400);
    let units = [
        ("truehd", Codec::TrueHd, truehd),
        ("dts_core", Codec::Dts, vec![dts_core(2012)]),
        ("ac3", Codec::Ac3, vec![ac3_frame(30)]),
    ];
    let mut group = c.benchmark_group("audio_framers");
    group.throughput(Throughput::Elements(UNITS as u64));
    for (name, codec, cycle) in &units {
        for k in [1usize, 4, 16] {
            let packets = packets(cycle, k);
            let (allocs, alloc_bytes, (frames, bytes)) = alloc::measure(|| run(*codec, &packets));
            eprintln!(
                "audio_framers/{name}/{k}: {frames} frames, {bytes} bytes; \
                 {allocs} allocations, {alloc_bytes} bytes allocated"
            );
            group.bench_with_input(BenchmarkId::new(*name, k), &packets, |b, packets| {
                b.iter(|| black_box(run(*codec, black_box(packets))))
            });
        }
    }
    group.finish();
}

criterion_group!(benches, audio_framers);
criterion_main!(benches);
/// A valid 48 kHz AC-3 syncframe (`frmsizecod` 0..37) with a correct frame CRC.
fn ac3_frame(frmsizecod: u8) -> Vec<u8> {
    let size = ac3_frame_size(&[0x0B, 0x77, 0, 0, frmsizecod]);
    let mut frame = vec![0u8; size];
    frame[0] = 0x0B;
    frame[1] = 0x77;
    frame[4] = frmsizecod;
    frame[5] = 0x08 << 3;
    let n = frame.len();
    let c = crc::crc16_ansi(&frame[2..n - 2]);
    frame[n - 2..].copy_from_slice(&c.to_be_bytes());
    frame
}

/// A TrueHD access unit of `size` bytes (even, >= 8) with no major sync. Its header parity
/// holds for the two substreams that [`truehd_sync_unit`] declares.
fn truehd_unit(size: usize) -> Vec<u8> {
    truehd_header(vec![0u8; size], 4)
}

/// A TrueHD access unit of `size` bytes (even, >= 36) that opens with a valid 48 kHz major
/// sync of two substreams.
fn truehd_sync_unit(size: usize) -> Vec<u8> {
    let mut au = vec![0u8; size];
    au[4..8].copy_from_slice(&0xF872_6FBAu32.to_be_bytes());
    au[4 + 16] = 2 << 4;
    let crc = crc::crc16_mlp(&au[4..28]).swap_bytes();
    au[30..32].copy_from_slice(&crc.to_le_bytes());
    truehd_header(au, 32)
}

// Fill in the length and the check nibble; `dir` is where the (empty) directory starts.
fn truehd_header(mut au: Vec<u8>, dir: usize) -> Vec<u8> {
    let words = au.len() / 2;
    au[0] = ((words >> 8) & 0x0F) as u8;
    au[1] = (words & 0xFF) as u8;
    let xor = |d: &[u8]| d.iter().fold(0u8, |a, &b| a ^ b);
    let p = xor(&au[..4]) ^ xor(&au[dir..dir + 4]);
    au[0] |= ((((p >> 4) ^ p) & 0x0F) ^ 0x0F) << 4;
    au
}

/// A 48 kHz, 512-sample DTS core frame of `size` bytes.
fn dts_core(size: usize) -> Vec<u8> {
    let fsize = size - 1;
    let mut f = vec![0u8; size];
    f[0..4].copy_from_slice(&[0x7F, 0xFE, 0x80, 0x01]);
    f[4] = 0x80 | (31u8 << 2);
    f[5] = (15u8 << 2) | ((fsize >> 12) & 0x03) as u8;
    f[6] = ((fsize >> 4) & 0xFF) as u8;
    f[7] = ((fsize & 0x0F) << 4) as u8;
    f[8] = 13u8 << 2;
    f
}
