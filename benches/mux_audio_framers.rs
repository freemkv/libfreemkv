// Audio framers against access units per PES: TrueHD, DTS core and AC-3 PES built
// with k = 1, 4, 16 units. A per-AU cost that grows with k is the front-drain memmove.

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use libfreemkv::disc::Codec;
use libfreemkv::mux::__bench::{Parser, ac3_frame, dts_core, truehd_sync_unit, truehd_unit};

#[path = "common/alloc.rs"]
mod alloc;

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
