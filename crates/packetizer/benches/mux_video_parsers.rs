// Video parsers on one picture per PES, 100 KB each (a UHD film's average): HEVC, H.264,
// MPEG-2 and VC-1. The cost is the start-code search and the copy into length-prefixed units.

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use titles::Codec;

#[path = "../../../benches/common/alloc.rs"]
mod alloc;
mod common;
use common::Parser;

#[global_allocator]
static GLOBAL: alloc::Counting = alloc::Counting;

const PICTURES: usize = 240;
const GOP: usize = 24;
const SLICES: usize = 4;
const SLICE_BYTES: usize = 25_000;

// Noise as coded video is: zeros occur, two in a row never (emulation prevention).
fn noise(seed: &mut u32, out: &mut Vec<u8>) {
    let mut last = 1u8;
    for _ in 0..SLICE_BYTES {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 17;
        *seed ^= *seed << 5;
        let b = (*seed >> 24) as u8;
        last = if last == 0 && b == 0 { 1 } else { b };
        out.push(last);
    }
    out.push(0x80);
}

fn unit(out: &mut Vec<u8>, head: &[u8]) {
    out.extend_from_slice(&[0, 0, 1]);
    out.extend_from_slice(head);
}

// The head of slice `s`, from (key picture, s).
type SliceHead = fn(bool, usize) -> Vec<u8>;

// What opens a picture, then its slice heads.
fn heads(codec: Codec, key: bool) -> (Vec<&'static [u8]>, SliceHead) {
    match codec {
        Codec::Hevc => {
            let mut h: Vec<&'static [u8]> = vec![&[0x46, 0x01, 0x50]];
            if key {
                h.push(&[0x40, 0x01, 0x0C, 0x01, 0xFF, 0xFF, 0x80]);
                h.push(&[0x42, 0x01, 0x01, 0x01, 0x60, 0x80]);
                h.push(&[0x44, 0x01, 0xC0, 0xF2, 0x80]);
            }
            (h, |key, s| {
                let first = if s == 0 { 0x80 } else { 0x40 };
                vec![if key { 0x26 } else { 0x02 }, 0x01, first]
            })
        }
        Codec::H264 => {
            let mut h: Vec<&'static [u8]> = vec![&[0x09, 0xF0]];
            if key {
                h.push(&[0x67, 0x64, 0x00, 0x29, 0xAC, 0x80]);
                h.push(&[0x68, 0xEE, 0x3C, 0x80]);
            }
            (h, |key, s| {
                let first = match (s, key) {
                    (0, true) => 0x88,
                    (0, false) => 0x9A,
                    _ => 0x42,
                };
                vec![if key { 0x65 } else { 0x41 }, first]
            })
        }
        Codec::Mpeg2 => {
            let mut h: Vec<&'static [u8]> = Vec::new();
            if key {
                h.push(&[0xB3, 0x78, 0x04, 0x38, 0x34, 0xFF, 0xFF, 0xE0, 0x18]);
                h.push(&[0xB5, 0x14, 0x8A, 0x00, 0x01, 0x00, 0x00]);
                h.push(&[0x00, 0x00, 0x0F, 0xFF, 0xF8]);
            } else {
                h.push(&[0x00, 0x00, 0x57, 0xFF, 0xF8, 0x80]);
            }
            h.push(&[0xB5, 0x8F, 0xFF, 0xF3, 0x80, 0x80]);
            (h, |_, s| vec![1 + s as u8, 0x2A])
        }
        _ => {
            let mut h: Vec<&'static [u8]> = Vec::new();
            if key {
                h.push(&[0x0F, 0xCA, 0x77, 0xF0, 0x86, 0xF0, 0x80]);
                h.push(&[0x0E, 0x48, 0x77, 0xF0, 0x80]);
            }
            (h, |_, s| vec![if s == 0 { 0x0D } else { 0x0B }, 0x2A])
        }
    }
}

fn pictures(codec: Codec) -> Vec<Vec<u8>> {
    let mut seed = 0x2545_F491;
    (0..PICTURES)
        .map(|i| {
            let key = i % GOP == 0;
            let (opening, slice) = heads(codec, key);
            let mut pes = Vec::with_capacity(SLICES * (SLICE_BYTES + 8) + 64);
            pes.push(0);
            for head in opening {
                unit(&mut pes, head);
            }
            for s in 0..SLICES {
                unit(&mut pes, &slice(key, s));
                noise(&mut seed, &mut pes);
            }
            pes
        })
        .collect()
}

fn run(codec: Codec, packets: &[Vec<u8>]) -> (usize, usize) {
    let mut parser = Parser::new(codec);
    let (mut frames, mut bytes) = (0, 0);
    for (i, pes) in packets.iter().enumerate() {
        let (n, b) = parser.parse(Some(90_000 + i as i64 * 3754), pes.clone());
        frames += n;
        bytes += b;
    }
    let (n, b) = parser.flush();
    (frames + n, bytes + b)
}

fn video_parsers(c: &mut Criterion) {
    let mut group = c.benchmark_group("video_parsers");
    for (name, codec) in [
        ("hevc", Codec::Hevc),
        ("h264", Codec::H264),
        ("mpeg2", Codec::Mpeg2),
        ("vc1", Codec::Vc1),
    ] {
        let packets = pictures(codec);
        let size: usize = packets.iter().map(Vec::len).sum();
        let (allocs, alloc_bytes, (frames, bytes)) = alloc::measure(|| run(codec, &packets));
        eprintln!(
            "video_parsers/{name}: {PICTURES} pictures in, {frames} frames, {bytes} bytes; \
             {allocs} allocations, {alloc_bytes} bytes allocated"
        );
        group.throughput(Throughput::Bytes(size as u64));
        group.bench_with_input(BenchmarkId::from_parameter(name), &packets, |b, packets| {
            b.iter(|| black_box(run(codec, black_box(packets))))
        });
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().sample_size(20);
    targets = video_parsers
}
criterion_main!(benches);
