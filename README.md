[![Sponsor](https://img.shields.io/badge/Sponsor-%E2%9D%A4-ea4aaa?logo=github-sponsors)](https://github.com/sponsors/MattJackson)

[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)
[![CI](https://github.com/freemkv/libfreemkv/actions/workflows/ci.yml/badge.svg)](https://github.com/freemkv/libfreemkv/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/freemkv/libfreemkv/branch/qa/graph/badge.svg)](https://codecov.io/gh/freemkv/libfreemkv)
[![OpenSSF Scorecard](https://api.securityscorecards.dev/projects/github.com/freemkv/libfreemkv/badge)](https://scorecard.dev/viewer/?uri=github.com/freemkv/libfreemkv)
[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/14745/badge)](https://www.bestpractices.dev/projects/14745)
[![REUSE status](https://api.reuse.software/badge/github.com/freemkv/libfreemkv)](https://api.reuse.software/info/github.com/freemkv/libfreemkv)
[![MSRV](https://img.shields.io/badge/MSRV-1.88-blue.svg)](#minimum-supported-rust-version)

# libfreemkv

Rust library for 4K UHD / Blu-ray / DVD optical drives. Drive access, disc scanning, stream labels, AACS decryption, CSS decryption, and content reading in one crate. Drive-level unlocking is handled internally; consumers work with disc access and decryption only.

DVDs (CSS) decrypt out of the box. Blu-ray and UHD (AACS) require disc-specific volume unique keys, supplied by the consumer (e.g. via [freemkv-keysources](https://github.com/freemkv/freemkv-keysources), which owns `keydb.cfg` lookup and download). libfreemkv itself never reads `keydb.cfg` or downloads keys, and no AACS key material is compiled in.

Drive prep (`init()`) handles unlocking internally via the `freemkv-unlock` crate, and clients never see it. When no drive unlock applies, the library rips via the host-certificate AACS handshake, which is in the crate `aacs`.

The library outputs structured data and numeric error codes, never English text, so any UI or localization can be built on top.

[Changelog](CHANGELOG.md). [Roadmap](ROADMAP.md). Part of the [freemkv](https://github.com/freemkv) project.

## Install

Consumed by git tag (not published to crates.io):

```toml
[dependencies]
libfreemkv = { git = "https://github.com/freemkv/libfreemkv", tag = "vX.Y.Z" }
```

Cargo features:

- `rip` (default): the full library, including disc parsing, decryption and muxing.
- `scsi` (default): the crate `drive` and the error types only. Use
  `default-features = false, features = ["scsi"]` for a transport-only build.
- `test-util`: `libfreemkv::test_util` fixtures for consumers' tests. Dev-dependency use only.
- `keyproof`: exposes `aacs::content::unit_key_opens`, a one-bit key check that never returns plaintext. Off by default.

## Quick Start

```rust
use libfreemkv::{Disc, ScanOptions, find_drive, init_drive};

// Find and open an optical drive
let mut drive = find_drive().expect("no optical drive found");
drive.wait_ready()?;               // wait for disc
init_drive(&mut drive)?;           // unlock + prep (handled internally)

// Scan disc: UDF, playlists, streams, AACS
let disc = Disc::scan(&mut drive, &ScanOptions::default())?;

for title in &disc.titles {
    println!("{} - {} streams", title.duration_display(), title.streams.len());
}

// Mux any source URL to any output URL
let opts = libfreemkv::MuxOptions::default();
let ctx = libfreemkv::Ctx::default(); // halt, events, loss counters for the run
let done = libfreemkv::mux_url("iso://Disc.iso", None, "mkv://Movie.mkv", &opts, &ctx)?;
assert!(done.completed && done.undelivered_streams.is_empty());
```

To open a specific device instead of the first drive, use `Drive::open(Path::new("/dev/sg4"))`.
Read-speed calibration is part of `init_drive()`; `Drive::probe_disc()` does nothing and is kept for existing callers.

### Multi-pass recovery rip

The sweep/patch strategy, ddrescue mapfile, damage classification and
multipass loop live in the `freemkv-engine` crate (`freemkv_engine::{copy, sweep, patch}`).

libfreemkv keeps the layers underneath: the raw single-shot read
(`Drive::read`) and the SCSI-fact translation (`SenseFamily`) that the engine's
strategy is built on. The dependency runs engine to libfreemkv, so this crate
cannot call into it. Front-ends get recovery from the engine directly.

## What It Does

- **Drive access:** open, identify, internal unlock and prep, speed control, eject
- **Disc scanning:** UDF 2.50 filesystem, MPLS playlists, CLPI clip info, DVD IFO
- **Stream labels:** 7 BD-J format parsers (Paramount, Criterion, Pixelogic, CTRM, DBP, Deluxe, Fox)
- **AACS decryption:** content decryption from supplied keys (1.0 and 2.0 bus decryption)
- **Content reading:** adaptive batch reads with automatic decryption
- **Stream I/O:** one stream pipeline for reading and writing any format

### Streams

URLs use the `scheme://path` format. Bare paths are rejected.

| Scheme | Input | Output | Transport |
|--------|-------|--------|-----------|
| `disc://` | Yes | -- | Optical drive via SCSI (live Read policy: adaptive batches, recovery read, skip or fail) |
| `iso://` / `dir://` | Yes | Whole disc only | Disc image file or folder (image Read policy) |
| `mkv://` (MkvStream) | Yes | Yes | Matroska container |
| `mp4://` | Yes | Yes | MP4 container |
| `mpg://` | Yes | Yes | MPEG program stream |
| `m2ts://` (M2tsStream) | Yes | Yes | BD transport stream with FMKV metadata header |
| `network://` (NetworkStream) | Yes (listen) | Yes (connect) | TCP with FMKV metadata header |
| `stdio://` (StdioStream) | Yes (stdin) | Yes (stdout) | Raw byte pipe |
| `null://` (NullStream) | -- | Yes | Discard sink (byte counter for benchmarks) |

`iso://` and `dir://` are written by whole-disc copies (`freemkv_engine::copy`, `Disc::extract_tree`), not by `output()`, which
refuses them with `StreamReadOnly`.

There are also output-only schemes for per-track files (`demux://`, `video://`, `audio://`, `sub://`) and for
side files (`fvi://`, `chapters://`, `json://`).

Inputs implement `PesSource` (`read()`) and outputs `PesSink` (`write()`); a format that is both implements both. `open_source()` / `input()` open every input URL (`disc://` included) and `output()` every other output URL.

### Keys

DVDs (CSS) decrypt out of the box, with no external key file needed.

Blu-rays and UHD (AACS) require Unit Keys passed in via `ScanOptions`/`KeySpec`. libfreemkv does not read `keydb.cfg` or fetch keys itself. That is the consumer's job (see [freemkv-keysources](https://github.com/freemkv/freemkv-keysources)). No AACS key material is compiled into the binary.

## Architecture

```text
Drive                  - open, identify, init, single-shot read
  ├── ScsiTransport    - SG_IO (Linux), IOKit (macOS), SPTI (Windows), CAM (FreeBSD)
  └── unlock_bridge    - private seam to the freemkv-unlock crate (firmware)
                         and the drive logins of the crates aacs and css

Disc                   - scan titles, streams, AACS/CSS state
  ├── UDF reader       - Blu-ray UDF 2.50 with metadata partitions
  ├── MPLS parser      - playlists → titles + clips + streams
  ├── CLPI parser      - clip info → EP map → sector extents
  ├── IFO parser       - DVD title sets, PGC chains, cell addresses
  ├── Labels           - 7 BD-J format parsers (detect + parse)
  ├── AACS             - key resolution + content decryption
  └── CSS              - DVD CSS (bus auth → player-key disc crack → known-plaintext title-key attack)

Streams                - one PES pipeline
  ├── Source           - open_source(url): drive, image, folder, file, socket, pipe
  ├── Read stage       - extents → chunks under the source's ReadPolicy (live | image)
  ├── Decrypt stage    - AACS / CSS, content-detected, damage blanked and counted
  ├── Demux            - TS / PS → PES (one demux for every sector source)
  ├── PesSource/PesSink - read()/write() PES frames
  ├── MkvStream        - MKV mux/demux
  ├── Mp4Sink          - MP4 output
  ├── M2tsStream       - BD transport stream
  ├── NetworkStream    - TCP with FMKV metadata header
  ├── StdioStream      - stdin/stdout pipe
  └── NullStream       - discard sink
```

Parts that are of use without a drive are crates of their own in this repository. libfreemkv
re-exports what it used to offer itself:

| Crate | Purpose |
|---|---|
| [`aacs`](crates/aacs) | Parse AACS files, log in to the drive, derive keys and decrypt Blu-ray, UHD and HD DVD content in memory |
| [`css`](crates/css) | Log in to a DVD drive, find the title keys of a DVD and descramble it |
| [`drive`](crates/drive) | List, open and identify optical drives, read their discs and eject them, on four systems |
| [`menus`](crates/menus) | Find out what a disc plays first, from its own navigation |
| [`mkv`](crates/mkv) | Write and read Matroska files |
| [`mp4`](crates/mp4) | Write and read MP4 files |
| [`mpeg`](crates/mpeg) | Read and write Blu-ray transport streams and DVD program streams |
| [`packetizer`](crates/packetizer) | Cut video, audio and subtitles into frames and read what each says of itself |
| [`titles`](crates/titles) | Finds a disc's titles and its main film: the title model, and the parsers of IFO, MPLS, CLPI and XPL |
| [`udf`](crates/udf) | Read the UDF file system of a disc or an image: the tree, files, and where they lie |

C libraries with the functions of libdvdcss, libudfread and libaacs are in
[`videolan_compat`](videolan_compat). They are independent implementations and not made by VideoLAN.

Build API documentation with `cargo doc --workspace --no-deps --open`. The public
[FVI format specification](https://freemkv.org/docs/fvi-format/) describes exported video indexes.
[TROUBLESHOOTING.md](TROUBLESHOOTING.md) covers common drive problems, such as USB-SATA bridge issues.

## Error Codes

All errors are structured with numeric codes. No user-facing English text; applications format their own messages.

| Range | Category |
|-------|----------|
| E1xxx | Device errors (not found, permission) |
| E2xxx | Profile errors (unsupported drive) |
| E3xxx | Unlock errors (failed, signature) |
| E4xxx | SCSI errors (command failed, timeout) |
| E5xxx | I/O errors |
| E6xxx | Disc format errors |
| E7xxx | AACS errors |
| E8xxx | KEYDB update errors |
| E9xxx | Stream / mux errors (URL, PES, ISO, pipeline, demux) |

## Platform Support

| Platform | Status | Backend |
|----------|--------|---------|
| Linux | Supported | SG_IO ioctl |
| macOS | Supported | IOKit SCSITask |
| Windows | Supported | SPTI |
| FreeBSD | New, not yet tried on a real drive | CAM pass-through (`pass(4)`) |

## Contributing

Run `freemkv info disc:// --share` with the [freemkv CLI](https://github.com/freemkv/freemkv) to capture your drive's identity for contribution. Drive-unlock profiles are maintained in the [freemkv-unlock](https://github.com/freemkv/freemkv-unlock) repository.

## What this is NOT

- **No bundled AACS or CSS keys.** No AACS key material is compiled into the
  crate. Blu-ray/UHD unit keys are supplied by the consumer at runtime (e.g. via
  [freemkv-keysources](https://github.com/freemkv/freemkv-keysources)'s
  `keydb.cfg` lookup). libfreemkv never reads `keydb.cfg` or downloads keys.
- **Not published to crates.io.** The crate is `publish = false`. It is consumed
  by git tag or path only (see [Install](#install)), so there is no crates.io
  version, docs.rs page, or download count.
- **No independent security audit.** No external or third-party security audit
  has been performed. [SECURITY.md](SECURITY.md) is an assurance case authored by
  the project, not an attestation by an outside auditor.
- **CSS is legacy, weak crypto.** DVD CSS is handled solely for format
  interoperability with existing discs. It is a broken cipher by modern
  standards and is not, and should not be treated as, a security mechanism.

## Minimum Supported Rust Version

The minimum supported Rust version (MSRV) is **1.88**, declared as
`rust-version` in [`Cargo.toml`](Cargo.toml) and enforced in CI on every change.

## Validation

Run `cargo test --tests`, `cargo fmt --check`, and
`cargo clippy --all-targets -- -D warnings` before pushing.

The FFmpeg interoperability workflow runs on `qa` pushes or manual dispatch.
With FFmpeg/ffprobe installed, run:

```sh
cargo test --release --lib ffmpeg_ -- --ignored --nocapture
```

It generates synthetic PGS/video/audio fixtures and checks decoded content,
timing and decoder warnings. Set `FREEMKV_FFMPEG_ARTIFACT_DIR` to retain local
fixtures; CI retains fixtures and logs for 14 days. Real-disc QA is separate.

FFmpeg runs as an installed executable; we do not link or distribute its
binaries. This use is permitted by its software licenses; codec patent rights
are separate. See [FFmpeg legal guidance](https://ffmpeg.org/legal.html).

MKV remuxing preserves decoder delay and frame padding locally. Network/stdio
PES serialization does not carry that metadata. Direct `PesFrame` constructors
must set `discard_padding_ns` to zero unless preserving trimming.

## License

MIT. See [LICENSE](LICENSE).
