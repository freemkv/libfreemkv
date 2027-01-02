[![Sponsor](https://img.shields.io/badge/Sponsor-%E2%9D%A4-ea4aaa?logo=github-sponsors)](https://github.com/sponsors/MattJackson)

[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)
[![CI](https://github.com/freemkv/libfreemkv/actions/workflows/ci.yml/badge.svg)](https://github.com/freemkv/libfreemkv/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/freemkv/libfreemkv/branch/qa/graph/badge.svg)](https://codecov.io/gh/freemkv/libfreemkv)
[![OpenSSF Scorecard](https://api.securityscorecards.dev/projects/github.com/freemkv/libfreemkv/badge)](https://scorecard.dev/viewer/?uri=github.com/freemkv/libfreemkv)
[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/14745/badge)](https://www.bestpractices.dev/projects/14745)
[![REUSE status](https://api.reuse.software/badge/github.com/freemkv/libfreemkv)](https://api.reuse.software/info/github.com/freemkv/libfreemkv)
[![MSRV](https://img.shields.io/badge/MSRV-1.88-blue.svg)](#minimum-supported-rust-version)

# libfreemkv

Eleven Rust crates to read optical discs: 4K UHD, Blu-ray, HD DVD and DVD. Each is of use on its own.
[freemkv-engine](https://github.com/freemkv/freemkv-engine) puts them together: it scans a disc, finds its keys, reads,
decrypts and converts it. The programs of [freemkv](https://github.com/freemkv/freemkv) are built on that.

| Crate | Purpose |
|---|---|
| [`aacs`](crates/aacs) | Parse AACS files, log in to the drive, derive keys and decrypt Blu-ray, UHD and HD DVD content in memory |
| [`css`](crates/css) | Log in to a DVD drive, find the title keys of a DVD and descramble it |
| [`drive`](crates/drive) | List, open and identify optical drives, read their discs and eject them, on four systems |
| [`keysources`](crates/keysources) | Find the unit keys of an AACS disc in a local `keydb.cfg` or with a key service |
| [`menus`](crates/menus) | Find out what a disc plays first, from its own navigation |
| [`mkv`](crates/mkv) | Write and read Matroska files |
| [`mp4`](crates/mp4) | Write and read MP4 files |
| [`mpeg`](crates/mpeg) | Read and write Blu-ray transport streams and DVD program streams |
| [`packetizer`](crates/packetizer) | Cut video, audio and subtitles into frames and read what each says of itself |
| [`titles`](crates/titles) | Finds a disc's titles and its main film: the title model, and the parsers of IFO, MPLS, CLPI and XPL |
| [`udf`](crates/udf) | Read the UDF file system of a disc or an image: the tree, files, and where they lie |

Each has a README with an example. The crates give structured data and errors of their own; message texts for users and
numeric error codes are made by the engine.

C libraries with the functions of libdvdcss, libudfread and libaacs are in
[`videolan_compat`](videolan_compat). They are independent implementations and not made by VideoLAN.

[Changelog](CHANGELOG.md). [Roadmap](ROADMAP.md).

## Install

None of the crates is on crates.io. They all have the version of the release and are taken by its git tag:

```toml
[dependencies]
udf = { package = "freemkv-udf", git = "https://github.com/freemkv/libfreemkv", tag = "vX.Y.Z" }
```

Build the documentation of all with `cargo doc --workspace --exclude freemkv-compat-aacs --no-deps --open`.

**Coming from the crate `libfreemkv`?** It is part of `freemkv-engine` since 1.9.0: what was `libfreemkv::X` is
`freemkv_engine::X`.

## Keys

DVDs (CSS) decrypt without any key file. Blu-ray, UHD and HD DVD (AACS) need the keys of the disc, which you supply, for
example in a file that [`keysources`](crates/keysources) reads. No key material is in this repository.

## Platform Support

| Platform | Status | Backend |
|----------|--------|---------|
| Linux | Supported | SG_IO ioctl |
| macOS | Supported | IOKit SCSITask |
| Windows | Supported | SPTI |
| FreeBSD | New, not yet tried on a real drive | CAM pass-through (`pass(4)`) |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Before you push:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --tests
cargo test --workspace --doc
```

[TROUBLESHOOTING.md](TROUBLESHOOTING.md) covers common drive problems, such as USB-SATA bridges.

## What this is NOT

- **No independent security audit.** [SECURITY.md](SECURITY.md) is an assurance case by the project itself.
- **CSS is no protection.** It is a broken cipher, handled only to read discs that exist.

## Minimum Supported Rust Version

The minimum supported Rust version (MSRV) is **1.88**, declared as `rust-version` in [`Cargo.toml`](Cargo.toml) and
enforced in CI on every change.

## License

MIT. See [LICENSE](LICENSE).
