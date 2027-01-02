# Contributing to libfreemkv

Thanks for your interest in contributing!

## Ways to help

- **Report a bug** — open an issue with steps to reproduce
- **Submit your drive profile** — run `freemkv info --share` to help expand hardware support
- **Fix a bug** — fork, branch, PR
- **Add a feature** — open an issue first to discuss
- **Build a missing part** — [ROADMAP.md](ROADMAP.md) lists what is missing and where it would go

## Development

```bash
cargo build --workspace
cargo test --workspace
cargo test -p freemkv-udf    # one crate
```

Each crate in `crates/` has its tests beside its code. `tests/` holds the checks of the whole repository and what
the tests of several crates share. Whole rips are tested in
[freemkv-engine](https://github.com/freemkv/freemkv-engine); CI runs its tests against your change.

## Code style

- Follow Rust conventions (`cargo fmt`, `cargo clippy`)
- Field names follow SPC-4 and MMC-6 SCSI standards
- Each crate has an error type of its own, without message texts for users; the engine gives the numbers

## License

By contributing, you agree your code will be licensed under MIT.
