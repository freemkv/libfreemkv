[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)
[![CI](https://github.com/freemkv/freemkv-keysources/actions/workflows/ci.yml/badge.svg)](https://github.com/freemkv/freemkv-keysources/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/freemkv/freemkv-keysources/branch/qa/graph/badge.svg)](https://codecov.io/gh/freemkv/freemkv-keysources)

# freemkv-keysources

Where the Unit Keys of an AACS disc come from, for
[freemkv](https://github.com/freemkv/freemkv) and other programs. Each source looks a disc
up and gives its Unit Keys. The module `source` has the trait `KeySource`, for a source of
your own too. The crate `aacs` of [libfreemkv](https://github.com/freemkv/libfreemkv)
derives the keys.

- `KeydbSource` reads a local `keydb.cfg`, in every form that libaacs reads. For a disc
  without an entry it tries the processing and device keys of the file. It can also save and
  update the file from a downloaded `.zip` or `.gz`. `KeydbSource::shared(path)` gives every
  caller in a process one cached index of the file.
- `KeyFiles` is for a program that works out the keys of a disc itself, as libaacs does. It
  reads several key files as one and gives the keys that can be the disc's one after the
  other (`Candidates`), and the host certificates. It is no `KeySource`: these keys never go to a key service.
- `OnlineSource` asks a remote key service over HTTPS for the keys of a disc, and for
  the host certificate that some drives need. Any service that follows
  [PROTOCOL.md](PROTOCOL.md) will do; `tests/protocol` has examples to test one with, and
  [openapi.json](openapi.json) describes the requests for tools that read OpenAPI.
  It sends the service the disc hash (the SHA-1 of the disc's key file), and then only what the
  service asks for: encrypted samples of the content, the key file, the MKB, the Volume ID, and
  the BD+ files `BDSVM/*.svm`. The BD+ files go out in the background after the answer, also
  when the service has no key. When an earlier source has the keys, the service is not asked and
  gets nothing.
- `keydb_format` exposes the `keydb.cfg` parser (`KeyDb`, `DiscEntry`).

It is not published on crates.io. Depend on it by git tag, like the other
freemkv crates. Requires Rust 1.88 or later (`rust-version` in `Cargo.toml`).
The optional features `test-hooks` and `http-on-loopback` are for tests only.

If you write a key service, `cargo run --example mock-service` starts one that follows
PROTOCOL.md, checks every request and says what a client sends.

## Development

Build the API docs with `cargo doc --no-deps --open` for source construction,
keydb paths and online-query contracts. Run `cargo test --tests` for the
parsing, caching and request-guard tests. Tests use synthetic keys and local
fixtures. Never commit real key material or credentials.

## License

MIT. See [LICENSE](LICENSE).
