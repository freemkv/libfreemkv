# libfreemkv — local dev helper.
# Mirrors the CI checks.

.PHONY: test build check loom ci clean

test:
	cargo test --workspace --tests
	cargo test --workspace --doc

build:
	cargo build --release --workspace

check:
	cargo fmt --all --check
	cargo clippy --workspace --all-targets -- -D warnings

# Model-check the scsi::fd_handoff and halt atomics. `cargo test` cannot fail on those
# orderings — they compile to the same instructions on x86_64 — so this is the
# only check on them. Mirrors the `loom` CI job.
loom:
	RUSTFLAGS="--cfg loom" cargo test -p freemkv-drive --lib fd_handoff
	RUSTFLAGS="--cfg loom" cargo test -p freemkv-drive --lib loom_halt
	RUSTFLAGS="--cfg loom" cargo clippy -p freemkv-drive --lib --profile test -- -D warnings

ci: check build test loom

clean:
	cargo clean
