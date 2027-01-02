# libfreemkv — local dev helper.
# Mirrors the workspace-wide CI checks but scoped to this single crate.

.PHONY: test build check loom ci clean

test:
	cargo test --workspace --tests
	cargo test --workspace --doc
	cargo test --lib --features keyproof aacs::content

build:
	cargo build --release

check:
	cargo fmt --all --check
	cargo clippy --workspace --all-targets -- -D warnings
	cargo clippy --all-targets --features keyproof -- -D warnings

# Model-check the scsi::fd_handoff and halt atomics. `cargo test` cannot fail on those
# orderings — they compile to the same instructions on x86_64 — so this is the
# only check on them. Mirrors the `loom` CI job.
loom:
	RUSTFLAGS="--cfg loom" cargo test --lib --no-default-features --features scsi fd_handoff
	RUSTFLAGS="--cfg loom" cargo test --lib --no-default-features --features scsi loom_halt
	RUSTFLAGS="--cfg loom" cargo clippy --lib --no-default-features --features scsi --profile test -- -D warnings

ci: check build test loom

clean:
	cargo clean
