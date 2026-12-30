# Contributing to `celeborn-worker-rs`

Thank you for your interest in contributing to `celeborn-worker-rs`.

## Prerequisites

- **Rust** `>= 1.95` (2021 edition, with `rustfmt` and `clippy`)
- **`protoc`** is **not** required for normal builds (generated protobuf code is checked into `src/proto/generated.rs`); only install it if regenerating from `proto/TransportMessages.proto`.

## Engineering Standards

- **100% safe Rust:** `unsafe_code = "forbid"` is enforced across the crate; do not introduce `unsafe` blocks or FFI bindings.
- **Wire compatibility:** Keep RPC, transport framing, serialization, REST `/api/v1/*`, and storage layouts wire-compatible with upstream [Apache Celeborn 0.7.0](https://github.com/apache/celeborn).
- **Formatting and lints:** Every change must pass `cargo fmt`, `cargo clippy`, and `cargo test` with zero warnings.

## Local Verification

Run the same checks enforced by CI before opening a pull request:

```sh
cargo fmt --all --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --locked
cargo package --locked
```

If you have [`cargo-deny`](https://github.com/EmbarkStudios/cargo-deny) installed, also run:

```sh
cargo deny check
```

## Pull Request Process

1. Branch from `main` with a focused change and matching unit tests.
2. Ensure all CI checks (`Format`, `MSRV`, `Check & Test`, `Supply Chain Audit`, `Cargo Package`) pass.
3. Open a pull request describing the motivation, wire-compatibility impact, and verification performed.
