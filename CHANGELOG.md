# Changelog

All notable changes to `celeborn-worker-rs` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project tracks upstream [Apache Celeborn](https://github.com/apache/celeborn) compatibility versions.

## [Unreleased]

### Added

- Pure safe-Rust (`unsafe_code = "forbid"`) drop-in replacement for the Apache Celeborn 0.7.0 Worker consolidated into a single `celeborn-worker-rs` crate shipping the `celeborn-worker` binary and minimal public embedder facade (`WorkerServer`, `WorkerError`, `StartArgsOutcome`, `run_cli`).
- Side-by-side Apache Celeborn 0.7.0 JVM vs `celeborn-worker-rs` benchmark suite under `benchmarks/`.
- GitHub Actions CI (`Format`, `MSRV`, `Check & Test`, `Supply Chain Audit`, `Cargo Package`) and tag-driven crates.io Trusted Publishing + multi-platform binary Release workflow.

### Changed

- Replaced `quick-xml` escaping and unmaintained `rustls-pemfile` with pure-Rust XML text escaping and `rustls-pki-types` PEM parsing.
- Performance optimizations across disk fetch (`sendfile(2)` + cached FDs), vectored socket writes, lock-free/RwLock storage fast paths, zero-spawn replication dispatch, and reduced hot-path allocations.
