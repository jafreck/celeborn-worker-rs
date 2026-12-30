# Changelog

All notable changes to `celeborn-worker-rs` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
independently while advertising the compatible upstream [Apache Celeborn](https://github.com/apache/celeborn)
protocol version for each release.

## [Unreleased]

## [0.1.0] - Unreleased

Tracks upstream **Apache Celeborn `0.7.0`** (`90d79ff96ed`).

### Added

- 100% safe-Rust (`unsafe_code = "forbid"`) drop-in replacement for the Apache Celeborn 0.7.0 Worker shipping the `celeborn-worker` binary and minimal public embedder facade.
- `-V` / `--version` CLI flag reporting both the `celeborn-worker` crate version and the compatible Apache Celeborn version (`0.7.0`).
- Side-by-side Apache Celeborn 0.7.0 JVM vs `celeborn-worker-rs` benchmark suite under `benchmarks/`.
- GitHub Actions CI (`Format`, `MSRV`, `Check & Test`, `Supply Chain Audit`, `Cargo Package`) and tag-driven crates.io Trusted Publishing + multi-platform GitHub Release workflow with build provenance attestations.

### Changed

- Performance optimizations across disk fetch (`sendfile(2)` + cached FDs), vectored socket writes, lock-free/`RwLock` storage fast paths, zero-spawn replication dispatch, and reduced hot-path allocations.
- Modernized dependencies and supply-chain posture (`jiff`, `saphyr`, `rustls-pki-types`, `reqwest` 0.13, `std::sync::{LazyLock, OnceLock}`), plus vendored protobuf definitions so builds do not require `protoc`.
