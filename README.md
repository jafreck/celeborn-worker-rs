# celeborn-worker-rs

[![CI](https://github.com/jafreck/celeborn-worker-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/jafreck/celeborn-worker-rs/actions/workflows/ci.yml)
[![Release](https://github.com/jafreck/celeborn-worker-rs/actions/workflows/release.yml/badge.svg)](https://github.com/jafreck/celeborn-worker-rs/actions/workflows/release.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

A 100% safe-Rust (`unsafe_code = "forbid"`) drop-in replacement for the **[Apache Celeborn](https://github.com/apache/celeborn) 0.7.0 Worker**, wire-compatible with unchanged JVM Masters, JVM Workers, and shipped Spark, Flink, MapReduce, Tez, and C++ clients.

Migrated autonomously from upstream Java/Scala [apache/celeborn](https://github.com/apache/celeborn) `v0.7.0` using [Rewrite Almost Anything (RAA)](https://github.com/jafreck/RewriteAlmostAnything) and verified against a 53-scenario live interoperability oracle exercising the pinned Celeborn 0.7.0 JVM Master, JVM Worker, ShuffleClient, Hadoop HDFS, and Garage S3.

## Highlights

- **100% safe Rust:** `unsafe_code = "forbid"` enforced across the entire crate — zero `unsafe` blocks, zero JNI/FFI bindings.
- **Protocol-native interoperability:** Wire-compatible with unchanged Apache Celeborn 0.7.0 JVM Masters (including 3-node Ratis HA failover), JVM Workers (bidirectional primary↔replica replication), and Java/C++ shuffle clients.
- **Full Worker subsystem coverage:**
  - Reduce and map partitions (ordinary and merged push, multi-subpartition segment-granular streaming, chunk/range/batch-open/local-shuffle fetch, credit-based backpressure)
  - Soft and hard splits, epoch rotation, `PushMergedData` split reporting, and congestion control (`PRIMARY_CONGESTED` / `REPLICA_CONGESTED` / heartbeat `highWorkload`)
  - Tiered storage: Memory, Local Disk (with external merge sort & index caching), Hadoop HDFS (`hdfs-native`), and S3-compatible object storage (SigV4 multipart upload, abort on destroy, expiry cleanup)
  - Security: PKCS#12 mTLS (TLSv1.3 & TLSv1.2) across RPC, push, fetch, and replication transports, plus SASL `DIGEST-MD5` authentication and per-application authorization
  - Crash recovery & lifecycle: `redb`-backed committed file metadata surviving `SIGKILL`, graceful drain, decommission/recommission, and Master re-registration
  - Observability: OpenAPI `/api/v1/*` REST endpoints, legacy HTTP endpoints, and Prometheus metrics

## Quickstart

Requires Rust `>= 1.89` (2021 edition) and `protoc` (for `prost-build`).

Install from crates.io (once published) or build the release worker binary from source:

```sh
cargo install celeborn-worker-rs --locked
# or build from source:
cargo build --release --locked --bin celeborn-worker
```

Run against an existing Celeborn 0.7.0 Master:

```sh
./target/release/celeborn-worker \
  --host 127.0.0.1 \
  --port 9097 \
  --properties-file conf/celeborn-defaults.conf \
  celeborn://127.0.0.1:9097
```

CLI options (`celeborn-worker --help`):

- `-h HOST, --host HOST` — Hostname to listen on
- `-p PORT, --port PORT` — Port to listen on (default: random)
- `--internal-port PORT` — Port for internal communication (default: random)
- `--properties-file FILE` — Path to a custom Celeborn properties file (default: `conf/celeborn-defaults.conf`)

## Module Architecture

Consolidated from its 9 modular migration units into a single `celeborn-worker-rs` crate shipping the `celeborn-worker` binary and a minimal public embedder facade (`WorkerServer`, `WorkerError`, `StartArgsOutcome`, `run_cli`), with internal subsystems encapsulated as `pub(crate)` modules:

| Module | Purpose |
| --- | --- |
| `proto` | Protobuf definitions (`TransportMessages.proto`) and core domain/file-metadata types |
| `common` | `CelebornConf`, configuration parsing, utilities, signal handling, and shared primitives |
| `metrics` | Metrics registry, counters/gauges/timers, wildcard config, and Prometheus exposition |
| `transport` | Netty-compatible framed TCP transport, PKCS#12 mTLS (`rustls`), SASL `DIGEST-MD5`, client/server pools |
| `rpc` | `NettyRpcEnv`, Java/V2 serialization, RPC endpoints, Master client, and Ratis HA failover |
| `storage` | Memory/disk/HDFS/S3 tiered writers, device flushers, external sorter, `redb` commit metadata recovery |
| `fetch` | `FetchHandler`, chunk/sub-range/bitmap reads, map-partition credit streams, and stream lifecycle |
| `http` | Axum HTTP server implementing OpenAPI `/api/v1/*`, legacy worker routes, and `/metrics/prometheus` |
| `worker` | Top-level `Worker` coordinator, `PushDataHandler`, `Controller`, lifecycle/drain, and CLI entrypoint |

## Migration Provenance ([RAA](https://github.com/jafreck/RewriteAlmostAnything))

This repository was generated end-to-end by **[Rewrite Almost Anything (RAA)](https://github.com/jafreck/RewriteAlmostAnything)** using the Celeborn Worker migration configuration ([`examples/celeborn-worker`](https://github.com/jafreck/RewriteAlmostAnything/tree/main/examples/celeborn-worker)), then consolidated from its 9 modular migration units into a single publishable `celeborn-worker-rs` crate.

### Migration Statistics

| Metric | Value |
| --- | --- |
| Upstream source | [apache/celeborn](https://github.com/apache/celeborn) `v0.7.0` (`90d79ff96ed26d3ce9ccac0b0d4f653601d73c23`) |
| Java/Scala source scope | 362 files (216 `.java`, 146 `.scala`), 61,357 lines |
| Generated Rust codebase | ~170.1k lines across 9 crates and 64 `.rs` files (`0` `unsafe`, `unsafe_code = "forbid"`) |
| Migration plan & execution | 9 units, 48 tasks, 13 Git checkpoints |
| Model & runtime | `gemini-4-neon-high` (effort `high`, Antigravity runtime, concurrency 8) |
| Agent calls | 114 calls (3 passing finalization repairs across 9 total finalization repair attempts) |
| Tokens spent | 558.4M total (552.0M input [519.7M cached, 32.4M uncached] / 6.4M output) |
| Active migration duration | 14h 22m 46s |
| Rust unit tests | 625 passed |
| Live interoperability oracle | **53/53 scenarios passed** |

### Live Interoperability Oracle Coverage

All 53 live oracle scenarios passed against pinned Apache Celeborn 0.7.0 JVM binaries, Hadoop HDFS, and Garage S3:

- **Core transport & shuffle:** framed/coalesced TCP, V2 C++ serde, packed `ReserveSlots`, reduce push/merge/commit/sort/sub-range/RoaringBitmap fetch, multi-attempt preservation, soft/hard splits, map-partition credit streams, and `MemoryManager` pause/resume backpressure
- **Replication & mixed-cluster interop:** 2-worker primary→replica replication, bidirectional mixed JVM↔Rust replication (plain, split, and TLSv1.3) with replica parity and primary-kill failover in both directions
- **Security & HA:** PKCS#12 mTLS (TLSv1.3 & TLSv1.2) negative/positive tests, SASL `DIGEST-MD5` authN + cross-app authZ + secret revocation, combined TLS+SASL, and 3-node Ratis HA Master failover
- **Tiered remote storage:** 6 Hadoop HDFS scenarios and 5 Garage S3 SigV4 multipart scenarios (reduce/map push, memory→remote eviction, range bitmap + replication, destroy/abort, expiry cleanup, and `SIGKILL` crash recovery)
- **Lifecycle & durability:** `SIGKILL` `redb` crash recovery, graceful drain, decommission/recommission, Master re-registration, OpenAPI `/api/v1/*` + Prometheus invariants, and sustained load (1,040 MiB/s replicated push at 9 ms p99; 695 MiB/s fetch; zero FD leaks)

## Development

```sh
cargo fmt --all --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --locked
cargo package --locked
```

## License

Licensed under the **Apache License, Version 2.0**, matching upstream Apache Celeborn. See [LICENSE](LICENSE) and [NOTICE](NOTICE) for full license and attribution details.
