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

Requires Rust `>= 1.90` (2021 edition) and `protoc` (for `prost-build`).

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

## Performance Benchmarks

Side-by-side benchmarks ([`benchmarks/`](benchmarks/README.md)) drive both `celeborn-worker-rs` (`--release`, `unsafe_code = "forbid"`) and the pinned **Apache Celeborn 0.7.0** JVM Worker (`90d79ff96ed2`) through the exact same unchanged JVM `Master`, `LifecycleManager`, and `ShuffleClientImpl` on an Apple M2 Max (12 cores, 64 GiB RAM, macOS arm64, OpenJDK 21.0.13, `rustc 1.100.1`). Both workers share identical production-default `worker.properties` (`celeborn.metrics.enabled=true`, `120s` heartbeat timeout, `0.35` memory-tier ratio, 2 GiB off-heap/direct-memory budget, `WARN` logging), matched active worker threads (`--tokio-threads match`: 4 single-worker / 8 replicated), interleaved 3-trial medians, external OS worker-only RSS and per-phase CPU accounting, and 100% per-record CRC32 + exact-once BitSet verification.

To isolate worker warmup from client warmup, each trial pre-warms the JVM `BenchClient` and `BenchMaster` against a throwaway worker, swaps in a freshly started target worker for the **Cold** pass, and then runs an explicit C2-JIT warmup pass before measuring the **Warm** pass.

### Startup & Idle Footprint (7 Alternating Runs, Median)

| Metric | JVM Worker (0.7.0) | Rust Worker (`--release`) | Rust vs JVM |
| --- | ---: | ---: | ---: |
| **Cold Start** (spawn to registered) | 1,839.6 ms (IQR 102.3) | 55.2 ms (IQR 33.1) | **33.3x faster** |
| **Post-Registration Idle RSS** | 313.6 MiB | 20.0 MiB | **15.7x lower** |

### C2-Warmed Steady-State (3 Interleaved Trials, Median)

| Scenario | JVM Push / Fetch (MiB/s) | Rust Push / Fetch (MiB/s) | p99 Latency (JVM vs Rust) | Peak RSS (JVM vs Rust) | Worker CPU Push / Fetch (s/GiB, JVM vs Rust) |
| --- | ---: | ---: | ---: | ---: | ---: |
| **`reduce_memory`** (`MEMORY,HDD`, 640 MiB wire, 0 disk spill) | 875.0 / 785.2 | **881.6 / 835.7** | 18.75 vs **18.43 ms** | 1,336.3 vs **803.1 MiB** (**1.66x lower**) | `0.86 / 0.98` vs **`0.63 / 0.48`** (**1.37x / 2.04x less**) |
| **`reduce_disk`** (`pushData`, 6 GiB wire) | 648.0 / 3,228.6 | **661.0 / 3,518.1** | 14.74 vs **12.05 ms** | 878.9 vs **424.6 MiB** (**2.07x lower**) | `1.24 / 0.30` vs **`1.13 / 0.21`** (**1.10x / 1.43x less**) |
| **`reduce_merged`** (`PushMergedData`, 3 GiB wire) | 612.6 / 2,091.5 | **623.5 / 2,408.9** | 25.03 vs **18.77 ms** | 737.0 vs **216.5 MiB** (**3.40x lower**) | `1.74 / 0.35` vs **`1.39 / 0.27`** (**1.25x / 1.30x less**) |
| **`map_partition`** (credit stream, 1.5 GiB wire) | 2,582.5 / 3,316.8 | **2,610.5 / 5,357.7** | **1.53** vs 1.67 ms | 922.7 vs **583.8 MiB** (**1.58x lower**) | `1.14 / 1.42` vs **`0.83 / 0.70`** (**1.37x / 2.03x less**) |
| **`replicated_push`** (2 workers, 4 GiB rep) | **1,191.4** / 540.5 | 1,189.9 / **825.3** | 38.20 vs **26.55 ms** | 2,543.1 vs **2,012.9 MiB** (**1.26x lower**) | `1.44 / 1.48` vs **`0.98 / 1.04`** (**1.47x / 1.42x less**) |
| **`mixed_interop`** (`JVM <-> Rust`, 32,768 RPCs) | - | 1,188.7 / 651.8 | `rust->jvm` 31.32 ms / `jvm->rust` 39.83 ms | 2,190.9 MiB (2 workers) | `1.30 / 1.19` (`replicaDisk=PASS`) |

### Unwarmed Worker / Cold Traffic (Pre-Warmed Client, 3 Interleaved Trials, Median)

| Scenario | JVM Cold Push / Fetch (MiB/s) | Rust Cold Push / Fetch (MiB/s) | Cold p99 (JVM vs Rust) | Cold Peak RSS (JVM vs Rust) | Cold CPU Push / Fetch (s/GiB, JVM vs Rust) |
| --- | ---: | ---: | ---: | ---: | ---: |
| **`reduce_memory`** | 780.1 / 759.0 | **884.8 / 876.3** (**1.13x / 1.15x**) | 38.04 vs **14.96 ms** | 477.2 vs **174.8 MiB** (**2.73x lower**) | `5.71 / 2.99` vs **`0.51 / 0.49`** (**11.20x / 6.10x less**) |
| **`reduce_disk`** | **695.9** / 3,242.8 | 652.5 / **3,678.2** (0.94x / **1.13x**) | 37.17 vs **16.25 ms** | 428.8 vs **62.6 MiB** (**6.85x lower**) | `4.48 / 0.88` vs **`0.94 / 0.21`** (**4.77x / 4.19x less**) |
| **`reduce_merged`** | 553.3 / 1,121.0 | **638.2 / 1,621.4** (**1.15x / 1.45x**) | 68.72 vs **25.20 ms** | 487.9 vs **86.1 MiB** (**5.67x lower**) | `7.63 / 1.53` vs **`1.19 / 0.28`** (**6.41x / 5.46x less**) |
| **`map_partition`** | 982.4 / 1,529.3 | **2,305.8 / 4,548.1** (**2.35x / 2.97x**) | 6.00 vs **1.83 ms** | 700.4 vs **409.2 MiB** (**1.71x lower**) | `5.39 / 4.51` vs **`0.87 / 0.80`** (**6.20x / 5.64x less**) |
| **`replicated_push`** | 677.9 / **1,316.0** | **1,219.1** / 1,291.1 (**1.80x** / 0.98x) | 190.45 vs **29.20 ms** (**6.52x lower**) | 996.4 vs **251.7 MiB** (**3.96x lower**) | `4.98 / 2.62` vs **`1.12 / 0.46`** (**4.45x / 5.70x less**) |

> **Methodology notes:** Plaintext TCP local-disk fetches use safe `nix::sys::sendfile::sendfile` (keeping `unsafe_code = "forbid"` across the entire `celeborn-worker-rs` crate, with cached-FD `pread(2)` fallback for TLS and generic streams). Local single-host disk fetches primarily hit the warm OS page cache unless dataset size exceeds host RAM or caches are dropped, and single-disk APFS flush bursts introduce run-to-run variance in disk-heavy metrics (especially `reduce_disk` cold push IQR `299.2 MiB/s` and warm fetch IQR `1,607.0 MiB/s`). In `reduce_memory`, the harness asserts zero bytes spilled to disk across every trial under production defaults (`0.35` memory-tier ratio, `120s` heartbeat timeout).

Reproduce locally:

```sh
cargo build --release --locked --bin celeborn-worker
python3 benchmarks/run.py --smoke   # fast end-to-end integrity check
python3 benchmarks/run.py           # full 3-trial Cold + C2-warmed suite
```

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
