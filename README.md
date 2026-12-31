# celeborn-worker-rs

[![CI](https://github.com/jafreck/celeborn-worker-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/jafreck/celeborn-worker-rs/actions/workflows/ci.yml)
[![Release](https://github.com/jafreck/celeborn-worker-rs/actions/workflows/release.yml/badge.svg)](https://github.com/jafreck/celeborn-worker-rs/actions/workflows/release.yml)
[![Apache Celeborn: 0.7.0](https://img.shields.io/badge/Apache%20Celeborn-0.7.0-orange.svg)](https://github.com/apache/celeborn/releases/tag/v0.7.0)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

A 100% safe-Rust drop-in replacement for the **[Apache Celeborn](https://github.com/apache/celeborn) 0.7.0 Worker**, wire-compatible with unchanged JVM Masters, JVM Workers, and existing Spark, Flink, MapReduce, Tez, and C++ clients.

## Overview

- **100% safe Rust:** `unsafe_code = "forbid"` is enforced across the entire crate, with no JNI or FFI bindings.
- **Protocol-native compatibility:** Works directly with Apache Celeborn 0.7.0 JVM Masters (including 3-node Ratis HA failover), bidirectional JVM↔Rust worker replication, OpenAPI `/api/v1/*` and legacy HTTP endpoints, and Prometheus metrics.
- **Full shuffle & tiered storage:** Supports reduce and map partitions (splits, congestion control, credit-based streams) across Memory, Local Disk, Hadoop HDFS, and S3-compatible object storage.
- **Security & durability:** Includes PKCS#12 mTLS (TLS 1.2 and 1.3), SASL `DIGEST-MD5` authentication and per-application authorization, graceful drain/decommission, and `redb`-backed crash recovery.

## Quickstart

Requires Rust `>= 1.95` when building from source, or grab a prebuilt binary (including static Linux `musl` builds) from [GitHub Releases](https://github.com/jafreck/celeborn-worker-rs/releases) or the container image from GHCR:

```sh
cargo install celeborn-worker-rs --locked
# or run the multi-arch container image (linux/amd64, linux/arm64):
docker run --rm ghcr.io/jafreck/celeborn-worker-rs:latest --version
# or build from source:
cargo build --release --locked --bin celeborn-worker
```

Start the worker against an existing Celeborn 0.7.0 Master:

```sh
celeborn-worker \
  --host 127.0.0.1 \
  --port 9097 \
  --properties-file conf/celeborn-defaults.conf \
  celeborn://127.0.0.1:9097
```

Common options (`celeborn-worker --help`):

- `-h, --host HOST` — Hostname to listen on
- `-p, --port PORT` — Port to listen on (default: random)
- `--internal-port PORT` — Port for internal communication (default: random)
- `--properties-file FILE` — Path to a Celeborn properties file (default: `conf/celeborn-defaults.conf`)
- `-V, --version` — Print `celeborn-worker` and compatible Apache Celeborn version

See [CONTRIBUTING.md](CONTRIBUTING.md) for local development checks and contribution guidelines.

## Migration Provenance

This crate was autonomously migrated from upstream Java/Scala [apache/celeborn](https://github.com/apache/celeborn) `v0.7.0` using **[RewriteAlmostAnything](https://github.com/jafreck/RewriteAlmostAnything)** ([`examples/celeborn-worker`](https://github.com/jafreck/RewriteAlmostAnything/tree/main/examples/celeborn-worker)), then consolidated from its 9 migration units into a single publishable crate.

| Metric | Value |
| --- | --- |
| Upstream baseline | [apache/celeborn](https://github.com/apache/celeborn) `v0.7.0` (`90d79ff96ed`) |
| Java/Scala source scope | 362 files (216 `.java`, 146 `.scala`), 61,357 lines |
| Generated Rust codebase | ~170.1k lines across 64 `.rs` files (`0` `unsafe`) |
| Migration execution | 9 units, 48 tasks, 114 agent calls (`gemini-4-neon-high`), 14h 22m |
| Token usage | 558.4M total (519.7M cached input / 32.4M uncached input / 6.4M output) |
| Verification | 626 Rust unit tests + **53/53** live interop oracle scenarios (JVM Master/Worker, ShuffleClient, Hadoop HDFS, Garage S3) |

## Benchmarks

<!-- BENCHMARKS:START -->
Side-by-side benchmarks ([`benchmarks/`](benchmarks/README.md)) compare `celeborn-worker-rs --release` (`8f55dcf`) against the pinned **Apache Celeborn 0.7.0** JVM Worker through the same unchanged JVM Master and `ShuffleClientImpl` on an Apple M2 Max (12 cores, 64 GiB RAM, `macOS 26.7.3 (25G342)`, OpenJDK `21.0.13.1`, `rustc 1.100.1`). Both workers use identical `worker.properties`, matched **2-thread / `-XX:ActiveProcessorCount=2` cap**, 3 interleaved trials (median reported), external OS private footprint & worker-only CPU accounting, JVM `-Xlog:gc` pause tracking, and 100% per-record CRC32 verification.

### Startup & Idle Footprint

| Metric | JVM Worker (0.7.0) | Rust Worker (`--release`) | Improvement |
| --- | ---: | ---: | ---: |
| **Cold Start** (spawn to registered) | 1,682.5 ms | **47.8 ms** | **35.19x faster** |
| **Idle Private Footprint** (post-registration) | 246.8 MiB | **8.6 MiB** | **28.59x lower** |
| **Idle RSS** (post-registration) | 269.0 MiB | **20.1 MiB** | **13.41x lower** |

### C2-Warmed Steady-State

| Scenario | JVM Push / Fetch (MiB/s) | Rust Push / Fetch (MiB/s) | p99 Latency (JVM vs Rust) | Idle → Peak Footprint (JVM vs Rust) | Worker CPU (s/GiB) | JVM GC |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `reduce_memory` (3c, 0 spill) | **1,974.1** / **3,476.8** | 1,956.0 / 3,212.6 | 30.78 vs **26.23** ms | 244→1,336 vs **8→858 MiB** | 0.99 vs **0.31** | 0 |
| `reduce_disk` (6 GiB wire) | 638.8 / 4,429.4 | **765.6** / **4,644.8** | 10.21 vs **9.50** ms | 246→665 vs **9→150 MiB** | 0.60 vs **0.48** | 0 |
| `map_partition` (credit stream) | 2,611.2 / 2,699.6 | **3,057.3** / **5,397.5** | 1.59 vs **1.54** ms | 243→723 vs **9→181 MiB** | 1.64 vs **0.70** | 4 (29.0ms / max 7.5ms) |
| `high_fanout` (3c, 384 parts) | 889.0 / 2,399.4 | **897.8** / **3,416.0** | 31.35 vs **21.42** ms | 248→702 vs **8→218 MiB** | 1.69 vs **0.82** | 1 (13.5ms / max 13.5ms) |
| `memory_pressure` (512m/1g evict) | 645.8 / 2,301.4 | **669.1** / **3,174.6** | 9.48 vs **9.27** ms | 243→724 vs **9→516 MiB** | 0.67 vs **0.49** | 1 (8.8ms / max 8.8ms) |
| `mixed_rw` (3c push + 3x fetch) | **628.9** / **1,886.6** | 628.6 / 1,885.8 | 22.02 vs **10.55** ms | 248→467 vs **8→100 MiB** | 0.88 vs **0.41** | 0 |
| `replicated_push` (2 workers) | 1,140.4 / 3,332.3 | **1,176.9** / **3,812.9** | 27.14 vs **25.81** ms | 490→1,525 vs **17→1,078 MiB** | 1.33 vs **0.59** | 0 |
| `mixed_interop` (`JVM ↔ Rust`) | — | 1,140.2 / 1,972.5 | 23.55 / 18.78 ms | 259→1,537 MiB (2w) | 0.95 | 0 |

<details>
<summary>Unwarmed worker (cold traffic) results and methodology notes</summary>

With pre-warmed client(s) hitting a freshly spawned worker before C2 JIT tier-up:

| Scenario | JVM Cold Push / Fetch (MiB/s) | Rust Cold Push / Fetch (MiB/s) | Cold p99 (JVM vs Rust) | Cold Peak Footprint (JVM vs Rust) | Cold CPU (s/GiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `reduce_memory` | 804.2 / 589.2 | **2,533.2** / **660.1** | 54.45 vs **14.05** ms | 380 vs **85 MiB** | 5.66 vs **0.42** |
| `reduce_disk` | **661.2** / 3,092.2 | 597.9 / **3,915.3** | 42.23 vs **10.88** ms | 325 vs **44 MiB** | 1.88 vs **0.51** |
| `map_partition` | 1,062.4 / 1,494.5 | **2,704.4** / **4,987.0** | 5.66 vs **1.77** ms | 625 vs **217 MiB** | 3.82 vs **0.77** |
| `high_fanout` | 630.8 / 1,014.8 | **978.1** / **1,910.2** | 108.33 vs **22.97** ms | 410 vs **167 MiB** | 5.01 vs **1.04** |
| `memory_pressure` | **647.8** / 2,224.9 | 622.7 / **3,288.4** | 41.25 vs **8.77** ms | 560 vs **328 MiB** | 1.92 vs **0.50** |
| `mixed_rw` | 461.5 / 1,384.6 | **500.3** / **1,500.8** | 31.01 vs **14.83** ms | 326 vs **72 MiB** | 1.97 vs **0.58** |
| `replicated_push` | 916.8 / 3,187.8 | **1,204.9** / **4,049.3** | 149.06 vs **29.70** ms | 722 vs **180 MiB** | 3.12 vs **0.58** |

Plaintext TCP disk fetches use safe `nix::sys::sendfile::sendfile` (with cached-FD `pread(2)` fallback for TLS). Private footprint measures `ri_phys_footprint` on macOS (`RssAnon + VmSwap` on Linux). In `mixed_interop`, p99 values show `JVM primary -> Rust replica / Rust primary -> JVM replica`. In `mixed_rw`, Push and Fetch rates are sustained concurrent rates over the shared overlap window. Local single-host disk fetches primarily hit the OS page cache, and single-disk APFS flush bursts introduce variance in disk-heavy runs. See [`benchmarks/README.md`](benchmarks/README.md) for full methodology and caveats.

</details>

To reproduce locally (and regenerate this section):

```sh
python3 benchmarks/run.py --setup-baseline             # one-time pinned Celeborn 0.7.0 build
python3 benchmarks/run.py --build-rust --smoke         # quick 8-scenario integrity check
python3 benchmarks/run.py --build-rust --update-readme # full suite + update README.md
```
<!-- BENCHMARKS:END -->

## License

Licensed under the **Apache License, Version 2.0**, matching upstream Apache Celeborn. See [LICENSE](LICENSE) and [NOTICE](NOTICE) for details.
