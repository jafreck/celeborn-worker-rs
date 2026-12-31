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

Side-by-side benchmarks ([`benchmarks/`](benchmarks/README.md)) compare `celeborn-worker-rs --release` against the pinned **Apache Celeborn 0.7.0** JVM Worker through the same unchanged JVM Master and `ShuffleClientImpl` on an Apple M2 Max (12 cores, 64 GiB RAM, macOS arm64, OpenJDK 21, `rustc 1.100.1`). Both workers use identical production defaults, matched worker thread counts, 3 interleaved trials (median reported), external OS worker-only RSS/CPU accounting, and 100% per-record CRC32 verification.

### Startup & Idle Footprint

| Metric | JVM Worker (0.7.0) | Rust Worker (`--release`) | Improvement |
| --- | ---: | ---: | ---: |
| **Cold Start** (spawn to registered) | 1,839.6 ms | **55.2 ms** | **33.3x faster** |
| **Idle RSS** (post-registration) | 313.6 MiB | **20.0 MiB** | **15.7x lower** |

### C2-Warmed Steady-State

| Scenario | JVM Push / Fetch (MiB/s) | Rust Push / Fetch (MiB/s) | p99 Latency (JVM vs Rust) | Peak RSS (JVM vs Rust) | Worker CPU Push / Fetch (s/GiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `reduce_memory` (640 MiB, 0 spill) | 875.0 / 785.2 | **881.6 / 835.7** | 18.75 vs **18.43 ms** | 1,336 vs **803 MiB** | `0.86 / 0.98` vs **`0.63 / 0.48`** |
| `reduce_disk` (6 GiB wire) | 648.0 / 3,228.6 | **661.0 / 3,518.1** | 14.74 vs **12.05 ms** | 879 vs **425 MiB** | `1.24 / 0.30` vs **`1.13 / 0.21`** |
| `reduce_merged` (3 GiB wire) | 612.6 / 2,091.5 | **623.5 / 2,408.9** | 25.03 vs **18.77 ms** | 737 vs **217 MiB** | `1.74 / 0.35` vs **`1.39 / 0.27`** |
| `map_partition` (1.5 GiB wire) | 2,582.5 / 3,316.8 | **2,610.5 / 5,357.7** | **1.53** vs 1.67 ms | 923 vs **584 MiB** | `1.14 / 1.42` vs **`0.83 / 0.70`** |
| `replicated_push` (2 workers, 4 GiB) | **1,191.4** / 540.5 | 1,189.9 / **825.3** | 38.20 vs **26.55 ms** | 2,543 vs **2,013 MiB** | `1.44 / 1.48` vs **`0.98 / 1.04`** |
| `mixed_interop` (`JVM ↔ Rust`) | — | 1,188.7 / 651.8 | 31.32 / 39.83 ms | 2,191 MiB (2 workers) | `1.30 / 1.19` |

<details>
<summary>Unwarmed worker (cold traffic) results and methodology notes</summary>

With a pre-warmed client hitting a freshly spawned worker before C2 JIT tier-up:

| Scenario | JVM Cold Push / Fetch (MiB/s) | Rust Cold Push / Fetch (MiB/s) | Cold p99 (JVM vs Rust) | Cold Peak RSS (JVM vs Rust) | Cold CPU Push / Fetch (s/GiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `reduce_memory` | 780.1 / 759.0 | **884.8 / 876.3** | 38.04 vs **14.96 ms** | 477 vs **175 MiB** | `5.71 / 2.99` vs **`0.51 / 0.49`** |
| `reduce_disk` | **695.9** / 3,242.8 | 652.5 / **3,678.2** | 37.17 vs **16.25 ms** | 429 vs **63 MiB** | `4.48 / 0.88` vs **`0.94 / 0.21`** |
| `reduce_merged` | 553.3 / 1,121.0 | **638.2 / 1,621.4** | 68.72 vs **25.20 ms** | 488 vs **86 MiB** | `7.63 / 1.53` vs **`1.19 / 0.28`** |
| `map_partition` | 982.4 / 1,529.3 | **2,305.8 / 4,548.1** | 6.00 vs **1.83 ms** | 700 vs **409 MiB** | `5.39 / 4.51` vs **`0.87 / 0.80`** |
| `replicated_push` | 677.9 / **1,316.0** | **1,219.1** / 1,291.1 | 190.45 vs **29.20 ms** | 996 vs **252 MiB** | `4.98 / 2.62` vs **`1.12 / 0.46`** |

Plaintext TCP disk fetches use safe `nix::sys::sendfile::sendfile` (with cached-FD `pread(2)` fallback for TLS). Local single-host disk fetches primarily hit the OS page cache, and single-disk APFS flush bursts introduce variance in disk-heavy runs. See [`benchmarks/README.md`](benchmarks/README.md) for full methodology and caveats.

</details>

To reproduce locally:

```sh
cargo build --release --locked --bin celeborn-worker
python3 benchmarks/run.py --smoke   # quick integrity check
python3 benchmarks/run.py           # full Cold + C2-warmed suite
```

## License

Licensed under the **Apache License, Version 2.0**, matching upstream Apache Celeborn. See [LICENSE](LICENSE) and [NOTICE](NOTICE) for details.
