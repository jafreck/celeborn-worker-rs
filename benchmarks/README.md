# celeborn-worker-rs Performance Benchmarks

Reproducible, apples-to-apples performance benchmarks comparing `celeborn-worker-rs` (`--release`, 100% safe Rust) against the pinned **Apache Celeborn 0.7.0** JVM Worker (`90d79ff96ed26d3ce9ccac0b0d4f653601d73c23`).

## Methodology & Fairness Guarantees

- **Identical Master & Client:** Both workers are driven by the exact same unchanged Apache Celeborn 0.7.0 JVM `Master`, `LifecycleManager`, and `ShuffleClientImpl` running in separate OS processes.
- **Configuration, Thread & Metrics Parity:** Both workers load identical `worker.properties` using sensible production defaults (`celeborn.worker.heartbeat.timeout=120s`, `celeborn.metrics.enabled=true`, 4 push/fetch/replicate I/O threads, 2 RPC I/O threads, 4 flusher threads, 256 KiB flusher buffer, `directMemoryRatioForMemoryFileStorage=0.35` on memory tier, disk monitor disabled, `WARN`-level logging) with matching 2 GiB direct/off-heap memory budgets:
  - JVM Worker: `-Xms512m -Xmx2g -XX:MaxDirectMemorySize=2g -Dio.netty.tryReflectionSetAccessible=true -Dio.netty.allocator.type=pooled` (Netty `EPOLL` by default on Linux, `NIO` on macOS).
  - Rust Worker: `target/release/celeborn-worker` with `CELEBORN_WORKER_OFFHEAP_MEMORY=2g RUST_LOG=warn` and `TOKIO_WORKER_THREADS` matched by default (`4` for single-worker scenarios, `8` for 2-worker replicated push; pass `--tokio-threads auto` to compare unconstrained multi-core scaling).
- **Both Unwarmed (Cold Worker) and C2-Warmed (Steady-State) Results:** Every steady-state scenario isolates worker warmup from client warmup in four phases:
  1. **Client & Master pre-warmup** (`12k-24.5k` RPCs against a throwaway Rust worker that is immediately stopped and cleared from Master).
  2. **Cold (unwarmed) target worker pass** driven by the already C2-warmed `BenchClient` immediately after spawning the brand-new target worker(s), isolating JVM worker JIT tier-up vs Rust's zero-warmup native execution.
  3. **Target worker C2 JIT warmup pass** (`12k-24.5k` RPCs, excluded from both cold and warm timing/CPU/RSS).
  4. **C2-warmed steady-state pass** via explicit `client_warmup_done` / `cold_ready` / `GO_COLD` / `cold_done` / `warmup_done` / `GO` / `measure_done` synchronization.
  In `reduce_memory`, total volume on the target worker across cold (64 MiB) + 16 KiB-record warmup (256 MiB, 16,384 RPCs) + warm (320 MiB) is `640 MiB < 716 MiB` (`0.35 * 2 GiB`), staying 100% in memory under the default `120s` heartbeat timeout.
- **Interleaved Multi-Trial Execution:** Every steady-state scenario runs `3` alternating trials in full mode (`JVM -> Rust`, then `Rust -> JVM`, etc.) and reports **median + IQR** for both cold and warm phases, reducing thermal and SSD write-cache order bias.
- **External Per-Phase Worker-Only Resource Accounting:** Only the worker OS process(es) are measured (never Master or Client), using macOS `proc_pid_rusage(RUSAGE_INFO_V4)` (with Linux `/proc` fallback) at 100 ms intervals for RSS / physical memory footprint plus exact per-phase (`push`, `commit`, `fetch`, `cleanup`) CPU deltas.
- **Exact Per-RPC Latency & Client Overhead Transparency:** `InstrumentedShuffleClient` hooks `PushState.addBatch` / `removeBatch` inside Celeborn's unmodified async Netty `RpcResponseCallback` pipeline (zero polling quantization), and reports client-side CRC fill/verify CPU time separately.
- **Data Integrity & Storage Assertions:** Every fetched record is validated for exact byte count, magic/partition header, per-record `CRC32`, and exact-once `BitSet` coverage. `reduce_memory` asserts `0` disk bytes written; replicated runs verify full persisted byte counts on both workers' storage directories.
- **Scope Caveats:** Single-host local-disk fetches primarily hit the warm OS page cache unless dataset size exceeds host RAM or caches are dropped. Cold-start idle RSS reflects JVM `-Xms512m` heap reservation.

## Workloads

1. **`cold_start`**: Process spawn to registered & available in Master `availableWorkers` (7 alternating runs in full mode, 2 in smoke mode) + post-registration idle RSS.
2. **`reduce_memory`**: Single-worker reduce shuffle on the `MEMORY,HDD` storage tier (asserts 0 disk bytes written).
3. **`reduce_disk`**: Single-worker sustained local-disk reduce shuffle (`ShuffleClientImpl.pushData`, 3 x 1 GiB logical = 6 GiB wire in full mode) with per-phase Push/Fetch CPU efficiency and RSS/footprint tracking.
4. **`reduce_merged`**: Single-worker reduce shuffle using `ShuffleClientImpl.mergeData` + `pushMergedData` (8 KiB records batched into 64 KiB `PushMergedData` frames, matching Spark's primary reduce-shuffle hot path).
5. **`map_partition`**: Single-worker map-partition push (`PUSH_DATA_HAND_SHAKE` / `REGION_START` / pipelined `PushData` / `REGION_FINISH` / `mapPartitionMapperEnd`) + credit-stream fetch (`OPEN_STREAM` / `ReadData` / `READ_ADD_CREDIT`).
6. **`replicated_push`**: 2-worker replicated push (`pushReplicateEnabled=true`, 2 x 1 GiB logical = 4 GiB pushed across primary + replica + 2 GiB fetched = 6 GiB wire in full mode) comparing `jvm_to_jvm`, `rust_to_rust`, and bidirectional `mixed_interop` (`JVM Primary -> Rust Replica` and `Rust Primary -> JVM Replica`).

## Building the Pinned Apache Celeborn 0.7.0 Baseline

By default, `benchmarks/run.py` looks for a built Apache Celeborn `0.7.0` checkout at `benchmarks/.baseline/celeborn` (gitignored):

```sh
git clone https://github.com/apache/celeborn.git benchmarks/.baseline/celeborn
git -C benchmarks/.baseline/celeborn checkout 90d79ff96ed26d3ce9ccac0b0d4f653601d73c23
(cd benchmarks/.baseline/celeborn && ./build/mvn -Pscala-2.12 -DskipTests package test-compile dependency:copy-dependencies -DoutputDirectory=target/scala-2.12/jars)
```

You can also point to an existing built checkout with `--celeborn-source <path>` (or the `CELEBORN_SOURCE` environment variable).

## Usage

Build the release Rust worker binary once:

```sh
cargo build --release --locked --bin celeborn-worker
```

Run fast end-to-end smoke verification:

```sh
python3 benchmarks/run.py --smoke
```

Run the full timed benchmark suite (recommended on a quiet machine):

```sh
python3 benchmarks/run.py
```

Options:
- `--scenarios cold_start reduce_memory reduce_disk reduce_merged map_partition replicated_push` - run a subset of scenarios
- `--trials N` - number of interleaved trials per steady-state scenario (default `3` in full mode, `1` in smoke mode)
- `--tokio-threads match|auto|N` - Rust `TOKIO_WORKER_THREADS` policy (default `match`: 4 single-worker / 8 replicated to match active JVM Netty threads)
- `--jvm-io-mode NIO|EPOLL` - Netty transport mode for JVM worker/client (default `EPOLL` on Linux, `NIO` on macOS)
- `--disable-metrics` - disable `celeborn.metrics.enabled` on both workers (default: enabled, matching production)
- `--celeborn-source <path>` - path to built pinned Apache Celeborn 0.7.0 checkout (default `benchmarks/.baseline/celeborn` or `$CELEBORN_SOURCE`)
- `--rust-bin <path>` - path to `celeborn-worker` binary (default `target/release/celeborn-worker`)
- `--out-dir <path>` - output directory for `results.json` and `report.md`
- `--rebuild-jvm` - force recompiling `benchmarks/jvm/CelebornBench.scala`
