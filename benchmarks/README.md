# celeborn-worker-rs Performance Benchmarks

Reproducible, apples-to-apples performance benchmarks comparing `celeborn-worker-rs` (`--release`, 100% safe Rust) against the pinned **Apache Celeborn 0.7.0** JVM Worker (`90d79ff96ed26d3ce9ccac0b0d4f653601d73c23`).

## Methodology & Fairness Guarantees

- **Identical Master & Client:** Both workers are driven by the exact same unchanged Apache Celeborn 0.7.0 JVM `Master`, `LifecycleManager`, and `ShuffleClientImpl` running in separate OS processes (except `map_partition` credit-stream fetch, which uses a shared custom `BenchFrameSocket` client because Celeborn's credit-stream reader lives in `client-flink`).
- **Global 2-Core Worker Cap (Default) & Thread Parity:** By default (`--worker-cores 2`), each worker process is configured with a matched **2-thread / 2-core budget** so the worker saturates cleanly without saturating a multi-core host machine:
  - **JVM Worker:** `-XX:ActiveProcessorCount=2 -XX:ParallelGCThreads=2 -XX:ConcGCThreads=1` plus `2` push/fetch/replicate/RPC I/O threads and `2` flusher threads; default memory `-Xms512m -Xmx2g -XX:MaxDirectMemorySize=2g -Dio.netty.tryReflectionSetAccessible=true -Dio.netty.allocator.type=pooled` (`-Xms256m -Xmx512m -XX:MaxDirectMemorySize=1g` in `memory_pressure`); unified GC pause logging via `-Xlog:gc`.
  - **Rust Worker:** `target/release/celeborn-worker` with `TOKIO_WORKER_THREADS=2` (default `--tokio-threads match`), `2` flusher threads, `CELEBORN_WORKER_OFFHEAP_MEMORY=2g` (`1g` in `memory_pressure`), and `RUST_LOG=warn`.
  - **Linux Hard Affinity vs macOS:** On Linux hosts with `taskset`, each worker process is automatically pinned to disjoint logical cores from the process's allowed affinity mask (`os.sched_getaffinity`). On macOS, native thread-pool and `-XX:ActiveProcessorCount=2` caps are applied without OS core-pinning or container overhead (background JVM/JIT threads can briefly exceed 100% of 2 cores).
  - Pass `--worker-cores 0` to restore unconstrained 4-thread legacy parity, or `--worker-cores N` for any custom core budget.
- **Both Unwarmed (Cold Worker) and C2-Warmed (Steady-State) Results:** Every steady-state scenario starts one `BenchMaster` and one pre-warmed `BenchClient` pool once per scenario, then runs alternating trials against brand-new target worker processes on fresh ports and temp storage directories:
  1. **Client & Master pre-warmup (once per scenario)** (`12k-24.5k` RPCs against throwaway Rust worker(s) that are immediately stopped and cleared from Master).
  2. **Cold (unwarmed) target worker pass** driven by the already C2-warmed `BenchClient` process(es) immediately after spawning the brand-new target worker(s), isolating JVM worker JIT tier-up vs Rust's zero-warmup native execution.
  3. **Target worker C2 JIT warmup pass** (`12k-24.5k` RPCs, excluded from both cold and warm timing/CPU/RSS/GC).
  4. **C2-warmed steady-state pass** with pre-cleanup disk verification and live `/metrics/prometheus` `MemoryFileStorageSize` sampling before worker teardown.
  In `reduce_memory`, total volume on the target worker across 3 parallel clients — cold (48 MiB) + 16 KiB-record warmup (192 MiB, 12,288 RPCs) + warm (384 MiB) — is `624 MiB < 716 MiB` (`0.35 * 2 GiB`), staying 100% in memory with 0 disk bytes written.
- **Interleaved Multi-Trial Execution:** Every steady-state scenario runs `3` alternating trials in full mode (`JVM -> Rust`, then `Rust -> JVM`, etc.) and reports **median + IQR** for both cold and warm phases, reducing thermal and SSD write-cache order bias.
- **External Per-Phase Worker-Only Resource, GC & Footprint Accounting:** Only the worker OS process(es) are measured (never Master or Client), using macOS `proc_pid_rusage(RUSAGE_INFO_V4)` (`ri_phys_footprint`) and Linux `/proc/<pid>/status` (`RssAnon + VmSwap`) at 100 ms intervals for **Idle -> Peak Private Memory Footprint**, **Runtime Overhead** (`Peak Footprint - Live MemoryFileStorageSize`), exact barrier-synchronized per-phase (`push`, `commit`, `fetch`, `overlap`, `cleanup`) CPU deltas, worker CPU utilization %, and parsed JVM stop-the-world GC pause counts/totals/maxes (`-Xlog:gc`, reported from the representative median trial). In `mixed_rw`, resource/GC sampling is gated tightly to the `overlap_start..overlap_end` window so priming and drain traffic are excluded.
- **Exact Per-RPC Latency (Including Multi-Client Merging):** `InstrumentedShuffleClient` hooks `PushState.addBatch` / `removeBatch` inside Celeborn's unmodified async Netty `RpcResponseCallback` pipeline (zero polling quantization). In multi-client scenarios, raw nanosecond samples from every client process are merged into exact cluster-wide `p50`/`p95`/`p99`/`p99.9`/`max` percentiles.
- **Data Integrity & Storage Assertions:** Every fetched record is validated for exact byte count, magic/partition header, per-record `CRC32`, and exact-once `BitSet` coverage. `reduce_memory` asserts `0` disk bytes written; replicated runs verify full persisted byte counts on both workers' storage directories.
- **Scope Caveats:** Single-host local-disk fetches primarily hit the warm OS page cache unless dataset size exceeds host RAM or caches are dropped. Cold-start idle footprint reflects JVM `-Xms512m` heap reservation.

## Workloads

### Standard Profile (`--profile standard`)

1. **`cold_start`**: Process spawn to registered & available in Master `availableWorkers` (7 alternating runs in full mode, 2 in smoke mode) + post-registration idle RSS.
2. **`reduce_memory`**: Single-worker reduce shuffle on the `MEMORY,HDD` storage tier with **3 parallel `BenchClient` processes** (384 MiB pushed + 384 MiB fetched in full mode; asserts 0 disk bytes written).
3. **`reduce_disk`**: Single-worker sustained local-disk reduce shuffle (`ShuffleClientImpl.pushData`, 3 x 1 GiB logical = 6 GiB wire in full mode) with per-phase Push/Fetch CPU efficiency and RSS/footprint tracking.
4. **`map_partition`**: Single-worker map-partition push (`PUSH_DATA_HAND_SHAKE` / `REGION_START` / pipelined `PushData` via Celeborn's `TransportClient` with pooled frame buffers / `REGION_FINISH` / `mapPartitionMapperEnd`) + credit-stream fetch (`OPEN_STREAM` / `ReadData` / `READ_ADD_CREDIT` via `BenchFrameSocket`).
5. **`replicated_push`**: 2-worker replicated push (`pushReplicateEnabled=true`, 2 x 1 GiB logical = 4 GiB pushed across primary + replica + 2 GiB fetched = 6 GiB wire in full mode) comparing `jvm_to_jvm`, `rust_to_rust`, and bidirectional `mixed_interop` (`JVM Primary -> Rust Replica` and `Rust Primary -> JVM Replica`).

### Scale & Stress Profile (`--profile scale`)

Designed to saturate a 2-core worker's CPU and memory subsystem (exposing CPU saturation throughput, per-partition memory overhead, GC tail-latency spikes, and runtime memory overhead) while keeping total load modest on a multi-core host:

6. **`high_fanout`**: **3 parallel `BenchClient` processes** × 128 partitions (**384 concurrent active partitions**), 4 KiB records merged into **32 KiB `PushMergedData` frames** (2.25 GiB wire in full mode). Drives high partition-writer fan-out and RPC load against the 2-core worker.
7. **`memory_pressure`**: **Tight memory budget & live eviction** (JVM `-Xms256m -Xmx512m -XX:MaxDirectMemorySize=1g` vs Rust `CELEBORN_WORKER_OFFHEAP_MEMORY=1g`) with `MEMORY,SSD,HDD` storage tier (`directMemoryRatioForMemoryFileStorage=0.25`, 256 MiB memory cap, `memoryFileStorage.maxFileSize=4m`, `storagePolicy.evictPolicy=MEMORY,SSD`). Two parallel clients stream **3 GiB pushed + 3 GiB fetched (6 GiB wire)** across 64 active partitions per iteration (16 MiB/partition), forcing every partition to start in `MEMORY`, hit `4 MiB`, and evict `MEMORY -> SSD` mid-write (asserted via `EvictedFileCount > 0`).
8. **`mixed_rw`**: **Concurrent Push + Fetch** with **3 parallel clients** × 32 partitions (96 active partitions, 32 KiB merged frames) pipelining overlapping shuffles (pushing shuffle `N` while simultaneously running 3 verified fetch passes of shuffle `N-1`, 576 MiB pushed + 1,728 MiB fetched = 2.25 GiB concurrent bidirectional wire), exercising push/fetch CPU contention and tail latency under active read load. Push and Fetch throughputs are reported over the shared overlap window.

## Building the Pinned Apache Celeborn 0.7.0 Baseline

One-command automated setup (clones pinned Apache Celeborn `0.7.0` at `90d79ff96ed26d3ce9ccac0b0d4f653601d73c23` into gitignored `benchmarks/.baseline/celeborn` and runs the JDK 21-compatible two-step Maven build):

```sh
python3 benchmarks/run.py --setup-baseline
```

Or manually:

```sh
git clone https://github.com/apache/celeborn.git benchmarks/.baseline/celeborn
git -C benchmarks/.baseline/celeborn checkout 90d79ff96ed26d3ce9ccac0b0d4f653601d73c23
(cd benchmarks/.baseline/celeborn && \
  ./build/mvn -DskipTests -Dspotless.check.skip=true -T 4 install -pl worker,master,client,service,common,spi -am && \
  ./build/mvn -DskipTests dependency:copy-dependencies -DoutputDirectory=target/scala-2.12/jars -pl worker)
```

You can also point to an existing built checkout with `--celeborn-source <path>` (or the `CELEBORN_SOURCE` environment variable).

## Usage

Run fast end-to-end smoke verification across all 8 scenarios (building a fresh `--release` binary first):

```sh
python3 benchmarks/run.py --build-rust --smoke
```

Run the full timed benchmark suite and automatically regenerate the root `README.md` benchmark tables:

```sh
python3 benchmarks/run.py --build-rust --update-readme
```

Compare two benchmark runs (e.g., before/after a performance PR):

```sh
python3 benchmarks/run.py --compare benchmarks/results/<base>/results.json benchmarks/results/<head>/results.json
```

Re-render `report.md` and/or root `README.md` from an existing `results.json` without re-running:

```sh
python3 benchmarks/run.py --render-only benchmarks/results/<run>/results.json --update-readme
```

Options:
- `--setup-baseline` - clone and build pinned Apache Celeborn 0.7.0 into `benchmarks/.baseline/celeborn` and exit
- `--build-rust` - run `cargo build --release --locked --bin celeborn-worker` before benchmarking
- `--update-readme` - regenerate the `<!-- BENCHMARKS:START/END -->` section in root `README.md` (full runs only)
- `--render-only <results.json>` - re-render `report.md` (and root `README.md` with `--update-readme`) from a saved `results.json`
- `--compare <base.json> <head.json>` - print a Markdown before/after regression diff table between two `results.json` files
- `--profile all|standard|scale` - scenario preset to run when `--scenarios` is omitted (default: `all`)
- `--scenarios cold_start reduce_memory reduce_disk map_partition replicated_push high_fanout memory_pressure mixed_rw` - run a subset of scenarios
- `--worker-cores N` - pin/cap each worker process to `N` cores globally (default `2`; `0` disables core capping and uses 4-thread legacy parity)
- `--client-procs N` - override the number of parallel `BenchClient` processes across steady-state scenarios
- `--trials N` - number of interleaved trials per steady-state scenario (default `3` in full mode, `1` in smoke mode)
- `--tokio-threads match|auto|N` - Rust `TOKIO_WORKER_THREADS` policy (default `match`: matches `--worker-cores`)
- `--jvm-io-mode NIO|EPOLL` - Netty transport mode for JVM worker/client (default `EPOLL` on Linux, `NIO` on macOS)
- `--disable-metrics` - disable `celeborn.metrics.enabled` on both workers (default: enabled, matching production)
- `--celeborn-source <path>` - path to built pinned Apache Celeborn 0.7.0 checkout (default `benchmarks/.baseline/celeborn` or `$CELEBORN_SOURCE`)
- `--rust-bin <path>` - path to `celeborn-worker` binary (default `target/release/celeborn-worker`)
- `--out-dir <path>` - output directory for `results.json` and `report.md`
- `--rebuild-jvm` - force recompiling `benchmarks/jvm/CelebornBench.scala`
