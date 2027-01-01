#!/usr/bin/env python3
"""Honest, apples-to-apples performance benchmark runner for celeborn-worker-rs
vs. pinned Apache Celeborn 0.7.0 JVM Worker.

Both workers are driven through the exact same unchanged Apache Celeborn 0.7.0
JVM Master and JVM ShuffleClientImpl / LifecycleManager.
"""

from __future__ import annotations

import argparse
import atexit
import ctypes
import datetime as dt
import json
import math
import os
import platform
import queue
import re
import shutil
import signal
import socket
import statistics
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
DEFAULT_CELEBORN_SOURCE = (
    Path(os.environ["CELEBORN_SOURCE"])
    if "CELEBORN_SOURCE" in os.environ
    else SCRIPT_DIR / ".baseline" / "celeborn"
)
DEFAULT_RUST_BIN = REPO_ROOT / "target" / "release" / "celeborn-worker"
BUILD_CLASSES_DIR = SCRIPT_DIR / ".build" / "classes"
SCALA_SRC = SCRIPT_DIR / "jvm" / "CelebornBench.scala"
LOG4J_QUIET = SCRIPT_DIR / "jvm" / "log4j2-quiet.xml"

SCALA_VERSION = "2.12.18"
PINNED_CELEBORN_COMMIT = "90d79ff96ed26d3ce9ccac0b0d4f653601d73c23"

COMMON_JVM_MODULE_FLAGS = [
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens=java.base/java.io=ALL-UNNAMED",
    "--add-opens=java.base/java.net=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
    "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED",
    "--add-exports=java.base/jdk.internal.misc=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
    "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
    "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
    "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED",
]

DEFAULT_WORKER_CORES = 2

JVM_WORKER_BASE_FLAGS = [
    "-Dio.netty.tryReflectionSetAccessible=true",
    "-Dio.netty.allocator.type=pooled",
    "-Dio.netty.handler.ssl.defaultEndpointVerificationAlgorithm=NONE",
    *COMMON_JVM_MODULE_FLAGS,
]

JVM_MASTER_FLAGS = ["-Xms512m", "-Xmx1g", *COMMON_JVM_MODULE_FLAGS]

JVM_CLIENT_FLAGS = [
    "-Xms256m",
    "-Xmx2g",
    "-XX:MaxDirectMemorySize=1g",
    "-Dio.netty.tryReflectionSetAccessible=true",
    "-Dio.netty.allocator.type=pooled",
    *COMMON_JVM_MODULE_FLAGS,
]

SHARED_WORKER_TUNING_BASE = {
    "celeborn.worker.flusher.buffer.size": "256k",
    "celeborn.worker.disk.monitor.enabled": "false",
    "celeborn.metrics.enabled": "true",
    "celeborn.metrics.conf.*.sink.prometheusServlet.class": "org.apache.celeborn.common.metrics.sink.PrometheusServlet",
    "celeborn.port.maxRetry": "0",
    "celeborn.worker.register.timeout": "60s",
    "celeborn.worker.heartbeat.timeout": "2s",
    "celeborn.worker.directMemoryRatioToPauseReceive": "0.85",
    "celeborn.worker.directMemoryRatioToPauseReplicate": "0.95",
    "celeborn.worker.directMemoryRatioToResume": "0.50",
    "celeborn.worker.partitionSorter.directMemoryRatioThreshold": "0.60",
    "celeborn.worker.directMemoryRatioForReadBuffer": "0.10",
    "celeborn.worker.graceful.shutdown.enabled": "false",
}

DEFAULT_JVM_WORKER_MEM = {"xms": "512m", "xmx": "2g", "direct": "2g"}

RUST_WORKER_ENV = {
    "CELEBORN_WORKER_OFFHEAP_MEMORY": "2g",
    "RUST_LOG": "warn",
}


def default_jvm_io_mode() -> str:
    return "EPOLL" if platform.system() == "Linux" else "NIO"


def build_shared_worker_tuning(worker_cores: int) -> dict[str, str]:
    """Builds thread-matched worker.properties shared identically by JVM and Rust workers."""
    io_threads = worker_cores if worker_cores > 0 else 4
    rpc_threads = min(2, worker_cores) if worker_cores > 0 else 2
    flusher_threads = worker_cores if worker_cores > 0 else 4
    return {
        **SHARED_WORKER_TUNING_BASE,
        "celeborn.worker.push.io.threads": str(io_threads),
        "celeborn.worker.fetch.io.threads": str(io_threads),
        "celeborn.worker.replicate.io.threads": str(io_threads),
        "celeborn.worker.rpc.io.threads": str(rpc_threads),
        "celeborn.worker.flusher.threads": str(flusher_threads),
        "celeborn.worker.flusher.hdd.threads": str(flusher_threads),
        "celeborn.worker.flusher.ssd.threads": str(flusher_threads),
    }


def build_jvm_worker_flags(
    worker_cores: int,
    jvm_mem: dict[str, str] | None = None,
    gc_log_path: Path | None = None,
) -> list[str]:
    mem = {**DEFAULT_JVM_WORKER_MEM, **(jvm_mem or {})}
    flags = [
        f"-Xms{mem['xms']}",
        f"-Xmx{mem['xmx']}",
        f"-XX:MaxDirectMemorySize={mem['direct']}",
    ]
    if worker_cores > 0:
        flags.extend([
            f"-XX:ActiveProcessorCount={worker_cores}",
            f"-XX:ParallelGCThreads={worker_cores}",
            f"-XX:ConcGCThreads={max(1, worker_cores // 2)}",
        ])
    if gc_log_path is not None:
        flags.append(f"-Xlog:gc:file={gc_log_path}:uptime,level,tags")
    flags.extend(JVM_WORKER_BASE_FLAGS)
    return flags


def linux_taskset_cores(worker_cores: int, worker_index: int = 0) -> list[int] | None:
    if platform.system() != "Linux" or worker_cores <= 0 or shutil.which("taskset") is None:
        return None
    allowed = (
        sorted(os.sched_getaffinity(0))
        if hasattr(os, "sched_getaffinity")
        else list(range(os.cpu_count() or worker_cores))
    )
    if not allowed:
        return None
    count = min(worker_cores, len(allowed))
    start = (worker_index * count) % len(allowed)
    return [allowed[(start + i) % len(allowed)] for i in range(count)]


def resolve_tokio_threads(mode: str, worker_cores: int, replicated: bool) -> int | None:
    """Resolves TOKIO_WORKER_THREADS for Rust worker parity.

    In 'match' mode:
    - When worker_cores > 0 (default: 2), pins each worker process to `worker_cores` Tokio threads
      to match the JVM worker's ActiveProcessorCount / Netty I/O thread cap.
    - When worker_cores == 0 (unconstrained), uses 4 for single-worker / 8 for replicated.
    In 'auto' (or '0') mode: leaves TOKIO_WORKER_THREADS unset (all logical CPUs).
    """
    m = mode.strip().lower()
    if m in ("auto", "0", "none"):
        return None
    if m == "match":
        if worker_cores > 0:
            return worker_cores
        return 8 if replicated else 4
    n = int(m)
    return n if n > 0 else None


_GC_PAUSE_RE = re.compile(
    r"^\[(\d+(?:\.\d+)?)s\].*GC\(\d+\)\s+Pause\s+(.*?)\s+(\d+(?:\.\d+)?)ms$"
)


def parse_jvm_gc_log(
    gc_log_path: Path | None,
    start_uptime_s: float,
    end_uptime_s: float,
) -> dict[str, Any]:
    if gc_log_path is None or not gc_log_path.exists():
        return {"pause_count": 0, "full_gc_count": 0, "pause_total_ms": 0.0, "pause_max_ms": 0.0}
    pauses: list[float] = []
    full_count = 0
    try:
        with open(gc_log_path, "r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                m = _GC_PAUSE_RE.match(line.strip())
                if not m:
                    continue
                uptime_s = float(m.group(1))
                if uptime_s < max(0.0, start_uptime_s - 0.05) or uptime_s > end_uptime_s + 0.1:
                    continue
                kind = m.group(2)
                dur_ms = float(m.group(3))
                pauses.append(dur_ms)
                if "Full" in kind:
                    full_count += 1
    except OSError:
        pass
    return {
        "pause_count": len(pauses),
        "full_gc_count": full_count,
        "pause_total_ms": round(sum(pauses), 2),
        "pause_max_ms": round(max(pauses), 2) if pauses else 0.0,
    }


_ACTIVE_PROCS: list[subprocess.Popen[Any]] = []
_TEMP_DIRS: list[Path] = []


def _cleanup_all() -> None:
    for proc in list(_ACTIVE_PROCS):
        terminate_proc(proc, force=True)
    _ACTIVE_PROCS.clear()
    for d in list(_TEMP_DIRS):
        shutil.rmtree(d, ignore_errors=True)
    _TEMP_DIRS.clear()


atexit.register(_cleanup_all)


def _signal_handler(signum: int, _frame: Any) -> None:
    _cleanup_all()
    sys.exit(128 + signum)


signal.signal(signal.SIGINT, _signal_handler)
signal.signal(signal.SIGTERM, _signal_handler)


def terminate_proc(proc: subprocess.Popen[Any] | None, timeout: float = 5.0, force: bool = False) -> None:
    if proc is None:
        return
    if proc.poll() is not None:
        if proc in _ACTIVE_PROCS:
            _ACTIVE_PROCS.remove(proc)
        return
    if force:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass
        try:
            proc.wait(timeout=2.0)
        except Exception:
            pass
    else:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except Exception:
            try:
                proc.terminate()
            except Exception:
                pass
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
            try:
                proc.wait(timeout=2.0)
            except Exception:
                pass
    if proc in _ACTIVE_PROCS:
        _ACTIVE_PROCS.remove(proc)


# ---------------------------------------------------------------------------
# Kernel-exact Process Resource Sampler (macOS proc_pid_rusage / Linux /proc)
# ---------------------------------------------------------------------------

if platform.system() == "Darwin":
    _LIBSYSTEM = ctypes.CDLL("/usr/lib/libSystem.B.dylib")

    class _MachTimebaseInfo(ctypes.Structure):
        _fields_ = [("numer", ctypes.c_uint32), ("denom", ctypes.c_uint32)]

    class _RusageInfoV4(ctypes.Structure):
        _fields_ = [
            ("ri_uuid", ctypes.c_uint8 * 16),
            ("ri_user_time", ctypes.c_uint64),
            ("ri_system_time", ctypes.c_uint64),
            ("ri_pkg_idle_wkups", ctypes.c_uint64),
            ("ri_interrupt_wkups", ctypes.c_uint64),
            ("ri_pageins", ctypes.c_uint64),
            ("ri_wired_size", ctypes.c_uint64),
            ("ri_resident_size", ctypes.c_uint64),
            ("ri_phys_footprint", ctypes.c_uint64),
            ("ri_proc_start_abstime", ctypes.c_uint64),
            ("ri_proc_exit_abstime", ctypes.c_uint64),
            ("ri_child_user_time", ctypes.c_uint64),
            ("ri_child_system_time", ctypes.c_uint64),
            ("ri_child_pkg_idle_wkups", ctypes.c_uint64),
            ("ri_child_interrupt_wkups", ctypes.c_uint64),
            ("ri_child_pageins", ctypes.c_uint64),
            ("ri_child_elapsed_abstime", ctypes.c_uint64),
            ("ri_diskio_bytesread", ctypes.c_uint64),
            ("ri_diskio_byteswritten", ctypes.c_uint64),
            ("ri_cpu_time_qos_default", ctypes.c_uint64),
            ("ri_cpu_time_qos_maintenance", ctypes.c_uint64),
            ("ri_cpu_time_qos_background", ctypes.c_uint64),
            ("ri_cpu_time_qos_utility", ctypes.c_uint64),
            ("ri_cpu_time_qos_legacy", ctypes.c_uint64),
            ("ri_cpu_time_qos_user_initiated", ctypes.c_uint64),
            ("ri_cpu_time_qos_user_interactive", ctypes.c_uint64),
            ("ri_billed_system_time", ctypes.c_uint64),
            ("ri_serviced_system_time", ctypes.c_uint64),
            ("ri_logical_writes", ctypes.c_uint64),
            ("ri_lifetime_max_phys_footprint", ctypes.c_uint64),
            ("ri_instructions", ctypes.c_uint64),
            ("ri_cycles", ctypes.c_uint64),
            ("ri_billed_energy", ctypes.c_uint64),
            ("ri_serviced_energy", ctypes.c_uint64),
            ("ri_interval_max_phys_footprint", ctypes.c_uint64),
            ("ri_runnable_time", ctypes.c_uint64),
        ]

    _TIMEBASE = _MachTimebaseInfo()
    _LIBSYSTEM.mach_timebase_info(ctypes.byref(_TIMEBASE))

    def read_proc_stats(pid: int) -> dict[str, float] | None:
        info = _RusageInfoV4()
        if _LIBSYSTEM.proc_pid_rusage(pid, 4, ctypes.byref(info)) != 0:
            return None
        scale = _TIMEBASE.numer / _TIMEBASE.denom / 1e9
        return {
            "rss_bytes": float(info.ri_resident_size),
            "phys_footprint_bytes": float(info.ri_phys_footprint),
            "lifetime_max_phys_footprint_bytes": float(info.ri_lifetime_max_phys_footprint),
            "user_s": float(info.ri_user_time) * scale,
            "sys_s": float(info.ri_system_time) * scale,
        }
else:
    _CLK_TCK = os.sysconf("SC_CLK_TCK")

    def read_proc_stats(pid: int) -> dict[str, float] | None:
        try:
            with open(f"/proc/{pid}/stat", "r", encoding="utf-8") as fh:
                parts = fh.read().rsplit(")", 1)[1].split()
            user_s = int(parts[11]) / _CLK_TCK
            sys_s = int(parts[12]) / _CLK_TCK
            rss_kb = 0
            rss_anon_kb: int | None = None
            vm_swap_kb = 0
            with open(f"/proc/{pid}/status", "r", encoding="utf-8") as fh:
                for line in fh:
                    if line.startswith("VmRSS:"):
                        rss_kb = int(line.split()[1])
                    elif line.startswith("RssAnon:"):
                        rss_anon_kb = int(line.split()[1])
                    elif line.startswith("VmSwap:"):
                        vm_swap_kb = int(line.split()[1])
            rss_bytes = float(rss_kb * 1024)
            # Match macOS ri_phys_footprint: private anonymous RAM + swap (excludes shared libs & clean page cache).
            phys_bytes = float((rss_anon_kb + vm_swap_kb) * 1024) if rss_anon_kb is not None else rss_bytes
            return {
                "rss_bytes": rss_bytes,
                "phys_footprint_bytes": phys_bytes,
                "lifetime_max_phys_footprint_bytes": phys_bytes,
                "user_s": user_s,
                "sys_s": sys_s,
            }
        except OSError:
            return None


def scrape_prometheus_gauge(http_port: int, metric_name: str) -> float | None:
    """Scrapes a single Prometheus gauge/counter value from a worker's /metrics/prometheus endpoint."""
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{http_port}/metrics/prometheus", timeout=2.0) as resp:
            body = resp.read().decode("utf-8", errors="replace")
    except Exception:
        return None
    for line in body.splitlines():
        if metric_name in line and not line.startswith("#") and "{" in line and "}" in line:
            parts = line.split("}", 1)[1].strip().split()
            if parts:
                try:
                    return float(parts[0])
                except ValueError:
                    return None
    return None


def scrape_memory_storage_bytes(http_port: int) -> float | None:
    return scrape_prometheus_gauge(http_port, "MemoryFileStorageSize")


def scrape_evicted_file_count(http_port: int) -> int | None:
    val = scrape_prometheus_gauge(http_port, "EvictedFileCount")
    return int(round(val)) if val is not None else None


class WorkerResourceMonitor:
    """Samples one or more worker processes at 100ms intervals and computes exact
    CPU deltas, private memory footprint, runtime overhead above live buffered
    shuffle data, CPU utilization, and JVM GC pause statistics.
    """

    def __init__(self, workers: list[dict[str, Any]], interval_s: float = 0.1) -> None:
        self.workers = workers
        self.interval_s = interval_s
        self.idle: dict[str, dict[str, float]] = {}
        self.before: dict[str, dict[str, float]] = {}
        self.after: dict[str, dict[str, float]] = {}
        self.live_memory_bytes: float | None = None
        self.evicted_files_before: int | None = None
        self.evicted_files_after: int | None = None
        self.start_perf_t: float | None = None
        self.stop_perf_t: float | None = None
        self._measuring = False
        self.samples_rss: dict[str, list[float]] = {w["label"]: [] for w in workers}
        self.samples_phys: dict[str, list[float]] = {w["label"]: [] for w in workers}
        self.total_rss_samples: list[float] = []
        self.total_phys_samples: list[float] = []
        self._phase_lock = threading.Lock()
        self._phase_active_count: dict[str, int] = {}
        self._phase_starts: dict[str, dict[str, dict[str, float]]] = {}
        self._phase_wall_starts: dict[str, float] = {}
        self.phase_wall_s: dict[str, float] = {
            p: 0.0 for p in ("push", "commit", "fetch", "overlap", "cleanup")
        }
        self.phase_cpu: dict[str, dict[str, float]] = {
            p: {"user_s": 0.0, "sys_s": 0.0} for p in ("push", "commit", "fetch", "overlap", "cleanup")
        }
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def on_phase_boundary(self, boundary: str) -> None:
        """Ref-counted phase boundary tracker supporting both single and multi-client runs."""
        now = time.perf_counter()
        with self._phase_lock:
            if boundary.endswith("_start"):
                phase = boundary[: -len("_start")]
                prev = self._phase_active_count.get(phase, 0)
                self._phase_active_count[phase] = prev + 1
                if prev == 0:
                    self._phase_wall_starts[phase] = now
                    self._phase_starts[phase] = {
                        w["label"]: st
                        for w in self.workers
                        if (st := read_proc_stats(w["proc"].pid)) is not None
                    }
            elif boundary.endswith("_end"):
                phase = boundary[: -len("_end")]
                prev = self._phase_active_count.get(phase, 0)
                if prev <= 0:
                    return
                nxt = prev - 1
                self._phase_active_count[phase] = nxt
                if nxt == 0:
                    wstart = self._phase_wall_starts.pop(phase, None)
                    if wstart is not None:
                        self.phase_wall_s[phase] = self.phase_wall_s.get(phase, 0.0) + max(0.0, now - wstart)
                    starts = self._phase_starts.pop(phase, None)
                    if not starts:
                        return
                    acc = self.phase_cpu.setdefault(phase, {"user_s": 0.0, "sys_s": 0.0})
                    for w in self.workers:
                        b = starts.get(w["label"])
                        a = read_proc_stats(w["proc"].pid)
                        if b is not None and a is not None:
                            acc["user_s"] += max(0.0, a["user_s"] - b["user_s"])
                            acc["sys_s"] += max(0.0, a["sys_s"] - b["sys_s"])

    def snapshot_idle(self) -> None:
        for w in self.workers:
            if (st := read_proc_stats(w["proc"].pid)) is not None:
                self.idle[w["label"]] = st

    def snapshot_live_memory_bytes(self) -> None:
        vals = [scrape_memory_storage_bytes(w["ports"]["http"]) for w in self.workers]
        self.live_memory_bytes = sum(v for v in vals if v is not None) if all(v is not None for v in vals) else None

    def snapshot_evicted_files(self, after: bool = False) -> None:
        vals = [scrape_evicted_file_count(w["ports"]["http"]) for w in self.workers]
        total = sum(v for v in vals if v is not None) if all(v is not None for v in vals) else None
        if after:
            self.evicted_files_after = total
        else:
            self.evicted_files_before = total

    def start_measured(self) -> None:
        if self._measuring:
            return
        self._measuring = True
        self.start_perf_t = time.perf_counter()
        for w in self.workers:
            st = read_proc_stats(w["proc"].pid)
            if st is None:
                raise RuntimeError(f"Worker {w['label']} (pid {w['proc'].pid}) not alive before measurement")
            self.before[w["label"]] = st
        self._stop.clear()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def _sample_once(self) -> None:
        tot_rss = 0.0
        tot_phys = 0.0
        alive = 0
        for w in self.workers:
            st = read_proc_stats(w["proc"].pid)
            if st is not None:
                self.samples_rss[w["label"]].append(st["rss_bytes"])
                self.samples_phys[w["label"]].append(st["phys_footprint_bytes"])
                tot_rss += st["rss_bytes"]
                tot_phys += st["phys_footprint_bytes"]
                alive += 1
        if alive == len(self.workers):
            self.total_rss_samples.append(tot_rss)
            self.total_phys_samples.append(tot_phys)

    def _loop(self) -> None:
        self._sample_once()
        while not self._stop.wait(self.interval_s):
            self._sample_once()

    def stop_measured(self) -> None:
        if not self._measuring:
            return
        self._measuring = False
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        self._sample_once()
        self.stop_perf_t = time.perf_counter()
        for w in self.workers:
            if (st := read_proc_stats(w["proc"].pid)) is not None:
                self.after[w["label"]] = st

    def summarize(
        self,
        logical_bytes: int,
        wire_bytes: int,
        pushed_wire_bytes: int = 0,
        fetched_bytes: int = 0,
        wall_seconds: float | None = None,
    ) -> dict[str, Any]:
        mib = 1024.0 * 1024.0
        gib = 1024.0 * 1024.0 * 1024.0
        logical_gib = logical_bytes / gib if logical_bytes > 0 else 0.0
        wire_gib = wire_bytes / gib if wire_bytes > 0 else 0.0
        pushed_wire_gib = pushed_wire_bytes / gib if pushed_wire_bytes > 0 else 0.0
        fetched_gib = fetched_bytes / gib if fetched_bytes > 0 else 0.0

        measured_wall_s = wall_seconds
        if measured_wall_s is None and self.start_perf_t is not None and self.stop_perf_t is not None:
            measured_wall_s = max(0.0, self.stop_perf_t - self.start_perf_t)

        per_worker: dict[str, Any] = {}
        total_user_s = total_sys_s = 0.0
        total_idle_rss = total_idle_phys = total_lifetime_max_phys = 0.0
        total_gc_count = total_gc_full = 0
        total_gc_ms = 0.0
        max_gc_ms = 0.0
        total_allocated_cores = 0

        for w in self.workers:
            lbl = w["label"]
            b = self.before.get(lbl, {})
            a = self.after.get(lbl, {})
            idle = self.idle.get(lbl, {})
            user_s = max(0.0, a.get("user_s", 0.0) - b.get("user_s", 0.0))
            sys_s = max(0.0, a.get("sys_s", 0.0) - b.get("sys_s", 0.0))
            total_user_s += user_s
            total_sys_s += sys_s
            idle_rss = idle.get("rss_bytes", 0.0)
            idle_phys = idle.get("phys_footprint_bytes", 0.0)
            lifetime_max = a.get("lifetime_max_phys_footprint_bytes", 0.0)
            total_idle_rss += idle_rss
            total_idle_phys += idle_phys
            total_lifetime_max_phys += lifetime_max

            w_cores = int(w.get("worker_cores") or 0)
            total_allocated_cores += w_cores if w_cores > 0 else (os.cpu_count() or 1)

            gc_info = {"pause_count": 0, "full_gc_count": 0, "pause_total_ms": 0.0, "pause_max_ms": 0.0}
            if w["kind"] == "jvm" and self.start_perf_t is not None and self.stop_perf_t is not None:
                gc_info = parse_jvm_gc_log(
                    w.get("gc_log_path"),
                    self.start_perf_t - w["spawn_t"],
                    self.stop_perf_t - w["spawn_t"],
                )
            total_gc_count += gc_info["pause_count"]
            total_gc_full += gc_info["full_gc_count"]
            total_gc_ms += gc_info["pause_total_ms"]
            max_gc_ms = max(max_gc_ms, gc_info["pause_max_ms"])

            rss_list = self.samples_rss[lbl] or [a.get("rss_bytes", 0.0)]
            phys_list = self.samples_phys[lbl] or [a.get("phys_footprint_bytes", 0.0)]
            per_worker[lbl] = {
                "kind": w["kind"],
                "sample_count": len(rss_list),
                "idle_rss_mib": round(idle_rss / mib, 2),
                "idle_phys_footprint_mib": round(idle_phys / mib, 2),
                "steady_median_rss_mib": round(statistics.median(rss_list) / mib, 2),
                "p95_rss_mib": round(percentile(rss_list, 0.95) / mib, 2),
                "peak_rss_mib": round(max(rss_list) / mib, 2),
                "steady_median_phys_footprint_mib": round(statistics.median(phys_list) / mib, 2),
                "peak_phys_footprint_mib": round(max(phys_list) / mib, 2),
                "lifetime_max_phys_footprint_mib": round(lifetime_max / mib, 2),
                "cpu_user_s": round(user_s, 4),
                "cpu_sys_s": round(sys_s, 4),
                "cpu_total_s": round(user_s + sys_s, 4),
                "gc": gc_info,
            }

        total_cpu_s = total_user_s + total_sys_s
        tot_rss_list = self.total_rss_samples or [0.0]
        tot_phys_list = self.total_phys_samples or [0.0]
        peak_rss_bytes = max(tot_rss_list)

        phase_gib = {"push": pushed_wire_gib, "fetch": fetched_gib, "overlap": wire_gib}
        by_phase: dict[str, Any] = {}
        for phase, vals in self.phase_cpu.items():
            pu, ps = vals["user_s"], vals["sys_s"]
            pt = pu + ps
            entry: dict[str, Any] = {
                "cpu_user_s": round(pu, 4),
                "cpu_sys_s": round(ps, 4),
                "cpu_total_s": round(pt, 4),
                "wall_s": round(self.phase_wall_s.get(phase, 0.0), 4),
            }
            if phase_gib.get(phase, 0.0) > 0:
                entry["cpu_s_per_gib"] = round(pt / phase_gib[phase], 4)
            by_phase[phase] = entry

        cpu_util_pct = None
        if measured_wall_s and measured_wall_s > 0 and total_allocated_cores > 0:
            cpu_util_pct = round((total_cpu_s / (measured_wall_s * total_allocated_cores)) * 100.0, 1)

        peak_phys_mib = round(max(tot_phys_list) / mib, 2)
        live_mem_mib = round(self.live_memory_bytes / mib, 2) if self.live_memory_bytes is not None else None
        runtime_overhead_mib = (
            round(max(0.0, peak_phys_mib - live_mem_mib), 2) if live_mem_mib is not None else None
        )
        evicted_delta = (
            max(0, self.evicted_files_after - self.evicted_files_before)
            if self.evicted_files_before is not None and self.evicted_files_after is not None
            else None
        )
        return {
            "sample_count": len(self.total_rss_samples),
            "sample_interval_ms": int(self.interval_s * 1000),
            "idle_rss_mib": round(total_idle_rss / mib, 2),
            "idle_phys_footprint_mib": round(total_idle_phys / mib, 2),
            "steady_median_rss_mib": round(statistics.median(tot_rss_list) / mib, 2),
            "p95_rss_mib": round(percentile(tot_rss_list, 0.95) / mib, 2),
            "peak_rss_mib": round(peak_rss_bytes / mib, 2),
            "steady_median_phys_footprint_mib": round(statistics.median(tot_phys_list) / mib, 2),
            "peak_phys_footprint_mib": peak_phys_mib,
            "lifetime_max_phys_footprint_mib": round(total_lifetime_max_phys / mib, 2),
            "live_memory_storage_mib": live_mem_mib,
            "runtime_overhead_mib": runtime_overhead_mib,
            "evicted_files": evicted_delta,
            "cpu_user_s": round(total_user_s, 4),
            "cpu_sys_s": round(total_sys_s, 4),
            "cpu_total_s": round(total_cpu_s, 4),
            "cpu_util_pct": cpu_util_pct,
            "allocated_cores": total_allocated_cores,
            "cpu_s_per_gib_logical": round(total_cpu_s / logical_gib, 4) if logical_gib > 0 else None,
            "cpu_s_per_gib_wire": round(total_cpu_s / wire_gib, 4) if wire_gib > 0 else None,
            "gc": {
                "pause_count": total_gc_count,
                "full_gc_count": total_gc_full,
                "pause_total_ms": round(total_gc_ms, 2),
                "pause_max_ms": round(max_gc_ms, 2),
            },
            "by_phase": by_phase,
            "per_worker": per_worker,
        }


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, math.ceil(p * len(s)) - 1))
    return s[idx]


def summary_stats(values: list[float]) -> dict[str, Any]:
    s = sorted(values)
    q25 = percentile(s, 0.25)
    q75 = percentile(s, 0.75)
    return {
        "count": len(s),
        "median": round(statistics.median(s), 2),
        "iqr": round(q75 - q25, 2),
        "p25": round(q25, 2),
        "p75": round(q75, 2),
        "mean": round(statistics.mean(s), 2),
        "min": round(s[0], 2),
        "max": round(s[-1], 2),
        "samples": [round(v, 2) for v in values],
    }


def free_ports(count: int) -> list[int]:
    sockets = []
    ports = []
    try:
        for _ in range(count):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind(("127.0.0.1", 0))
            sockets.append(s)
            ports.append(int(s.getsockname()[1]))
    finally:
        for s in sockets:
            s.close()
    return ports


def http_json(url: str, method: str = "GET", timeout: float = 60.0) -> dict[str, Any]:
    req = urllib.request.Request(url, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def directory_size_bytes(path: Path) -> tuple[int, int]:
    total = files = 0
    if not path.exists():
        return 0, 0
    for root, _dirs, filenames in os.walk(path):
        for fn in filenames:
            try:
                total += os.path.getsize(os.path.join(root, fn))
                files += 1
            except OSError:
                pass
    return total, files


# ---------------------------------------------------------------------------
# Classpath & Build Management
# ---------------------------------------------------------------------------

def find_m2_jar(m2: Path, filename: str) -> Path:
    matches = sorted(m2.rglob(filename))
    if not matches:
        raise FileNotFoundError(f"Missing JVM dependency in {m2}: {filename}")
    return matches[0]


def resolve_celeborn_classpath(celeborn_source: Path) -> tuple[str, str]:
    m2 = Path.home() / ".m2" / "repository"
    codec_jars = [
        str(find_m2_jar(m2, name))
        for name in ["lz4-java-1.10.4.jar", "zstd-jni-1.5.7-1.jar", "snappy-java-1.1.10.5.jar"]
    ]
    module_classes = [
        str(celeborn_source / rel)
        for rel in [
            "worker/target/test-classes",
            "worker/target/classes",
            "master/target/test-classes",
            "master/target/classes",
            "client/target/test-classes",
            "client/target/classes",
            "service/target/test-classes",
            "service/target/classes",
            "common/target/test-classes",
            "common/target/classes",
            "spi/target/test-classes",
            "spi/target/classes",
            "multipart-uploader/multipart-uploader-s3/target/classes",
            "multipart-uploader/multipart-uploader-oss/target/classes",
        ]
    ]
    worker_jars_dir = celeborn_source / "worker" / "target" / "scala-2.12" / "jars"
    if not worker_jars_dir.exists():
        raise FileNotFoundError(f"Celeborn worker dependency JARs not found at {worker_jars_dir}")
    project_cp = ":".join([
        *module_classes,
        f"{worker_jars_dir}/*",
        str(celeborn_source / "master/target/celeborn-master_2.12-0.7.0.jar"),
        str(celeborn_source / "client/target/celeborn-client_2.12-0.7.0.jar"),
        *codec_jars,
    ])
    return project_cp, f"{BUILD_CLASSES_DIR}:{project_cp}"


def compile_bench_jvm(celeborn_source: Path, force: bool = False) -> str:
    project_cp, runtime_cp = resolve_celeborn_classpath(celeborn_source)
    marker = BUILD_CLASSES_DIR / "org" / "apache" / "celeborn" / "bench" / "BenchClient.class"
    if not force and marker.exists() and marker.stat().st_mtime >= SCALA_SRC.stat().st_mtime:
        return runtime_cp

    scala_root = Path.home() / ".m2" / "repository" / "org" / "scala-lang"
    scala_cp = ":".join(
        str(scala_root / mod / SCALA_VERSION / f"{mod}-{SCALA_VERSION}.jar")
        for mod in ("scala-compiler", "scala-library", "scala-reflect")
    )
    if BUILD_CLASSES_DIR.exists():
        shutil.rmtree(BUILD_CLASSES_DIR)
    BUILD_CLASSES_DIR.mkdir(parents=True, exist_ok=True)
    print(f"[build] Compiling {SCALA_SRC.name} against Celeborn 0.7.0 JARs...", flush=True)
    res = subprocess.run(
        [
            "java",
            "-cp",
            scala_cp,
            "scala.tools.nsc.Main",
            "-classpath",
            project_cp,
            "-d",
            str(BUILD_CLASSES_DIR),
            str(SCALA_SRC),
        ],
        capture_output=True,
        text=True,
    )
    if res.returncode != 0:
        raise RuntimeError(f"Scala compilation failed:\n{res.stderr}\n{res.stdout}")
    return runtime_cp


# ---------------------------------------------------------------------------
# Process Spawners (Master, JVM Worker, Rust Worker, Client)
# ---------------------------------------------------------------------------

def write_worker_properties(
    path: Path,
    master_port: int,
    ports: dict[str, int],
    storage_dir: Path,
    extra_props: dict[str, str] | None = None,
    worker_cores: int = DEFAULT_WORKER_CORES,
) -> dict[str, str]:
    base_tuning = build_shared_worker_tuning(worker_cores)
    flusher_threads = int(
        (extra_props or {}).get("celeborn.worker.flusher.threads", base_tuning["celeborn.worker.flusher.threads"])
    )
    props = {
        **base_tuning,
        "celeborn.master.endpoints": f"127.0.0.1:{master_port}",
        "celeborn.master.internal.endpoints": f"127.0.0.1:{master_port}",
        "celeborn.worker.rpc.port": str(ports["rpc"]),
        "celeborn.worker.push.port": str(ports["push"]),
        "celeborn.worker.fetch.port": str(ports["fetch"]),
        "celeborn.worker.replicate.port": str(ports["replicate"]),
        "celeborn.worker.http.port": str(ports["http"]),
        "celeborn.worker.http.host": "127.0.0.1",
        "celeborn.worker.storage.dirs": f"{storage_dir}:disktype=SSD:flushthread={flusher_threads}",
        **(extra_props or {}),
    }
    path.write_text("\n".join(f"{k}={v}" for k, v in sorted(props.items())) + "\n", encoding="utf-8")
    return props


def start_master(
    runtime_cp: str,
    storage_types: str,
    log_dir: Path,
) -> tuple[subprocess.Popen[str], int, int]:
    master_port, control_port = free_ports(2)
    log_path = log_dir / f"master-{master_port}.log"
    err_fh = open(log_path, "w", encoding="utf-8")
    cmd = [
        "java",
        *JVM_MASTER_FLAGS,
        f"-Dlog4j2.configurationFile=file://{LOG4J_QUIET}",
        "-cp",
        runtime_cp,
        "org.apache.celeborn.bench.BenchMaster",
        str(master_port),
        str(control_port),
        storage_types,
    ]
    env = {**os.environ, "CELEBORN_LOCAL_HOSTNAME": "127.0.0.1"}
    proc = subprocess.Popen(
        cmd, stdout=subprocess.PIPE, stderr=err_fh, text=True, env=env, start_new_session=True
    )
    _ACTIVE_PROCS.append(proc)

    deadline = time.monotonic() + 60.0
    assert proc.stdout is not None
    while time.monotonic() < deadline:
        line = proc.stdout.readline()
        if not line:
            if proc.poll() is not None:
                err_fh.close()
                log_text = log_path.read_text(encoding="utf-8", errors="replace")[-2000:]
                raise RuntimeError(f"Master exited early ({proc.returncode}):\n{log_text}")
            time.sleep(0.05)
            continue
        if line.startswith("BENCH_EVENT "):
            if json.loads(line[len("BENCH_EVENT "):]).get("event") == "master_ready":
                return proc, master_port, control_port
    terminate_proc(proc)
    raise TimeoutError("Timed out waiting for BenchMaster ready event")


def stop_master(proc: subprocess.Popen[Any], control_port: int) -> None:
    # Master state is ephemeral in a temp dir about to be deleted; kill immediately to avoid Netty/Jetty drain waits.
    terminate_proc(proc, force=True)


def spawn_worker(
    kind: str,
    label: str,
    master_port: int,
    runtime_cp: str,
    rust_bin: Path,
    work_dir: Path,
    extra_props: dict[str, str] | None = None,
    rust_tokio_threads: int | None = None,
    worker_cores: int = DEFAULT_WORKER_CORES,
    worker_index: int = 0,
    jvm_mem: dict[str, str] | None = None,
    rust_offheap: str | None = None,
) -> dict[str, Any]:
    rpc_p, push_p, fetch_p, rep_p, http_p = free_ports(5)
    ports = {"rpc": rpc_p, "push": push_p, "fetch": fetch_p, "replicate": rep_p, "http": http_p}
    storage_dir = work_dir / f"storage-{label}"
    storage_dir.mkdir(parents=True, exist_ok=True)
    props_path = work_dir / f"worker-{label}.properties"
    props = write_worker_properties(
        props_path, master_port, ports, storage_dir, extra_props, worker_cores=worker_cores
    )
    log_path = work_dir / f"worker-{label}.log"
    log_fh = open(log_path, "w", encoding="utf-8")
    gc_log_path: Path | None = None

    env = {**os.environ, "CELEBORN_LOCAL_HOSTNAME": "127.0.0.1"}
    if kind == "jvm":
        gc_log_path = work_dir / f"worker-{label}.gc.log"
        jvm_flags = build_jvm_worker_flags(worker_cores, jvm_mem=jvm_mem, gc_log_path=gc_log_path)
        cmd = [
            "java",
            *jvm_flags,
            f"-Dlog4j2.configurationFile=file://{LOG4J_QUIET}",
            "-cp",
            runtime_cp,
            "org.apache.celeborn.service.deploy.worker.Worker",
            "--host",
            "127.0.0.1",
            "--properties-file",
            str(props_path),
        ]
    elif kind == "rust":
        env.update(RUST_WORKER_ENV)
        if rust_offheap is not None:
            env["CELEBORN_WORKER_OFFHEAP_MEMORY"] = rust_offheap
        if rust_tokio_threads is not None:
            env["TOKIO_WORKER_THREADS"] = str(rust_tokio_threads)
        else:
            env.pop("TOKIO_WORKER_THREADS", None)
        cmd = [str(rust_bin), "--host", "127.0.0.1", "--properties-file", str(props_path)]
    else:
        raise ValueError(f"Unknown worker kind: {kind}")

    pinned_cores = linux_taskset_cores(worker_cores, worker_index=worker_index)
    if pinned_cores is not None:
        cmd = ["taskset", "-c", ",".join(str(c) for c in pinned_cores), *cmd]

    t_spawn = time.perf_counter()
    proc = subprocess.Popen(
        cmd, stdout=log_fh, stderr=subprocess.STDOUT, env=env, start_new_session=True
    )
    _ACTIVE_PROCS.append(proc)
    return {
        "kind": kind,
        "label": label,
        "proc": proc,
        "ports": ports,
        "storage_dir": storage_dir,
        "props_path": props_path,
        "props": props,
        "log_path": log_path,
        "log_fh": log_fh,
        "gc_log_path": gc_log_path,
        "worker_cores": worker_cores,
        "pinned_linux_cores": pinned_cores,
        "spawn_t": t_spawn,
    }


def wait_worker_registered(worker: dict[str, Any], control_port: int, timeout_ms: int = 60000) -> float:
    deadline = time.monotonic() + (timeout_ms / 1000.0)
    while time.monotonic() < deadline:
        if worker["proc"].poll() is not None:
            try:
                worker["log_fh"].flush()
            except Exception:
                pass
            log_tail = worker["log_path"].read_text(encoding="utf-8", errors="replace")[-3000:]
            raise RuntimeError(
                f"Worker {worker['label']} ({worker['kind']}) exited during startup "
                f"(rc={worker['proc'].returncode}):\n{log_tail}"
            )
        chunk_ms = min(2000, max(100, int((deadline - time.monotonic()) * 1000)))
        url = f"http://127.0.0.1:{control_port}/wait-worker?rpcPort={worker['ports']['rpc']}&timeoutMs={chunk_ms}"
        try:
            res = http_json(url, timeout=(chunk_ms / 1000.0) + 5.0)
            if res.get("registered"):
                t_reg = time.perf_counter()
                if worker["proc"].poll() is not None:
                    raise RuntimeError(f"Worker {worker['label']} exited right after registration")
                return (t_reg - worker["spawn_t"]) * 1000.0
        except urllib.error.HTTPError as err:
            if err.code != 504:
                log_tail = worker["log_path"].read_text(encoding="utf-8", errors="replace")[-3000:]
                raise RuntimeError(
                    f"Worker {worker['label']} ({worker['kind']}) failed to register ({err.code}):\n{log_tail}"
                ) from err
    log_tail = worker["log_path"].read_text(encoding="utf-8", errors="replace")[-3000:]
    raise RuntimeError(
        f"Worker {worker['label']} ({worker['kind']}) did not register within {timeout_ms}ms:\n{log_tail}"
    )


def stop_worker(worker: dict[str, Any]) -> None:
    # Worker runs in an ephemeral temp dir deleted right after the trial; kill immediately to skip shutdown hooks.
    terminate_proc(worker["proc"], force=True)
    try:
        worker["log_fh"].close()
    except Exception:
        pass


def wait_workers_cleaned(
    workers: list[dict[str, Any]],
    control_port: int,
    metrics_enabled: bool = True,
    timeout_s: float = 15.0,
) -> None:
    """Waits until unregistered shuffles are removed from Master and evicted from
    every worker's disk and memory storage via HeartbeatFromWorker."""
    deadline = time.monotonic() + timeout_s
    master_cleared_at: float | None = None
    last_state = ""
    while time.monotonic() < deadline:
        shuffles_left = int(http_json(f"http://127.0.0.1:{control_port}/shuffles-count", timeout=5.0).get("count", 0))
        if shuffles_left > 0:
            last_state = f"master_shuffles={shuffles_left}"
            time.sleep(0.05)
            continue
        if master_cleared_at is None:
            master_cleared_at = time.monotonic()

        all_clean = True
        details: list[str] = []
        for w in workers:
            if w["proc"].poll() is not None:
                raise RuntimeError(
                    f"Worker {w['label']} ({w['kind']}) exited while waiting for shuffle cleanup "
                    f"(rc={w['proc'].returncode})"
                )
            b, f = directory_size_bytes(w["storage_dir"])
            if b > 0 or f > 0:
                all_clean = False
                details.append(f"{w['label']}:disk={b}B/{f}f")
            if metrics_enabled:
                mem = scrape_memory_storage_bytes(w["ports"]["http"])
                if mem is None:
                    all_clean = False
                    details.append(f"{w['label']}:mem=unavailable")
                elif mem > 0.0:
                    all_clean = False
                    details.append(f"{w['label']}:mem={mem:.0f}B")
        if all_clean:
            # Without Prometheus metrics, give at least one 500ms worker heartbeat cycle after Master clears
            # so memory-only tiers finish processing expiredShuffleKeys.
            if not metrics_enabled and (time.monotonic() - master_cleared_at) < 0.75:
                time.sleep(0.05)
                continue
            return
        last_state = ", ".join(details)
        time.sleep(0.05)
    raise TimeoutError(f"Timed out waiting for workers to clean expired shuffles ({last_state})")


def _compute_latency_percentiles(samples_ns: list[int]) -> dict[str, Any]:
    if not samples_ns:
        return {"count": 0}
    samples_ns.sort()
    n = len(samples_ns)

    def pct(p: float) -> float:
        idx = min(n - 1, max(0, math.ceil(p * n) - 1))
        return samples_ns[idx] / 1e6

    return {
        "count": n,
        "min_ms": samples_ns[0] / 1e6,
        "mean_ms": (sum(samples_ns) / n) / 1e6,
        "p50_ms": pct(0.50),
        "p95_ms": pct(0.95),
        "p99_ms": pct(0.99),
        "p99_9_ms": pct(0.999),
        "max_ms": samples_ns[-1] / 1e6,
    }


def merge_latency_sample_files(paths: list[Path]) -> dict[str, Any]:
    grouped: dict[str, list[int]] = {}
    all_samples: list[int] = []
    for p in paths:
        if not p.exists():
            continue
        data = p.read_bytes()
        if len(data) < 4:
            continue
        off = 0
        (num_buckets,) = struct.unpack_from(">i", data, off)
        off += 4
        for _ in range(num_buckets):
            (lbl_len,) = struct.unpack_from(">i", data, off)
            off += 4
            label = data[off : off + lbl_len].decode("utf-8")
            off += lbl_len
            (count,) = struct.unpack_from(">i", data, off)
            off += 4
            if count > 0:
                samples = list(struct.unpack_from(f">{count}q", data, off))
                off += count * 8
                grouped.setdefault(label, []).extend(samples)
                all_samples.extend(samples)
    by_target = {lbl: _compute_latency_percentiles(vals) for lbl, vals in sorted(grouped.items())}
    return {"overall": _compute_latency_percentiles(all_samples), "by_target": by_target}


def _aggregate_client_phase_results(
    results: list[dict[str, Any]],
    latency_paths: list[Path],
    phase_wall_s: dict[str, float],
    mode: str,
) -> dict[str, Any]:
    if len(results) == 1:
        return results[0]

    total_pushed = sum(int(r["bytesPushed"]) for r in results)
    total_fetched = sum(int(r["bytesFetched"]) for r in results)
    total_verified = sum(int(r["recordsVerified"]) for r in results)
    integrity_ok = all(bool(r.get("integrityVerified", False)) for r in results)
    fill_cpu_s = sum(float(r.get("clientFillCpuSeconds", 0.0)) for r in results)
    verify_cpu_s = sum(float(r.get("clientVerifyCpuSeconds", 0.0)) for r in results)

    pushed_mib = total_pushed / (1024.0 * 1024.0)
    fetched_mib = total_fetched / (1024.0 * 1024.0)

    if mode == "mixed_rw":
        overlap_s = phase_wall_s.get("overlap", 0.0) or max(
            float(r.get("overlapSeconds", r["totalSeconds"])) for r in results
        )
        push_s = max(float(r["pushSeconds"]) for r in results)
        commit_s = max(float(r["commitSeconds"]) for r in results)
        fetch_s = max(float(r["fetchSeconds"]) for r in results)
        total_s = overlap_s
        push_denom_s = overlap_s
        fetch_denom_s = overlap_s
    else:
        push_s = phase_wall_s.get("push", 0.0) or max(float(r["pushSeconds"]) for r in results)
        commit_s = phase_wall_s.get("commit", 0.0) or max(float(r["commitSeconds"]) for r in results)
        fetch_s = phase_wall_s.get("fetch", 0.0) or max(float(r["fetchSeconds"]) for r in results)
        total_s = push_s + commit_s + fetch_s
        push_denom_s = push_s
        fetch_denom_s = fetch_s

    merged_placement: dict[str, int] = {}
    for r in results:
        for k, v in (r.get("partitionPlacement") or {}).items():
            merged_placement[k] = merged_placement.get(k, 0) + int(v)

    out: dict[str, Any] = {
        "mode": mode,
        "clientProcesses": len(results),
        "iterations": int(results[0].get("iterations", 1)),
        "bytesPushed": total_pushed,
        "bytesFetched": total_fetched,
        "recordsVerified": total_verified,
        "integrityVerified": integrity_ok,
        "pushSeconds": push_s,
        "commitSeconds": commit_s,
        "fetchSeconds": fetch_s,
        "totalSeconds": total_s,
        "clientFillCpuSeconds": fill_cpu_s,
        "clientVerifyCpuSeconds": verify_cpu_s,
        "pushMiBPerSec": (pushed_mib / push_denom_s) if push_denom_s > 0 else 0.0,
        "fetchMiBPerSec": (fetched_mib / fetch_denom_s) if fetch_denom_s > 0 else 0.0,
        "endToEndMiBPerSec": ((pushed_mib + fetched_mib) / total_s) if total_s > 0 else 0.0,
        "pushLatency": merge_latency_sample_files(latency_paths),
    }
    if mode == "mixed_rw":
        out["overlapSeconds"] = total_s
    if merged_placement:
        out["partitionPlacement"] = merged_placement
    return out


class BenchClientPool:
    """Persistent pool of 1..N BenchClient JVM processes reused across all alternating
    trials within a scenario (pre-warmed once against throwaway Rust worker(s)).
    """

    def __init__(
        self,
        runtime_cp: str,
        client_cfg: dict[str, Any],
        work_dir: Path,
        tag: str,
        num_clients: int = 1,
    ) -> None:
        self.runtime_cp = runtime_cp
        self.client_cfg = client_cfg
        self.work_dir = work_dir
        self.tag = tag
        self.num_clients = max(1, int(num_clients))
        self.mode = str(client_cfg.get("mode", "reduce"))
        self.replicate_mult = 2 if client_cfg.get("replicate") else 1
        self.has_cold = client_cfg.get("cold") is not None

        self.procs: list[subprocess.Popen[str]] = []
        self.err_paths: list[Path] = []
        self.err_fhs: list[Any] = []
        self.ev_queue: queue.Queue[tuple[int, str, Any]] = queue.Queue()
        self._closed = False

    def _reader(self, idx: int, proc: subprocess.Popen[str]) -> None:
        assert proc.stdout is not None
        for line in proc.stdout:
            line = line.strip()
            if not line.startswith("BENCH_EVENT "):
                continue
            ev = json.loads(line[len("BENCH_EVENT "):])
            self.ev_queue.put((idx, str(ev.get("event")), ev.get("data")))
        self.ev_queue.put((idx, "__EOF__", None))

    def _err_dump(self) -> str:
        chunks = []
        for idx, ep in enumerate(self.err_paths):
            try:
                self.err_fhs[idx].flush()
            except Exception:
                pass
            if ep.exists():
                txt = ep.read_text(encoding="utf-8", errors="replace")[-2500:]
                if txt.strip():
                    chunks.append(f"--- client {idx} stderr ---\n{txt}")
        return "\n".join(chunks)

    def _send_per_client(self, builder: Callable[[int], str]) -> None:
        for idx, p in enumerate(self.procs):
            assert p.stdin is not None
            p.stdin.write(builder(idx))
            p.stdin.flush()

    def _wait_all(
        self,
        expected_event: str,
        active_monitor: WorkerResourceMonitor | None = None,
        measure_on_overlap: bool = False,
    ) -> list[dict[str, Any]]:
        collected: dict[int, dict[str, Any]] = {}
        barrier_waiting: dict[str, set[int]] = {}
        overlap_active = 0
        while len(collected) < self.num_clients:
            idx, name, data = self.ev_queue.get()
            if name == "__EOF__":
                raise RuntimeError(
                    f"BenchClient ({self.tag}, client {idx}) exited prematurely while waiting for "
                    f"'{expected_event}':\n{self._err_dump()}"
                )
            if name == "barrier":
                bname = str(data["name"])
                waiters = barrier_waiting.setdefault(bname, set())
                waiters.add(idx)
                if len(waiters) == self.num_clients:
                    barrier_waiting.pop(bname, None)
                    self._send_per_client(lambda _i: "GO\n")
            elif name == "phase_boundary":
                phase_b = str(data["phase"])
                if measure_on_overlap and active_monitor is not None:
                    if phase_b == "overlap_start":
                        if overlap_active == 0:
                            active_monitor.start_measured()
                        overlap_active += 1
                    elif phase_b == "overlap_end":
                        overlap_active = max(0, overlap_active - 1)
                        if overlap_active == 0:
                            active_monitor.stop_measured()
                if active_monitor is not None:
                    active_monitor.on_phase_boundary(phase_b)
            elif name == expected_event:
                collected[idx] = data
            else:
                raise RuntimeError(
                    f"BenchClient ({self.tag}, client {idx}) emitted unexpected event '{name}' "
                    f"while waiting for '{expected_event}':\n{self._err_dump()}"
                )
        return [collected[i] for i in range(self.num_clients)]

    def start_and_prewarm(self) -> None:
        base_app_id = str(self.client_cfg.get("appId", f"bench-{self.tag}"))
        for idx in range(self.num_clients):
            suffix = f"-c{idx}" if self.num_clients > 1 else ""
            cfg_i = dict(self.client_cfg)
            cfg_i["appId"] = f"{base_app_id}{suffix}"
            cfg_path = self.work_dir / f"client-{self.tag}{suffix}.json"
            cfg_path.write_text(json.dumps(cfg_i, indent=2), encoding="utf-8")
            err_path = self.work_dir / f"client-{self.tag}{suffix}.err.log"
            err_fh = open(err_path, "w", encoding="utf-8")
            self.err_paths.append(err_path)
            self.err_fhs.append(err_fh)

            cmd = [
                "java",
                *JVM_CLIENT_FLAGS,
                f"-Dlog4j2.configurationFile=file://{LOG4J_QUIET}",
                "-cp",
                self.runtime_cp,
                "org.apache.celeborn.bench.BenchClient",
                str(cfg_path),
            ]
            env = {**os.environ, "CELEBORN_LOCAL_HOSTNAME": "127.0.0.1"}
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=err_fh,
                text=True,
                env=env,
                start_new_session=True,
            )
            _ACTIVE_PROCS.append(proc)
            self.procs.append(proc)
            threading.Thread(target=self._reader, args=(idx, proc), daemon=True).start()

        if self.client_cfg.get("clientWarmup") is not None:
            self._wait_all("client_warmup_done")

    def run_trial(
        self,
        warm_monitor: WorkerResourceMonitor,
        labels: dict[str, str],
        trial_dir: Path,
        trial_tag: str,
        control_port: int,
        metrics_enabled: bool = True,
        on_measure_done: Callable[[dict[str, Any]], None] | None = None,
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None, dict[str, Any], dict[str, Any], dict[str, Any]]:
        cold_lat_paths = [trial_dir / f"lat-cold-{trial_tag}-c{i}.bin" for i in range(self.num_clients)] if self.num_clients > 1 else []
        measure_lat_paths = [trial_dir / f"lat-measure-{trial_tag}-c{i}.bin" for i in range(self.num_clients)] if self.num_clients > 1 else []

        def _cmd(verb: str, paths: list[Path], sync_phases: bool = False) -> Callable[[int], str]:
            def _build(idx: int) -> str:
                payload: dict[str, Any] = {"workerLabels": labels}
                if paths:
                    payload["samplesPath"] = str(paths[idx])
                if sync_phases:
                    payload["syncPhases"] = True
                return f"{verb} {json.dumps(payload)}\n"
            return _build

        cold_monitor: WorkerResourceMonitor | None = None
        cold_data: dict[str, Any] | None = None
        active_monitor: WorkerResourceMonitor | None = None
        defer_overlap = self.mode == "mixed_rw"
        sync_phases = self.num_clients > 1

        try:
            if self.has_cold:
                cold_monitor = WorkerResourceMonitor(warm_monitor.workers, interval_s=warm_monitor.interval_s)
                cold_monitor.idle = dict(warm_monitor.idle)
                cold_monitor.snapshot_evicted_files(after=False)
                if not defer_overlap:
                    cold_monitor.start_measured()
                active_monitor = cold_monitor
                self._send_per_client(_cmd("RUN_COLD", cold_lat_paths, sync_phases=sync_phases))
                cold_raw = self._wait_all(
                    "cold_done", active_monitor=cold_monitor, measure_on_overlap=defer_overlap
                )
                cold_monitor.stop_measured()
                active_monitor = None
                cold_monitor.snapshot_live_memory_bytes()
                cold_monitor.snapshot_evicted_files(after=True)
                cold_data = _aggregate_client_phase_results(cold_raw, cold_lat_paths, cold_monitor.phase_wall_s, self.mode)
                self._send_per_client(lambda _i: "CLEANUP_PENDING\n")
                self._wait_all("cleanup_pending_done")
                wait_workers_cleaned(warm_monitor.workers, control_port, metrics_enabled=metrics_enabled)

            self._send_per_client(_cmd("RUN_WARMUP", []))
            warmup_data = _aggregate_client_phase_results(self._wait_all("warmup_done"), [], {}, self.mode)
            wait_workers_cleaned(warm_monitor.workers, control_port, metrics_enabled=metrics_enabled)

            warm_monitor.snapshot_evicted_files(after=False)
            if not defer_overlap:
                warm_monitor.start_measured()
            active_monitor = warm_monitor
            self._send_per_client(_cmd("RUN_MEASURE", measure_lat_paths, sync_phases=sync_phases))
            meas_raw = self._wait_all(
                "measure_done", active_monitor=warm_monitor, measure_on_overlap=defer_overlap
            )
            warm_monitor.stop_measured()
            active_monitor = None
            measure_data = _aggregate_client_phase_results(meas_raw, measure_lat_paths, warm_monitor.phase_wall_s, self.mode)

            if on_measure_done is not None:
                on_measure_done(measure_data)
            warm_monitor.snapshot_live_memory_bytes()
            warm_monitor.snapshot_evicted_files(after=True)
            self._send_per_client(lambda _i: "CLEANUP_PENDING\n")
            self._wait_all("cleanup_pending_done")
        finally:
            if active_monitor is not None:
                active_monitor.stop_measured()

        def _summarize_phase(mon: WorkerResourceMonitor, data: dict[str, Any]) -> dict[str, Any]:
            logical_bytes = int(data["bytesPushed"])
            fetched_bytes = int(data["bytesFetched"])
            pushed_wire_bytes = logical_bytes * self.replicate_mult
            wall_s = float(data.get("totalSeconds") or 0.0) or None
            return mon.summarize(
                logical_bytes=logical_bytes,
                wire_bytes=pushed_wire_bytes + fetched_bytes,
                pushed_wire_bytes=pushed_wire_bytes,
                fetched_bytes=fetched_bytes,
                wall_seconds=wall_s,
            )

        cold_resources = (
            _summarize_phase(cold_monitor, cold_data)
            if cold_data is not None and cold_monitor is not None
            else None
        )
        return cold_data, cold_resources, warmup_data, measure_data, _summarize_phase(warm_monitor, measure_data)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for p in self.procs:
            try:
                if p.stdin is not None and not p.stdin.closed:
                    p.stdin.write("QUIT\n")
                    p.stdin.flush()
            except Exception:
                pass
        for p in self.procs:
            try:
                p.wait(timeout=2.0)
            except Exception:
                pass
            terminate_proc(p, force=True)
        for fh in self.err_fhs:
            try:
                fh.close()
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Trial Aggregation & Scenario Runners
# ---------------------------------------------------------------------------

_PHASE_SUMMARY_METRICS: list[tuple[str, Callable[[dict[str, Any], dict[str, Any]], float | None]]] = [
    ("push_mib_per_sec", lambda m, _r: float(m["pushMiBPerSec"])),
    ("fetch_mib_per_sec", lambda m, _r: float(m["fetchMiBPerSec"])),
    ("end_to_end_mib_per_sec", lambda m, _r: float(m["endToEndMiBPerSec"])),
    ("commit_seconds", lambda m, _r: float(m["commitSeconds"])),
    ("p50_ms", lambda m, _r: float(m.get("pushLatency", {}).get("overall", {}).get("p50_ms", 0.0))),
    ("p95_ms", lambda m, _r: float(m.get("pushLatency", {}).get("overall", {}).get("p95_ms", 0.0))),
    ("p99_ms", lambda m, _r: float(m.get("pushLatency", {}).get("overall", {}).get("p99_ms", 0.0))),
    ("p99_9_ms", lambda m, _r: float(m.get("pushLatency", {}).get("overall", {}).get("p99_9_ms", 0.0))),
    ("idle_rss_mib", lambda _m, r: float(r["idle_rss_mib"])),
    ("idle_phys_footprint_mib", lambda _m, r: float(r.get("idle_phys_footprint_mib", r["idle_rss_mib"]))),
    ("peak_rss_mib", lambda _m, r: float(r["peak_rss_mib"])),
    ("peak_phys_footprint_mib", lambda _m, r: float(r["peak_phys_footprint_mib"])),
    ("live_memory_storage_mib", lambda _m, r: float(r["live_memory_storage_mib"]) if r.get("live_memory_storage_mib") is not None else None),
    ("runtime_overhead_mib", lambda _m, r: float(r["runtime_overhead_mib"]) if r.get("runtime_overhead_mib") is not None else None),
    ("evicted_files", lambda _m, r: float(r["evicted_files"]) if r.get("evicted_files") is not None else None),
    ("cpu_total_s", lambda _m, r: float(r["cpu_total_s"])),
    ("cpu_util_pct", lambda _m, r: float(r.get("cpu_util_pct") or 0.0)),
    ("cpu_s_per_gib_wire", lambda _m, r: float(r["cpu_s_per_gib_wire"] or 0.0)),
    ("push_cpu_s_per_gib", lambda _m, r: float(r.get("by_phase", {}).get("push", {}).get("cpu_s_per_gib") or 0.0)),
    ("fetch_cpu_s_per_gib", lambda _m, r: float(r.get("by_phase", {}).get("fetch", {}).get("cpu_s_per_gib") or 0.0)),
    ("gc_pause_count", lambda _m, r: float(r.get("gc", {}).get("pause_count", 0))),
    ("gc_full_count", lambda _m, r: float(r.get("gc", {}).get("full_gc_count", 0))),
    ("gc_pause_total_ms", lambda _m, r: float(r.get("gc", {}).get("pause_total_ms", 0.0))),
    ("gc_pause_max_ms", lambda _m, r: float(r.get("gc", {}).get("pause_max_ms", 0.0))),
]


def _summarize_phase_trials(
    trials: list[dict[str, Any]],
    measured_key: str,
    resources_key: str,
) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for name, extract in _PHASE_SUMMARY_METRICS:
        vals = [v for t in trials if (v := extract(t[measured_key], t[resources_key])) is not None]
        if vals:
            out[name] = summary_stats(vals)
    return out


def aggregate_trial_records(trials: list[dict[str, Any]]) -> dict[str, Any]:
    """Computes median + IQR summary across interleaved trials (cold and warm)
    and selects the representative median-push trial.
    """
    assert trials
    push_vals = [float(t["measured"]["pushMiBPerSec"]) for t in trials]
    med_push = statistics.median(push_vals)
    rep_idx = min(range(len(trials)), key=lambda i: abs(push_vals[i] - med_push))
    rep = dict(trials[rep_idx])
    rep["trial_count"] = len(trials)
    rep["trials"] = trials
    rep["summary"] = _summarize_phase_trials(trials, "measured", "resources")
    if all(t.get("cold_measured") is not None and t.get("cold_resources") is not None for t in trials):
        rep["cold_summary"] = _summarize_phase_trials(trials, "cold_measured", "cold_resources")
    return rep


def run_cold_start_benchmark(
    runtime_cp: str,
    rust_bin: Path,
    runs: int,
    tmp_root: Path,
    base_worker_props: dict[str, str],
    rust_tokio_threads: int | None,
    worker_cores: int,
) -> dict[str, Any]:
    print(f"\n=== [1/8] Cold Start Benchmark ({runs} alternating runs per worker) ===", flush=True)
    scen_dir = tmp_root / "cold_start"
    scen_dir.mkdir(parents=True, exist_ok=True)
    master_proc, master_port, control_port = start_master(runtime_cp, "HDD", scen_dir)

    results: dict[str, list[float]] = {"jvm": [], "rust": []}
    idle_rss: dict[str, list[float]] = {"jvm": [], "rust": []}
    idle_phys: dict[str, list[float]] = {"jvm": [], "rust": []}

    try:
        for i in range(runs):
            order = ["jvm", "rust"] if i % 2 == 0 else ["rust", "jvm"]
            for kind in order:
                run_dir = scen_dir / f"{kind}-run-{i}"
                run_dir.mkdir(parents=True, exist_ok=True)
                worker = spawn_worker(
                    kind, f"{kind}-{i}", master_port, runtime_cp, rust_bin, run_dir,
                    extra_props=base_worker_props, rust_tokio_threads=rust_tokio_threads,
                    worker_cores=worker_cores, worker_index=0,
                )
                try:
                    ms = wait_worker_registered(worker, control_port)
                    st = read_proc_stats(worker["proc"].pid)
                    results[kind].append(ms)
                    if st is not None:
                        idle_rss[kind].append(st["rss_bytes"] / (1024.0 * 1024.0))
                        idle_phys[kind].append(st["phys_footprint_bytes"] / (1024.0 * 1024.0))
                    print(
                        f"  run {i + 1}/{runs} [{kind:4s}]: {ms:7.1f} ms"
                        + (f"  (idle RSS {idle_rss[kind][-1]:.1f} MiB)" if idle_rss[kind] else ""),
                        flush=True,
                    )
                finally:
                    stop_worker(worker)
                    http_json(f"http://127.0.0.1:{control_port}/clear-workers", method="POST")
                    shutil.rmtree(run_dir, ignore_errors=True)
    finally:
        stop_master(master_proc, control_port)

    return {
        "runs_per_worker": runs,
        "worker_cores": worker_cores,
        "rust_tokio_threads": rust_tokio_threads,
        **{
            kind: {
                "startup_ms": summary_stats(results[kind]),
                "idle_rss_mib": summary_stats(idle_rss[kind]),
                "idle_phys_footprint_mib": summary_stats(idle_phys[kind]),
            }
            for kind in ("jvm", "rust")
        },
    }


def run_scenario(
    name: str,
    title: str,
    runtime_cp: str,
    rust_bin: Path,
    tmp_root: Path,
    storage_types: str,
    worker_props: dict[str, str],
    client_template: dict[str, Any],
    trials: int,
    rust_tokio_threads: int | None,
    worker_cores: int,
    replicated: bool = False,
    assert_zero_disk: bool = False,
    assert_eviction: bool = False,
    jvm_mem: dict[str, str] | None = None,
    rust_offheap: str | None = None,
) -> dict[str, Any]:
    """Runs an interleaved multi-trial scenario for either single-worker (jvm vs rust)
    or 2-worker replicated topologies (jvm_to_jvm, rust_to_rust, mixed_interop).
    """
    num_clients = int(client_template.get("numClients", 1))
    print(
        f"\n=== {title} ({trials} interleaved trial{'s' if trials != 1 else ''}, "
        f"clients={num_clients}, worker_cores={worker_cores or 'auto'}) ===",
        flush=True,
    )
    scen_dir = tmp_root / name
    scen_dir.mkdir(parents=True, exist_ok=True)

    if replicated:
        topo_specs: dict[str, list[tuple[str, str]]] = {
            "jvm_to_jvm": [("jvm", "jvm-1"), ("jvm", "jvm-2")],
            "rust_to_rust": [("rust", "rust-1"), ("rust", "rust-2")],
            "mixed_interop": [("jvm", "jvm-worker"), ("rust", "rust-worker")],
        }
        even_order = ["jvm_to_jvm", "rust_to_rust", "mixed_interop"]
        odd_order = ["rust_to_rust", "jvm_to_jvm", "mixed_interop"]
    else:
        topo_specs = {"jvm": [("jvm", "jvm")], "rust": [("rust", "rust")]}
        even_order = ["jvm", "rust"]
        odd_order = ["rust", "jvm"]

    per_topo_trials: dict[str, list[dict[str, Any]]] = {k: [] for k in topo_specs}

    # Start ONE BenchMaster and ONE pre-warmed BenchClientPool for all alternating trials in this scenario.
    master_proc, master_port, control_port = start_master(runtime_cp, storage_types, scen_dir)
    prewarm_workers: list[dict[str, Any]] = []
    client_pool: BenchClientPool | None = None
    try:
        prewarm_dir = scen_dir / "prewarm"
        prewarm_dir.mkdir(parents=True, exist_ok=True)
        prewarm_count = 2 if replicated else 1
        for idx in range(prewarm_count):
            prewarm_workers.append(
                spawn_worker(
                    "rust", f"prewarm-{idx + 1}", master_port, runtime_cp, rust_bin,
                    prewarm_dir, extra_props=worker_props, rust_tokio_threads=rust_tokio_threads,
                    worker_cores=worker_cores, worker_index=idx, rust_offheap=rust_offheap,
                )
            )
        for pw in prewarm_workers:
            wait_worker_registered(pw, control_port)

        pool_cfg = {
            **{k: v for k, v in client_template.items() if k != "numClients"},
            "masterPort": master_port,
            "replicate": replicated,
            "storageTypes": storage_types,
            "appId": f"bench-{name}",
            "clientWarmup": dict(client_template["warmup"]),
            "workerLabels": {},
        }
        client_pool = BenchClientPool(
            runtime_cp, pool_cfg, scen_dir, name, num_clients=num_clients
        )
        client_pool.start_and_prewarm()

        # Tear down throwaway prewarm worker(s) once before running alternating trials on brand-new target workers.
        for pw in prewarm_workers:
            stop_worker(pw)
        prewarm_workers = []
        shutil.rmtree(prewarm_dir, ignore_errors=True)
        http_json(f"http://127.0.0.1:{control_port}/clear-workers", method="POST")

        for trial_idx in range(trials):
            order = even_order if trial_idx % 2 == 0 else odd_order
            for topo_name in order:
                specs = topo_specs[topo_name]
                run_dir = scen_dir / f"{topo_name}-t{trial_idx}"
                run_dir.mkdir(parents=True, exist_ok=True)
                workers: list[dict[str, Any]] = []
                reg_times: dict[str, float] = {}
                disk_snapshot: dict[str, Any] = {}
                try:
                    for w_idx, (kind, label) in enumerate(specs):
                        workers.append(
                            spawn_worker(
                                kind, label, master_port, runtime_cp, rust_bin, run_dir,
                                extra_props=worker_props, rust_tokio_threads=rust_tokio_threads,
                                worker_cores=worker_cores, worker_index=w_idx,
                                jvm_mem=jvm_mem, rust_offheap=rust_offheap,
                            )
                        )
                    reg_times = {
                        w["label"]: round(wait_worker_registered(w, control_port), 2)
                        for w in workers
                    }
                    time.sleep(0.25)
                    warm_monitor = WorkerResourceMonitor(workers, interval_s=0.1)
                    warm_monitor.snapshot_idle()

                    labels: dict[str, str] = {}
                    for w in workers:
                        addr = f"127.0.0.1:{w['ports']['push']}"
                        if topo_name == "mixed_interop":
                            labels[addr] = (
                                "jvm_primary_to_rust_replica"
                                if w["kind"] == "jvm"
                                else "rust_primary_to_jvm_replica"
                            )
                        else:
                            labels[addr] = w["label"]

                    def _verify_disk_before_cleanup(measured_data: dict[str, Any]) -> None:
                        if replicated:
                            disk_by_worker: dict[str, dict[str, int]] = {}
                            min_expected = int(measured_data["bytesPushed"]) // max(
                                1, int(measured_data.get("iterations", 1))
                            )
                            for w in workers:
                                b, f = directory_size_bytes(w["storage_dir"])
                                disk_by_worker[w["label"]] = {"bytes": b, "files": f}
                                if b < min_expected:
                                    raise RuntimeError(
                                        f"Replication storage verification failed on {topo_name}/{w['label']}: "
                                        f"disk_bytes={b} < expected_per_iter={min_expected}"
                                    )
                            disk_snapshot["disk_by_worker"] = disk_by_worker
                            disk_snapshot["replica_disk_verified"] = True
                        else:
                            disk_bytes, disk_files = directory_size_bytes(workers[0]["storage_dir"])
                            if assert_zero_disk and disk_bytes > 0:
                                raise RuntimeError(
                                    f"Scenario {name} ({topo_name} trial {trial_idx + 1}) spilled {disk_bytes} bytes "
                                    f"({disk_files} files) to disk despite MEMORY tier assertion"
                                )
                            disk_snapshot["post_run_disk_bytes"] = disk_bytes
                            disk_snapshot["post_run_disk_files"] = disk_files

                    try:
                        cold_measured, cold_resources, warmup, measured, resources = client_pool.run_trial(
                            warm_monitor=warm_monitor,
                            labels=labels,
                            trial_dir=run_dir,
                            trial_tag=f"{name}-{topo_name}-t{trial_idx}",
                            control_port=control_port,
                            metrics_enabled=worker_props.get("celeborn.metrics.enabled", "true") == "true",
                            on_measure_done=_verify_disk_before_cleanup,
                        )
                    except Exception as exc:
                        worker_tails = []
                        for w in workers:
                            try:
                                w["log_fh"].flush()
                            except Exception:
                                pass
                            if w["log_path"].exists():
                                tail = w["log_path"].read_text(encoding="utf-8", errors="replace")[-2000:]
                                if tail.strip():
                                    worker_tails.append(f"--- worker {w['label']} ({w['kind']}) log ---\n{tail}")
                        if worker_tails:
                            raise RuntimeError(f"{exc}\n" + "\n".join(worker_tails)) from exc
                        raise

                    if (
                        assert_eviction
                        and worker_props.get("celeborn.metrics.enabled", "true") == "true"
                        and (resources.get("evicted_files") or 0) <= 0
                    ):
                        raise RuntimeError(
                            f"Scenario {name} ({topo_name} trial {trial_idx + 1}) recorded 0 MEMORY->SSD "
                            f"file evictions during measured pass (live_mem={resources.get('live_memory_storage_mib')} MiB)"
                        )

                    record: dict[str, Any] = {
                        "trial": trial_idx,
                        "order_index": order.index(topo_name),
                        "cold_measured": cold_measured,
                        "cold_resources": cold_resources,
                        "warmup": warmup,
                        "measured": measured,
                        "resources": resources,
                    }
                    if replicated:
                        if topo_name == "mixed_interop":
                            by_target = measured.get("pushLatency", {}).get("by_target", {})
                            if (
                                "jvm_primary_to_rust_replica" not in by_target
                                or "rust_primary_to_jvm_replica" not in by_target
                            ):
                                raise RuntimeError(
                                    f"Mixed interop did not exercise both directions! by_target={list(by_target.keys())}"
                                )
                        record.update({"register_ms": reg_times, **disk_snapshot})
                    else:
                        record.update({"register_ms": next(iter(reg_times.values())), **disk_snapshot})

                    per_topo_trials[topo_name].append(record)
                    lat = measured.get("pushLatency", {}).get("overall", {})
                    by_p = resources.get("by_phase", {})
                    push_cpu = by_p.get("push", {}).get("cpu_s_per_gib")
                    fetch_cpu = by_p.get("fetch", {}).get("cpu_s_per_gib")
                    gc = resources.get("gc", {})
                    util = resources.get("cpu_util_pct")
                    gc_str = (
                        f" | GC={gc['pause_count']}({gc['pause_total_ms']:.0f}ms/max {gc['pause_max_ms']:.1f}ms)"
                        if gc.get("pause_count", 0) > 0
                        else ""
                    )
                    util_str = f" util={util:.0f}%" if util is not None else ""
                    cold_str = ""
                    if cold_measured is not None:
                        clat = cold_measured.get("pushLatency", {}).get("overall", {})
                        cold_str = (
                            f" | cold: push={cold_measured['pushMiBPerSec']:6.1f} "
                            f"fetch={cold_measured['fetchMiBPerSec']:6.1f} "
                            f"p99={clat.get('p99_ms', 0.0):5.2f}ms"
                        )
                    tail_status = "replicaDisk=OK" if replicated else f"integrity={'OK' if measured['integrityVerified'] else 'FAIL'}"
                    cpu_detail = (
                        f"wire={resources['cpu_s_per_gib_wire']} s/GiB"
                        if client_template.get("mode") == "mixed_rw"
                        else f"push={push_cpu} fetch={fetch_cpu} s/GiB"
                    )
                    ov_str = (
                        f" (overhead={resources['runtime_overhead_mib']:.0f})"
                        if resources.get("runtime_overhead_mib") is not None
                        else ""
                    )
                    evict_str = (
                        f" evicted={resources['evicted_files']}"
                        if assert_eviction and resources.get("evicted_files") is not None
                        else ""
                    )
                    print(
                        f"  t{trial_idx + 1}/{trials} [{topo_name:{13 if replicated else 4}s}] warm: "
                        f"push={measured['pushMiBPerSec']:7.1f} MiB/s | fetch={measured['fetchMiBPerSec']:7.1f} MiB/s | "
                        f"p99={lat.get('p99_ms', 0.0):5.2f} p99.9={lat.get('p99_9_ms', 0.0):5.2f} ms | "
                        f"footprint={resources['idle_phys_footprint_mib']:.0f}->{resources['peak_phys_footprint_mib']:6.1f} MiB"
                        f"{ov_str}{evict_str} | "
                        f"CPU={resources['cpu_total_s']:5.2f}s ({cpu_detail}{util_str}){gc_str}"
                        f"{cold_str} | {tail_status}",
                        flush=True,
                    )
                    if topo_name == "mixed_interop":
                        for direction, dlat in measured.get("pushLatency", {}).get("by_target", {}).items():
                            print(
                                f"      dir {direction}: n={dlat['count']} "
                                f"p50={dlat['p50_ms']:.2f}ms p95={dlat['p95_ms']:.2f}ms "
                                f"p99={dlat['p99_ms']:.2f}ms p99.9={dlat['p99_9_ms']:.2f}ms",
                                flush=True,
                            )
                finally:
                    for w in workers:
                        stop_worker(w)
                    try:
                        http_json(f"http://127.0.0.1:{control_port}/clear-workers", method="POST", timeout=5.0)
                    except Exception:
                        pass
                    shutil.rmtree(run_dir, ignore_errors=True)
    finally:
        if client_pool is not None:
            client_pool.close()
        for pw in prewarm_workers:
            stop_worker(pw)
        stop_master(master_proc, control_port)
        shutil.rmtree(scen_dir, ignore_errors=True)

    out: dict[str, Any] = {
        "trials": trials,
        "worker_cores": worker_cores,
        "num_clients": num_clients,
        "rust_tokio_threads": rust_tokio_threads,
        "jvm_mem_override": jvm_mem,
        "rust_offheap_override": rust_offheap,
        "workload": {
            "mode": client_template["mode"],
            "numClients": num_clients,
            **({"replicate": True} if replicated else {}),
            "cold": client_template.get("cold"),
            "warmup": client_template["warmup"],
            "measure": client_template["measure"],
        },
    }
    if replicated:
        out["topologies"] = {k: aggregate_trial_records(per_topo_trials[k]) for k in even_order}
    else:
        out["storage_types"] = storage_types
        out["extra_worker_props"] = worker_props
        for kind in ("jvm", "rust"):
            out[kind] = aggregate_trial_records(per_topo_trials[kind])
    return out


# ---------------------------------------------------------------------------
# Metadata & Markdown Report Generation
# ---------------------------------------------------------------------------

def cmd_out(cmd: list[str]) -> str:
    res = subprocess.run(cmd, capture_output=True, text=True)
    return res.stdout.strip() or res.stderr.strip()


def collect_environment(
    celeborn_source: Path,
    rust_bin: Path,
    shared_props: dict[str, str],
    worker_cores: int,
    tokio_threads_mode: str,
    jvm_io_mode: str,
    trials: int,
) -> dict[str, Any]:
    is_mac = platform.system() == "Darwin"
    cpu_brand = cmd_out(["sysctl", "-n", "machdep.cpu.brand_string"]) if is_mac else platform.processor()
    mem_bytes = (
        int(cmd_out(["sysctl", "-n", "hw.memsize"]))
        if is_mac
        else os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    )
    os_ver = (
        f"macOS {cmd_out(['sw_vers', '-productVersion'])} ({cmd_out(['sw_vers', '-buildVersion'])})"
        if is_mac
        else platform.platform()
    )
    java_ver = cmd_out(["java", "-version"]).splitlines()[0]
    rustc_ver = cmd_out(["rustc", "--version"])
    # Exercise binary once before cold-start timing so OS binary verification cache does not skew run 1.
    _ = cmd_out([str(rust_bin), "--help"])
    taskset_active = linux_taskset_cores(worker_cores, 0) is not None
    return {
        "timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "os": os_ver,
        "arch": platform.machine(),
        "cpu": cpu_brand,
        "logical_cpus": os.cpu_count(),
        "memory_gib": round(mem_bytes / (1024 ** 3), 2),
        "java_version": java_ver,
        "rustc_version": rustc_ver,
        "celeborn_worker_rs_git_sha": cmd_out(["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"]),
        "celeborn_worker_rs_git_dirty": bool(cmd_out(["git", "-C", str(REPO_ROOT), "status", "--porcelain"])),
        "celeborn_worker_rs_binary": str(rust_bin),
        "celeborn_jvm_source": str(celeborn_source),
        "celeborn_jvm_git_sha": cmd_out(["git", "-C", str(celeborn_source), "rev-parse", "HEAD"]),
        "celeborn_jvm_version": "0.7.0",
        "worker_cores": worker_cores,
        "linux_taskset_pinning": taskset_active,
        "jvm_worker_flags": build_jvm_worker_flags(worker_cores),
        "rust_worker_env": RUST_WORKER_ENV,
        "tokio_threads_mode": tokio_threads_mode,
        "jvm_io_mode": jvm_io_mode,
        "steady_state_trials": trials,
        "shared_worker_properties": shared_props,
        "jvm_master_flags": JVM_MASTER_FLAGS,
        "jvm_client_flags": JVM_CLIENT_FLAGS,
    }


def fmt_ratio(num: float | None, den: float | None, suffix: str = "x") -> str:
    if num is None or den is None or den == 0:
        return "n/a"
    return f"{num / den:.2f}{suffix}"


def fmt_med_iqr(stats: dict[str, Any], decimals: int = 1) -> str:
    med = stats["median"]
    return f"{med:.{decimals}f}" if stats.get("count", 1) <= 1 else f"{med:.{decimals}f} (IQR {stats['iqr']:.{decimals}f})"


def fmt_gc(gc_or_summary: dict[str, Any] | None) -> str:
    if not gc_or_summary:
        return "0"
    if "pause_count" in gc_or_summary:
        cnt = int(gc_or_summary.get("pause_count", 0))
        if cnt == 0:
            return "0"
        tot = float(gc_or_summary.get("pause_total_ms", 0.0))
        mx = float(gc_or_summary.get("pause_max_ms", 0.0))
        full = int(gc_or_summary.get("full_gc_count", 0))
    else:
        cnt = int(round(gc_or_summary.get("gc_pause_count", {}).get("median", 0.0)))
        if cnt == 0:
            return "0"
        tot = float(gc_or_summary.get("gc_pause_total_ms", {}).get("median", 0.0))
        mx = float(gc_or_summary.get("gc_pause_max_ms", {}).get("median", 0.0))
        full = int(round(gc_or_summary.get("gc_full_count", {}).get("median", 0.0)))
    full_s = f", {full} full" if full > 0 else ""
    return f"{cnt} ({tot:.1f}ms / max {mx:.1f}ms{full_s})"


def _fmt_opt_med_iqr(stats: dict[str, Any] | None, decimals: int = 1) -> str:
    return fmt_med_iqr(stats, decimals) if stats is not None else "-"


def _fmt_bold_pair_str(
    a_val: float,
    b_val: float,
    a_str: str,
    b_str: str,
    lower_is_better: bool = False,
) -> tuple[str, str]:
    a_wins = a_val < b_val if lower_is_better else a_val > b_val
    b_wins = b_val < a_val if lower_is_better else b_val > a_val
    return (f"**{a_str}**" if a_wins else a_str, f"**{b_str}**" if b_wins else b_str)


def _fmt_java_short(java_version: str) -> str:
    parts = java_version.split()
    if len(parts) >= 3 and parts[1].lower() == "version":
        vendor = parts[0]
        ver = parts[2].strip('"')
        label = "OpenJDK" if vendor.lower() == "openjdk" else ("Java" if vendor.lower() == "java" else vendor)
        return f"{label} `{ver}`"
    return f"`{java_version}`"


def render_markdown(report: dict[str, Any]) -> str:
    env = report["environment"]
    b = report["benchmarks"]
    mode_label = "SMOKE" if report["smoke"] else "FULL"
    metrics_enabled = env["shared_worker_properties"].get("celeborn.metrics.enabled", "true")
    wcores = env.get("worker_cores", DEFAULT_WORKER_CORES)
    pin_desc = (
        f"{wcores} cores (Linux `taskset` + thread/JVM caps)"
        if env.get("linux_taskset_pinning")
        else (f"{wcores} threads / `-XX:ActiveProcessorCount={wcores}` (no OS core pinning on macOS)" if wcores > 0 else "unconstrained")
    )
    lines: list[str] = [
        f"# celeborn-worker-rs vs Apache Celeborn 0.7.0 JVM Worker ({mode_label})",
        "",
        "## Environment & Configuration Parity",
        "",
        f"- **Timestamp (UTC):** `{env['timestamp_utc']}`",
        f"- **Hardware:** {env['cpu']} ({env['logical_cpus']} logical CPUs, {env['memory_gib']} GiB RAM, `{env['arch']}`)",
        f"- **OS:** {env['os']}",
        f"- **Java:** `{env['java_version']}`",
        f"- **Rust:** `{env['rustc_version']}`",
        f"- **`celeborn-worker-rs` commit:** `{env['celeborn_worker_rs_git_sha']}` (`--release`, `unsafe_code = \"forbid\"`)",
        f"- **Apache Celeborn JVM commit:** `{env['celeborn_jvm_git_sha']}` (`v{env['celeborn_jvm_version']}`)",
        f"- **Worker Core Cap:** {pin_desc}",
        f"- **Thread / Transport / Metrics Parity:** `tokio_threads={env['tokio_threads_mode']}`, `jvm_io_mode={env['jvm_io_mode']}`, `celeborn.metrics.enabled={metrics_enabled}`, `trials={env['steady_state_trials']}` (alternating order)",
        "- **Driver:** Unchanged Apache Celeborn 0.7.0 JVM `Master`, `LifecycleManager`, and `ShuffleClientImpl` in isolated OS processes",
        "- **Methodology Notes:** Both workers share identical `worker.properties`, matched core/thread caps, matched direct/off-heap memory budgets (default 2 GiB; 512 MiB JVM heap / 1 GiB off-heap in `memory_pressure`), WARN-level logging, pre-warmed client isolation before the Cold pass, explicit C2-JIT warmup passes excluded from timing, barrier-synchronized multi-client phases, per-phase worker CPU accounting, private memory footprint tracking (`ri_phys_footprint` on macOS, `RssAnon + VmSwap` on Linux) plus runtime overhead above live buffered shuffle data (`Peak Footprint - Live MemTier`), JVM unified GC pause logging (`-Xlog:gc`, representative median trial), fresh temp storage dirs per trial, and 100% per-record CRC32 + exact-once BitSet verification.",
        "",
    ]

    present_singles = [
        (s["name"], s["heading"])
        for s in SCENARIO_SPECS
        if not s.get("replicated") and s["name"] in b
    ]
    if present_singles or "replicated_push" in b:
        lines += [
            "## Executive Summary (C2-Warmed Steady-State)",
            "",
            "| Scenario | JVM Push / Fetch (MiB/s) | Rust Push / Fetch (MiB/s) | p99 / p99.9 (JVM vs Rust) | Idle -> Peak Footprint (JVM vs Rust) | Worker CPU-s/GiB Wire (JVM vs Rust) | JVM GC Pauses |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
        def _exec_row(label: str, jvm_rec: dict[str, Any], rust_rec: dict[str, Any]) -> str:
            js, rs = jvm_rec["summary"], rust_rec["summary"]
            jp, rp = _fmt_bold_pair(js["push_mib_per_sec"]["median"], rs["push_mib_per_sec"]["median"])
            jf, rf = _fmt_bold_pair(js["fetch_mib_per_sec"]["median"], rs["fetch_mib_per_sec"]["median"])
            j99, r99 = _fmt_bold_pair_str(
                js["p99_ms"]["median"],
                rs["p99_ms"]["median"],
                f"{js['p99_ms']['median']:.2f}/{js['p99_9_ms']['median']:.2f}",
                f"{rs['p99_ms']['median']:.2f}/{rs['p99_9_ms']['median']:.2f} ms",
                lower_is_better=True,
            )
            jfp, rfp = _fmt_bold_pair_str(
                js["peak_phys_footprint_mib"]["median"],
                rs["peak_phys_footprint_mib"]["median"],
                f"{js['idle_phys_footprint_mib']['median']:.0f}->{js['peak_phys_footprint_mib']['median']:.0f}",
                f"{rs['idle_phys_footprint_mib']['median']:.0f}->{rs['peak_phys_footprint_mib']['median']:.0f} MiB",
                lower_is_better=True,
            )
            jcpu, rcpu = _fmt_bold_pair(
                js["cpu_s_per_gib_wire"]["median"],
                rs["cpu_s_per_gib_wire"]["median"],
                decimals=3,
                lower_is_better=True,
            )
            return (
                f"| {label} | {jp} / {jf} | {rp} / {rf} | {j99} vs {r99} | "
                f"{jfp} vs {rfp} | {jcpu} vs {rcpu} "
                f"({fmt_ratio(js['cpu_s_per_gib_wire']['median'], rs['cpu_s_per_gib_wire']['median'])} less) | "
                f"{fmt_gc(jvm_rec['resources'].get('gc'))} |"
            )

        for key, _ in present_singles:
            lines.append(_exec_row(f"`{key}`", b[key]["jvm"], b[key]["rust"]))
        if "replicated_push" in b:
            rep = b["replicated_push"]["topologies"]
            if "jvm_to_jvm" in rep and "rust_to_rust" in rep:
                lines.append(_exec_row("`replicated_push` (2w)", rep["jvm_to_jvm"], rep["rust_to_rust"]))
        lines.append("")

    if "cold_start" in b:
        cs = b["cold_start"]
        jm, rm = cs["jvm"]["startup_ms"], cs["rust"]["startup_ms"]
        jr, rr = cs["jvm"]["idle_rss_mib"], cs["rust"]["idle_rss_mib"]
        jp, rp = cs["jvm"]["idle_phys_footprint_mib"], cs["rust"]["idle_phys_footprint_mib"]
        lines += [
            "## 1. Cold Start (Spawn -> Registered & Available on Master)",
            "",
            f"Runs per worker: `{cs['runs_per_worker']}` (alternating order, fresh temp storage dirs). Note: JVM uses `-Xms512m` initial heap.",
            "",
            "| Metric | JVM Worker (0.7.0) | Rust Worker (`--release`) | Comparison |",
            "| --- | ---: | ---: | ---: |",
            f"| Cold Start Median (ms) | {jm['median']:.1f} | {rm['median']:.1f} | **{fmt_ratio(jm['median'], rm['median'])} faster** |",
            f"| Cold Start IQR (ms) | {jm['iqr']:.1f} ({jm['p25']:.1f}-{jm['p75']:.1f}) | {rm['iqr']:.1f} ({rm['p25']:.1f}-{rm['p75']:.1f}) | - |",
            f"| Cold Start Min / Max (ms) | {jm['min']:.1f} / {jm['max']:.1f} | {rm['min']:.1f} / {rm['max']:.1f} | - |",
            f"| Post-Registration Idle Footprint (MiB) | {jp['median']:.1f} | {rp['median']:.1f} | **{fmt_ratio(jp['median'], rp['median'])} lower** |",
            f"| Post-Registration Idle RSS (MiB) | {jr['median']:.1f} | {rr['median']:.1f} | **{fmt_ratio(jr['median'], rr['median'])} lower** |",
            "",
        ]

    for key, heading in present_singles:
        sc = b[key]
        jm, jr, js = sc["jvm"]["measured"], sc["jvm"]["resources"], sc["jvm"]["summary"]
        rm, rr, rs = sc["rust"]["measured"], sc["rust"]["resources"], sc["rust"]["summary"]
        jcs, rcs = sc["jvm"].get("cold_summary"), sc["rust"].get("cold_summary")
        j_cold_gc = (sc["jvm"].get("cold_resources") or {}).get("gc")
        push_mib = jm["bytesPushed"] / (1024.0 * 1024.0)
        fetch_mib = jm["bytesFetched"] / (1024.0 * 1024.0)
        tokio_lbl = sc.get("rust_tokio_threads") or "auto"
        n_clients = sc.get("num_clients", 1)
        is_mixed = sc.get("workload", {}).get("mode") == "mixed_rw"
        mem_note = ""
        if sc.get("jvm_mem_override") or sc.get("rust_offheap_override"):
            jm_ov = sc.get("jvm_mem_override") or DEFAULT_JVM_WORKER_MEM
            mem_note = (
                f", memory cap: JVM `-Xmx{jm_ov['xmx']} -XX:MaxDirectMemorySize={jm_ov['direct']}` "
                f"vs Rust `OFFHEAP={sc.get('rust_offheap_override', '2g')}`"
            )
        wire_label = "Concurrent Bidirectional Wire (MiB/s)" if is_mixed else "End-to-End Wire (MiB/s)"
        lines += [
            f"## {heading}",
            "",
            f"Trials: `{sc.get('trials', 1)}` (alternating order), `clients={n_clients}`, `worker_cores={sc.get('worker_cores', wcores) or 'auto'}`, "
            f"`TOKIO_WORKER_THREADS={tokio_lbl}`{mem_note}, "
            f"warm payload: `{push_mib:.1f} MiB` pushed + `{fetch_mib:.1f} MiB` fetched (`{push_mib + fetch_mib:.1f} MiB` wire), "
            f"records verified: `{jm['recordsVerified']:,}` (JVM) / `{rm['recordsVerified']:,}` (Rust).",
            "",
            "| Metric | JVM Cold | Rust Cold | Rust vs JVM (Cold) | JVM Warm | Rust Warm | Rust vs JVM (Warm) |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
        if jcs is not None and rcs is not None:
            phase_cpu_rows = []
            if not is_mixed:
                phase_cpu_rows = [
                    f"| Push Phase CPU (CPU-s/GiB) | {jcs['push_cpu_s_per_gib']['median']:.3f} | {rcs['push_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(jcs['push_cpu_s_per_gib']['median'], rcs['push_cpu_s_per_gib']['median'])} less | {js['push_cpu_s_per_gib']['median']:.3f} | {rs['push_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(js['push_cpu_s_per_gib']['median'], rs['push_cpu_s_per_gib']['median'])} less |",
                    f"| Fetch Phase CPU (CPU-s/GiB) | {jcs['fetch_cpu_s_per_gib']['median']:.3f} | {rcs['fetch_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(jcs['fetch_cpu_s_per_gib']['median'], rcs['fetch_cpu_s_per_gib']['median'])} less | {js['fetch_cpu_s_per_gib']['median']:.3f} | {rs['fetch_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(js['fetch_cpu_s_per_gib']['median'], rs['fetch_cpu_s_per_gib']['median'])} less |",
                ]
            j_cold_ov = jcs.get("runtime_overhead_mib")
            r_cold_ov = rcs.get("runtime_overhead_mib")
            j_warm_ov = js.get("runtime_overhead_mib")
            r_warm_ov = rs.get("runtime_overhead_mib")
            cold_ov_ratio = (
                f"{fmt_ratio(j_cold_ov['median'], r_cold_ov['median'])} lower"
                if j_cold_ov is not None and r_cold_ov is not None
                else "-"
            )
            warm_ov_ratio = (
                f"{fmt_ratio(j_warm_ov['median'], r_warm_ov['median'])} lower"
                if j_warm_ov is not None and r_warm_ov is not None
                else "-"
            )
            j_live_s = f"{js['live_memory_storage_mib']['median']:.1f}" if "live_memory_storage_mib" in js else "n/a"
            r_live_s = f"{rs['live_memory_storage_mib']['median']:.1f}" if "live_memory_storage_mib" in rs else "n/a"
            evict_note = ""
            if "evicted_files" in js and "evicted_files" in rs and (js["evicted_files"]["median"] > 0 or rs["evicted_files"]["median"] > 0):
                evict_note = f" | Evicted Files `{js['evicted_files']['median']:.0f}` vs `{rs['evicted_files']['median']:.0f}`"
            lines += [
                f"| Push Throughput (MiB/s) | {fmt_med_iqr(jcs['push_mib_per_sec'])} | {fmt_med_iqr(rcs['push_mib_per_sec'])} | {fmt_ratio(rcs['push_mib_per_sec']['median'], jcs['push_mib_per_sec']['median'])} | {fmt_med_iqr(js['push_mib_per_sec'])} | {fmt_med_iqr(rs['push_mib_per_sec'])} | {fmt_ratio(rs['push_mib_per_sec']['median'], js['push_mib_per_sec']['median'])} |",
                f"| Fetch Throughput (MiB/s) | {fmt_med_iqr(jcs['fetch_mib_per_sec'])} | {fmt_med_iqr(rcs['fetch_mib_per_sec'])} | {fmt_ratio(rcs['fetch_mib_per_sec']['median'], jcs['fetch_mib_per_sec']['median'])} | {fmt_med_iqr(js['fetch_mib_per_sec'])} | {fmt_med_iqr(rs['fetch_mib_per_sec'])} | {fmt_ratio(rs['fetch_mib_per_sec']['median'], js['fetch_mib_per_sec']['median'])} |",
                f"| {wire_label} | {fmt_med_iqr(jcs['end_to_end_mib_per_sec'])} | {fmt_med_iqr(rcs['end_to_end_mib_per_sec'])} | {fmt_ratio(rcs['end_to_end_mib_per_sec']['median'], jcs['end_to_end_mib_per_sec']['median'])} | {fmt_med_iqr(js['end_to_end_mib_per_sec'])} | {fmt_med_iqr(rs['end_to_end_mib_per_sec'])} | {fmt_ratio(rs['end_to_end_mib_per_sec']['median'], js['end_to_end_mib_per_sec']['median'])} |",
                f"| Commit Time (s) | {jcs['commit_seconds']['median']:.3f} | {rcs['commit_seconds']['median']:.3f} | - | {js['commit_seconds']['median']:.3f} | {rs['commit_seconds']['median']:.3f} | - |",
                f"| Push Latency p50 / p95 (ms) | {jcs['p50_ms']['median']:.2f} / {jcs['p95_ms']['median']:.2f} | {rcs['p50_ms']['median']:.2f} / {rcs['p95_ms']['median']:.2f} | - | {js['p50_ms']['median']:.2f} / {js['p95_ms']['median']:.2f} | {rs['p50_ms']['median']:.2f} / {rs['p95_ms']['median']:.2f} | - |",
                f"| Push Tail Latency p99 / p99.9 (ms) | {jcs['p99_ms']['median']:.2f} / {jcs['p99_9_ms']['median']:.2f} | {rcs['p99_ms']['median']:.2f} / {rcs['p99_9_ms']['median']:.2f} | {fmt_ratio(jcs['p99_ms']['median'], rcs['p99_ms']['median'])} lower p99 | {js['p99_ms']['median']:.2f} / {js['p99_9_ms']['median']:.2f} | {rs['p99_ms']['median']:.2f} / {rs['p99_9_ms']['median']:.2f} | {fmt_ratio(js['p99_ms']['median'], rs['p99_ms']['median'])} lower p99 |",
                *phase_cpu_rows,
                f"| Total CPU Efficiency (CPU-s/GiB wire) | {jcs['cpu_s_per_gib_wire']['median']:.3f} | {rcs['cpu_s_per_gib_wire']['median']:.3f} | {fmt_ratio(jcs['cpu_s_per_gib_wire']['median'], rcs['cpu_s_per_gib_wire']['median'])} less | {js['cpu_s_per_gib_wire']['median']:.3f} | {rs['cpu_s_per_gib_wire']['median']:.3f} | {fmt_ratio(js['cpu_s_per_gib_wire']['median'], rs['cpu_s_per_gib_wire']['median'])} less |",
                f"| Worker CPU Utilization (% of cap) | {jcs['cpu_util_pct']['median']:.1f}% | {rcs['cpu_util_pct']['median']:.1f}% | - | {js['cpu_util_pct']['median']:.1f}% | {rs['cpu_util_pct']['median']:.1f}% | - |",
                f"| Peak Phys Footprint (MiB) | {fmt_med_iqr(jcs['peak_phys_footprint_mib'])} | {fmt_med_iqr(rcs['peak_phys_footprint_mib'])} | {fmt_ratio(jcs['peak_phys_footprint_mib']['median'], rcs['peak_phys_footprint_mib']['median'])} lower | {fmt_med_iqr(js['peak_phys_footprint_mib'])} | {fmt_med_iqr(rs['peak_phys_footprint_mib'])} | {fmt_ratio(js['peak_phys_footprint_mib']['median'], rs['peak_phys_footprint_mib']['median'])} lower |",
                f"| Runtime Overhead (Peak - Live MemTier, MiB) | {_fmt_opt_med_iqr(j_cold_ov)} | {_fmt_opt_med_iqr(r_cold_ov)} | {cold_ov_ratio} | {_fmt_opt_med_iqr(j_warm_ov)} | {_fmt_opt_med_iqr(r_warm_ov)} | {warm_ov_ratio} |",
                f"| Peak RSS (MiB) | {fmt_med_iqr(jcs['peak_rss_mib'])} | {fmt_med_iqr(rcs['peak_rss_mib'])} | {fmt_ratio(jcs['peak_rss_mib']['median'], rcs['peak_rss_mib']['median'])} lower | {fmt_med_iqr(js['peak_rss_mib'])} | {fmt_med_iqr(rs['peak_rss_mib'])} | {fmt_ratio(js['peak_rss_mib']['median'], rs['peak_rss_mib']['median'])} lower |",
                f"| GC Pauses (count / total / max) | {fmt_gc(j_cold_gc)} | 0 | - | {fmt_gc(jr.get('gc'))} | 0 | - |",
                "",
                f"- **Warm Steady-State Details:** Idle Footprint `{js['idle_phys_footprint_mib']['median']:.1f}` vs `{rs['idle_phys_footprint_mib']['median']:.1f} MiB` | "
                f"Live MemTier `{j_live_s}` vs `{r_live_s} MiB`{evict_note} | "
                f"Worker CPU `{js['cpu_total_s']['median']:.3f}s` (`{jr['cpu_user_s']:.2f}u+{jr['cpu_sys_s']:.2f}s`) vs "
                f"`{rs['cpu_total_s']['median']:.3f}s` (`{rr['cpu_user_s']:.2f}u+{rr['cpu_sys_s']:.2f}s`) | "
                f"Disk Written `{sc['jvm'].get('post_run_disk_bytes', 0) / (1024 * 1024):.1f}` vs `{sc['rust'].get('post_run_disk_bytes', 0) / (1024 * 1024):.1f} MiB` | "
                f"Integrity `{'PASS' if jm['integrityVerified'] and rm['integrityVerified'] else 'FAIL'}`",
                "",
            ]

    if "replicated_push" in b:
        rep_sec = b["replicated_push"]
        rep = rep_sec["topologies"]
        tokio_lbl = rep_sec.get("rust_tokio_threads") or "auto"
        lines += [
            "## 4. Replicated Push Throughput & Tail Latency (`pushReplicateEnabled=true`)",
            "",
            f"Trials: `{rep_sec.get('trials', 1)}` (alternating order), `worker_cores={rep_sec.get('worker_cores', wcores) or 'auto'}` per worker, `TOKIO_WORKER_THREADS={tokio_lbl}`.",
            "",
            "| Topology | Phase | Push (MiB/s) | Fetch (MiB/s) | p50 (ms) | p95 (ms) | p99 (ms) | p99.9 (ms) | Idle -> Peak Footprint (MiB, 2w) | Push / Fetch CPU-s/GiB | GC Pauses | Replica Disk |",
            "| --- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |",
        ]
        for topo in ("jvm_to_jvm", "rust_to_rust", "mixed_interop"):
            if topo not in rep:
                continue
            t = rep[topo]
            status = "PASS" if t["replica_disk_verified"] and t["measured"]["integrityVerified"] else "FAIL"
            for phase_label, stats_key, res_key in (("cold", "cold_summary", "cold_resources"), ("warm", "summary", "resources")):
                s = t.get(stats_key)
                if s is None:
                    continue
                fp_col = (
                    f"{s['idle_phys_footprint_mib']['median']:.0f} -> {s['peak_phys_footprint_mib']['median']:.0f}"
                    if phase_label == "warm"
                    else f"{s['peak_phys_footprint_mib']['median']:.0f}"
                )
                gc_dict = (t.get(res_key) or {}).get("gc")
                lines.append(
                    f"| `{topo}` | {phase_label} | {fmt_med_iqr(s['push_mib_per_sec'])} | {fmt_med_iqr(s['fetch_mib_per_sec'])} | "
                    f"{s['p50_ms']['median']:.2f} | {s['p95_ms']['median']:.2f} | {s['p99_ms']['median']:.2f} | {s['p99_9_ms']['median']:.2f} | "
                    f"{fp_col} | {s['push_cpu_s_per_gib']['median']:.3f} / {s['fetch_cpu_s_per_gib']['median']:.3f} | "
                    f"{fmt_gc(gc_dict)} | {status} |"
                )
        if "mixed_interop" in rep:
            by_t = rep["mixed_interop"]["measured"]["pushLatency"]["by_target"]
            lines += [
                "",
                "### Mixed Interop Per-Direction Breakdown (`JVM <-> Rust`)",
                "",
                "| Direction | RPCs | p50 (ms) | p95 (ms) | p99 (ms) | p99.9 (ms) | Max (ms) |",
                "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
                *[
                    f"| `{d}` | {dl['count']:,} | {dl['p50_ms']:.2f} | {dl['p95_ms']:.2f} | "
                    f"{dl['p99_ms']:.2f} | {dl['p99_9_ms']:.2f} | {dl['max_ms']:.2f} |"
                    for d, dl in by_t.items()
                ],
            ]
        lines.append("")

    lines += [
        "## Exact Worker Flags & Properties",
        "",
        "### Default JVM Worker Flags",
        "```",
        " ".join(env["jvm_worker_flags"]),
        "```",
        "",
        "### Default Rust Worker Environment",
        "```",
        " ".join(f"{k}={v}" for k, v in env["rust_worker_env"].items()),
        "```",
        "",
        "### Shared `worker.properties` (Identical for Both Workers)",
        "```properties",
        *[f"{k}={v}" for k, v in sorted(env["shared_worker_properties"].items())],
        "```",
        "",
    ]
    return "\n".join(lines)


README_START_MARKER = "<!-- BENCHMARKS:START -->"
README_END_MARKER = "<!-- BENCHMARKS:END -->"


def _fmt_bold_pair(a: float, b: float, decimals: int = 1, lower_is_better: bool = False) -> tuple[str, str]:
    sa, sb = f"{a:,.{decimals}f}", f"{b:,.{decimals}f}"
    return _fmt_bold_pair_str(a, b, sa, sb, lower_is_better=lower_is_better)


def _readme_scenario_label(key: str, sc: dict[str, Any]) -> str:
    n_clients = int(sc.get("num_clients", 1))
    meas = sc.get("workload", {}).get("measure") or {}
    if key == "reduce_memory":
        return f"`reduce_memory` ({n_clients}c, 0 spill)"
    if key == "reduce_disk":
        wire_gib = (sc["jvm"]["measured"]["bytesPushed"] + sc["jvm"]["measured"]["bytesFetched"]) / (1024.0 ** 3)
        return f"`reduce_disk` ({wire_gib:.0f} GiB wire)"
    if key == "map_partition":
        return "`map_partition` (credit stream)"
    if key == "high_fanout":
        parts = int(meas.get("numPartitions", 128)) * n_clients
        return f"`high_fanout` ({n_clients}c, {parts} parts)"
    if key == "memory_pressure":
        jm = sc.get("jvm_mem_override") or DEFAULT_JVM_WORKER_MEM
        return f"`memory_pressure` ({jm['xmx']}/{jm['direct']} evict)"
    if key == "mixed_rw":
        reps = int(meas.get("fetchRepeats", 2))
        return f"`mixed_rw` ({n_clients}c push + {reps}x fetch)"
    return f"`{key}`"


def render_readme_section(report: dict[str, Any]) -> str:
    env = report["environment"]
    b = report["benchmarks"]
    wcores = env.get("worker_cores", DEFAULT_WORKER_CORES)
    trials = env.get("steady_state_trials", 3)
    sha_short = str(env.get("celeborn_worker_rs_git_sha", ""))[:7]
    java_desc = _fmt_java_short(str(env.get("java_version", "")))
    rust_short = " ".join(str(env.get("rustc_version", "")).split()[:2])
    if wcores <= 0:
        cap_desc = "unconstrained threads"
    elif env.get("linux_taskset_pinning"):
        cap_desc = f"{wcores}-core `taskset` & thread cap"
    else:
        cap_desc = f"{wcores}-thread / `-XX:ActiveProcessorCount={wcores}` cap"

    lines: list[str] = [
        f"Side-by-side benchmarks ([`benchmarks/`](benchmarks/README.md)) compare `celeborn-worker-rs --release` (`{sha_short}`) "
        f"against the pinned **Apache Celeborn 0.7.0** JVM Worker through the same unchanged JVM Master and `ShuffleClientImpl` on an "
        f"{env['cpu']} ({env['logical_cpus']} cores, {env['memory_gib']:.0f} GiB RAM, `{env['os']}`, {java_desc}, `{rust_short}`). "
        f"Both workers use identical `worker.properties`, matched **{cap_desc}**, {trials} interleaved trials (median reported), "
        f"external OS private footprint & worker-only CPU accounting, JVM `-Xlog:gc` pause tracking, and 100% per-record CRC32 verification.",
        "",
    ]

    if "cold_start" in b:
        cs = b["cold_start"]
        jm, rm = cs["jvm"]["startup_ms"]["median"], cs["rust"]["startup_ms"]["median"]
        jp, rp = cs["jvm"]["idle_phys_footprint_mib"]["median"], cs["rust"]["idle_phys_footprint_mib"]["median"]
        jr, rr = cs["jvm"]["idle_rss_mib"]["median"], cs["rust"]["idle_rss_mib"]["median"]
        jm_s, rm_s = _fmt_bold_pair_str(jm, rm, f"{jm:,.1f} ms", f"{rm:,.1f} ms", lower_is_better=True)
        jp_s, rp_s = _fmt_bold_pair_str(jp, rp, f"{jp:,.1f} MiB", f"{rp:,.1f} MiB", lower_is_better=True)
        jr_s, rr_s = _fmt_bold_pair_str(jr, rr, f"{jr:,.1f} MiB", f"{rr:,.1f} MiB", lower_is_better=True)
        lines += [
            "### Startup & Idle Footprint",
            "",
            "| Metric | JVM Worker (0.7.0) | Rust Worker (`--release`) | Improvement |",
            "| --- | ---: | ---: | ---: |",
            f"| **Cold Start** (spawn to registered) | {jm_s} | {rm_s} | **{fmt_ratio(jm, rm)} faster** |",
            f"| **Idle Private Footprint** (post-registration) | {jp_s} | {rp_s} | **{fmt_ratio(jp, rp)} lower** |",
            f"| **Idle RSS** (post-registration) | {jr_s} | {rr_s} | **{fmt_ratio(jr, rr)} lower** |",
            "",
        ]

    present_singles = [s["name"] for s in SCENARIO_SPECS if not s.get("replicated") and s["name"] in b]

    lines += [
        "### C2-Warmed Steady-State",
        "",
        "| Scenario | JVM Push / Fetch (MiB/s) | Rust Push / Fetch (MiB/s) | p99 Latency (JVM vs Rust) | Idle → Peak Footprint (JVM vs Rust) | Worker CPU (s/GiB) | JVM GC |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    def _idle_fp(s: dict[str, Any]) -> float:
        return (s.get("idle_phys_footprint_mib") or s["idle_rss_mib"])["median"]

    for key in present_singles:
        js, rs = b[key]["jvm"]["summary"], b[key]["rust"]["summary"]
        jp, rp = _fmt_bold_pair(js["push_mib_per_sec"]["median"], rs["push_mib_per_sec"]["median"])
        jf, rf = _fmt_bold_pair(js["fetch_mib_per_sec"]["median"], rs["fetch_mib_per_sec"]["median"])
        j99, r99 = _fmt_bold_pair(js["p99_ms"]["median"], rs["p99_ms"]["median"], 2, lower_is_better=True)
        jfp, rfp = _fmt_bold_pair_str(
            js["peak_phys_footprint_mib"]["median"],
            rs["peak_phys_footprint_mib"]["median"],
            f"{_idle_fp(js):,.0f}→{js['peak_phys_footprint_mib']['median']:,.0f}",
            f"{_idle_fp(rs):,.0f}→{rs['peak_phys_footprint_mib']['median']:,.0f} MiB",
            lower_is_better=True,
        )
        jcpu, rcpu = _fmt_bold_pair(js["cpu_s_per_gib_wire"]["median"], rs["cpu_s_per_gib_wire"]["median"], 2, lower_is_better=True)
        lines.append(
            f"| {_readme_scenario_label(key, b[key])} | {jp} / {jf} | {rp} / {rf} | {j99} vs {r99} ms | "
            f"{jfp} vs {rfp} | {jcpu} vs {rcpu} | {fmt_gc(b[key]['jvm']['resources'].get('gc'))} |"
        )
    if "replicated_push" in b:
        rep = b["replicated_push"]["topologies"]
        if "jvm_to_jvm" in rep and "rust_to_rust" in rep:
            js, rs = rep["jvm_to_jvm"]["summary"], rep["rust_to_rust"]["summary"]
            jp, rp = _fmt_bold_pair(js["push_mib_per_sec"]["median"], rs["push_mib_per_sec"]["median"])
            jf, rf = _fmt_bold_pair(js["fetch_mib_per_sec"]["median"], rs["fetch_mib_per_sec"]["median"])
            j99, r99 = _fmt_bold_pair(js["p99_ms"]["median"], rs["p99_ms"]["median"], 2, lower_is_better=True)
            jfp, rfp = _fmt_bold_pair_str(
                js["peak_phys_footprint_mib"]["median"],
                rs["peak_phys_footprint_mib"]["median"],
                f"{_idle_fp(js):,.0f}→{js['peak_phys_footprint_mib']['median']:,.0f}",
                f"{_idle_fp(rs):,.0f}→{rs['peak_phys_footprint_mib']['median']:,.0f} MiB",
                lower_is_better=True,
            )
            jcpu, rcpu = _fmt_bold_pair(js["cpu_s_per_gib_wire"]["median"], rs["cpu_s_per_gib_wire"]["median"], 2, lower_is_better=True)
            lines.append(
                f"| `replicated_push` (2 workers) | {jp} / {jf} | {rp} / {rf} | {j99} vs {r99} ms | "
                f"{jfp} vs {rfp} | {jcpu} vs {rcpu} | {fmt_gc(rep['jvm_to_jvm']['resources'].get('gc'))} |"
            )
        if "mixed_interop" in rep:
            ms = rep["mixed_interop"]["summary"]
            by_t = rep["mixed_interop"]["measured"]["pushLatency"]["by_target"]
            p99_dirs = " / ".join(f"{by_t[d]['p99_ms']:.2f}" for d in ("jvm_primary_to_rust_replica", "rust_primary_to_jvm_replica") if d in by_t)
            lines.append(
                f"| `mixed_interop` (`JVM ↔ Rust`) | — | {ms['push_mib_per_sec']['median']:,.1f} / {ms['fetch_mib_per_sec']['median']:,.1f} | "
                f"{p99_dirs} ms | {_idle_fp(ms):,.0f}→{ms['peak_phys_footprint_mib']['median']:,.0f} MiB (2w) | "
                f"{ms['cpu_s_per_gib_wire']['median']:.2f} | {fmt_gc(rep['mixed_interop']['resources'].get('gc'))} |"
            )

    lines += [
        "",
        "<details>",
        "<summary>Unwarmed worker (cold traffic) results and methodology notes</summary>",
        "",
        "With pre-warmed client(s) hitting a freshly spawned worker before C2 JIT tier-up:",
        "",
        "| Scenario | JVM Cold Push / Fetch (MiB/s) | Rust Cold Push / Fetch (MiB/s) | Cold p99 (JVM vs Rust) | Cold Peak Footprint (JVM vs Rust) | Cold CPU (s/GiB) |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for key in present_singles:
        jcs, rcs = b[key]["jvm"].get("cold_summary"), b[key]["rust"].get("cold_summary")
        if not jcs or not rcs:
            continue
        jp, rp = _fmt_bold_pair(jcs["push_mib_per_sec"]["median"], rcs["push_mib_per_sec"]["median"])
        jf, rf = _fmt_bold_pair(jcs["fetch_mib_per_sec"]["median"], rcs["fetch_mib_per_sec"]["median"])
        j99, r99 = _fmt_bold_pair(jcs["p99_ms"]["median"], rcs["p99_ms"]["median"], 2, lower_is_better=True)
        jfp, rfp = _fmt_bold_pair_str(
            jcs["peak_phys_footprint_mib"]["median"],
            rcs["peak_phys_footprint_mib"]["median"],
            f"{jcs['peak_phys_footprint_mib']['median']:,.0f}",
            f"{rcs['peak_phys_footprint_mib']['median']:,.0f} MiB",
            lower_is_better=True,
        )
        jcpu, rcpu = _fmt_bold_pair(jcs["cpu_s_per_gib_wire"]["median"], rcs["cpu_s_per_gib_wire"]["median"], 2, lower_is_better=True)
        lines.append(
            f"| `{key}` | {jp} / {jf} | {rp} / {rf} | {j99} vs {r99} ms | "
            f"{jfp} vs {rfp} | {jcpu} vs {rcpu} |"
        )
    if "replicated_push" in b:
        rep = b["replicated_push"]["topologies"]
        if "jvm_to_jvm" in rep and "rust_to_rust" in rep:
            jcs, rcs = rep["jvm_to_jvm"].get("cold_summary"), rep["rust_to_rust"].get("cold_summary")
            if jcs and rcs:
                jp, rp = _fmt_bold_pair(jcs["push_mib_per_sec"]["median"], rcs["push_mib_per_sec"]["median"])
                jf, rf = _fmt_bold_pair(jcs["fetch_mib_per_sec"]["median"], rcs["fetch_mib_per_sec"]["median"])
                j99, r99 = _fmt_bold_pair(jcs["p99_ms"]["median"], rcs["p99_ms"]["median"], 2, lower_is_better=True)
                jfp, rfp = _fmt_bold_pair_str(
                    jcs["peak_phys_footprint_mib"]["median"],
                    rcs["peak_phys_footprint_mib"]["median"],
                    f"{jcs['peak_phys_footprint_mib']['median']:,.0f}",
                    f"{rcs['peak_phys_footprint_mib']['median']:,.0f} MiB",
                    lower_is_better=True,
                )
                jcpu, rcpu = _fmt_bold_pair(jcs["cpu_s_per_gib_wire"]["median"], rcs["cpu_s_per_gib_wire"]["median"], 2, lower_is_better=True)
                lines.append(
                    f"| `replicated_push` | {jp} / {jf} | {rp} / {rf} | {j99} vs {r99} ms | "
                    f"{jfp} vs {rfp} | {jcpu} vs {rcpu} |"
                )

    disk_caveat = (
        "Local single-host disk fetches primarily hit the OS page cache, and single-disk APFS flush bursts introduce variance in disk-heavy runs."
        if "macOS" in str(env.get("os", ""))
        else "Local single-host disk fetches primarily hit the OS page cache, and single-disk flush bursts introduce variance in disk-heavy runs."
    )
    lines += [
        "",
        "Plaintext TCP disk fetches use safe `nix::sys::sendfile::sendfile` (with cached-FD `pread(2)` fallback for TLS). "
        "Private footprint measures `ri_phys_footprint` on macOS (`RssAnon + VmSwap` on Linux). "
        "In `mixed_interop`, p99 values show `JVM primary -> Rust replica / Rust primary -> JVM replica`. "
        "In `mixed_rw`, Push and Fetch rates are sustained concurrent rates over the shared overlap window. "
        f"{disk_caveat} "
        "See [`benchmarks/README.md`](benchmarks/README.md) for full methodology and caveats.",
        "",
        "</details>",
        "",
        "To reproduce locally (and regenerate this section):",
        "",
        "```sh",
        "python3 benchmarks/run.py --setup-baseline             # one-time pinned Celeborn 0.7.0 build",
        "python3 benchmarks/run.py --build-rust --smoke         # quick 8-scenario integrity check",
        "python3 benchmarks/run.py --build-rust --update-readme # full suite + update README.md",
        "```",
    ]
    return "\n".join(lines)


def update_readme(report: dict[str, Any], readme_path: Path = REPO_ROOT / "README.md") -> None:
    if report.get("smoke"):
        raise RuntimeError("Refusing to update README.md from a --smoke run; run the full suite instead.")
    missing = [s for s in PROFILE_SCENARIOS["all"] if s not in report.get("benchmarks", {})]
    if missing:
        raise RuntimeError(
            f"Refusing to update README.md from a partial run (missing scenarios: {', '.join(missing)}); "
            "run the full --profile all suite instead."
        )
    text = readme_path.read_text(encoding="utf-8")
    if README_START_MARKER not in text or README_END_MARKER not in text:
        raise RuntimeError(f"Missing {README_START_MARKER} / {README_END_MARKER} markers in {readme_path}")
    before, rest = text.split(README_START_MARKER, 1)
    _, after = rest.split(README_END_MARKER, 1)
    updated = f"{before}{README_START_MARKER}\n{render_readme_section(report)}\n{README_END_MARKER}{after}"
    readme_path.write_text(updated, encoding="utf-8")


def render_comparison(base_report: dict[str, Any], head_report: dict[str, Any]) -> str:
    b0, b1 = base_report.get("benchmarks", {}), head_report.get("benchmarks", {})
    s0 = str(base_report.get("environment", {}).get("celeborn_worker_rs_git_sha", "base"))[:7]
    s1 = str(head_report.get("environment", {}).get("celeborn_worker_rs_git_sha", "head"))[:7]

    def _pct(old: float, new: float, lower_is_better: bool = False) -> str:
        if old == 0:
            return "n/a"
        delta = ((new - old) / old) * 100.0
        good = (delta < -2.0) if lower_is_better else (delta > 2.0)
        sign = "+" if delta >= 0 else ""
        val = f"{sign}{delta:.1f}%"
        return f"**{val}**" if good else val

    lines = [
        f"## Rust Worker Benchmark Diff (`{s0}` -> `{s1}`)",
        "",
        "| Scenario | Push (MiB/s) | Fetch (MiB/s) | p99 (ms) | Peak Footprint (MiB) | CPU (s/GiB) |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    if "cold_start" in b0 and "cold_start" in b1:
        m0, m1 = b0["cold_start"]["rust"]["startup_ms"]["median"], b1["cold_start"]["rust"]["startup_ms"]["median"]
        p0 = b0["cold_start"]["rust"]["idle_phys_footprint_mib"]["median"]
        p1 = b1["cold_start"]["rust"]["idle_phys_footprint_mib"]["median"]
        lines.append(
            f"| `cold_start` | {m0:.1f}→{m1:.1f} ms ({_pct(m0, m1, True)}) | — | — | "
            f"{p0:.1f}→{p1:.1f} ({_pct(p0, p1, True)}) | — |"
        )
    for spec in SCENARIO_SPECS:
        name = spec["name"]
        if name not in b0 or name not in b1:
            continue
        if spec.get("replicated"):
            r0 = b0[name]["topologies"].get("rust_to_rust", {}).get("summary")
            r1 = b1[name]["topologies"].get("rust_to_rust", {}).get("summary")
        else:
            r0, r1 = b0[name]["rust"].get("summary"), b1[name]["rust"].get("summary")
        if not r0 or not r1:
            continue
        p0, p1 = r0["push_mib_per_sec"]["median"], r1["push_mib_per_sec"]["median"]
        f0, f1 = r0["fetch_mib_per_sec"]["median"], r1["fetch_mib_per_sec"]["median"]
        l0, l1 = r0["p99_ms"]["median"], r1["p99_ms"]["median"]
        m0, m1 = r0["peak_phys_footprint_mib"]["median"], r1["peak_phys_footprint_mib"]["median"]
        c0, c1 = r0["cpu_s_per_gib_wire"]["median"], r1["cpu_s_per_gib_wire"]["median"]
        lines.append(
            f"| `{name}` | {p0:.1f}→{p1:.1f} ({_pct(p0, p1)}) | {f0:.1f}→{f1:.1f} ({_pct(f0, f1)}) | "
            f"{l0:.2f}→{l1:.2f} ({_pct(l0, l1, True)}) | {m0:.0f}→{m1:.0f} ({_pct(m0, m1, True)}) | "
            f"{c0:.3f}→{c1:.3f} ({_pct(c0, c1, True)}) |"
        )
    return "\n".join(lines)


def setup_celeborn_baseline(celeborn_source: Path) -> None:
    if not celeborn_source.exists():
        celeborn_source.parent.mkdir(parents=True, exist_ok=True)
        print(f"[setup] Cloning Apache Celeborn into {celeborn_source}...", flush=True)
        subprocess.run(
            ["git", "clone", "https://github.com/apache/celeborn.git", str(celeborn_source)],
            check=True,
        )
    print(f"[setup] Checking out pinned Celeborn 0.7.0 commit {PINNED_CELEBORN_COMMIT[:12]}...", flush=True)
    subprocess.run(["git", "-C", str(celeborn_source), "checkout", PINNED_CELEBORN_COMMIT], check=True)
    print("[setup] Building Celeborn 0.7.0 worker/master/client modules (skipping tests & Spotless)...", flush=True)
    subprocess.run(
        [
            "./build/mvn", "-DskipTests", "-Dspotless.check.skip=true", "-T", "4",
            "install", "-pl", "worker,master,client,service,common,spi", "-am",
        ],
        cwd=str(celeborn_source),
        check=True,
    )
    print("[setup] Copying worker runtime dependency JARs...", flush=True)
    subprocess.run(
        [
            "./build/mvn", "-DskipTests", "dependency:copy-dependencies",
            "-DoutputDirectory=target/scala-2.12/jars", "-pl", "worker",
        ],
        cwd=str(celeborn_source),
        check=True,
    )
    print(f"[setup] Pinned Apache Celeborn 0.7.0 baseline ready at {celeborn_source}", flush=True)


def check_rust_binary_freshness(rust_bin: Path) -> None:
    if rust_bin.resolve() != DEFAULT_RUST_BIN.resolve() or not rust_bin.exists():
        return
    bin_mtime = rust_bin.stat().st_mtime
    watch_files = [REPO_ROOT / "Cargo.toml", REPO_ROOT / "Cargo.lock", *(REPO_ROOT / "src").rglob("*.rs")]
    newer = [p for p in watch_files if p.exists() and p.stat().st_mtime > bin_mtime]
    if newer:
        print(
            f"[warn] {rust_bin} is older than {len(newer)} source file(s) (e.g. {newer[0].relative_to(REPO_ROOT)}); "
            "pass --build-rust to rebuild before benchmarking.",
            file=sys.stderr,
            flush=True,
        )


# ---------------------------------------------------------------------------
# Workload Definitions & Main Entrypoint
# ---------------------------------------------------------------------------

def _reduce_cfg(
    io_mode: str,
    *,
    max_in_flight: int,
    conns: int,
    io_threads: int,
    partitions: int,
    mappers: int,
    reducers: int,
    cold: dict[str, Any],
    warmup: dict[str, Any],
    measure: dict[str, Any],
    mode: str = "reduce",
    num_clients: int = 1,
    replicate: bool = False,
    push_api: str | None = None,
    push_buffer_max_size: str | None = None,
) -> dict[str, Any]:
    shared = {"numPartitions": partitions, "numMappers": mappers, "numReducers": reducers}
    if push_api is not None:
        shared["pushApi"] = push_api
    cfg: dict[str, Any] = {
        "mode": mode,
        "numClients": num_clients,
        "replicate": replicate,
        "ioMode": io_mode,
        "maxInFlightPerWorker": max_in_flight,
        "connectionsPerPeer": conns,
        "clientIoThreads": io_threads,
        "cold": {**shared, **cold},
        "warmup": {**shared, **warmup},
        "measure": {**shared, **measure},
    }
    if push_buffer_max_size is not None:
        cfg["pushBufferMaxSize"] = push_buffer_max_size
    return cfg


def _map_cfg(
    io_mode: str,
    *,
    max_in_flight: int,
    conns: int,
    io_threads: int,
    partitions: int,
    concurrency: int,
    initial_credit: int,
    cold: dict[str, Any],
    warmup: dict[str, Any],
    measure: dict[str, Any],
    num_clients: int = 1,
) -> dict[str, Any]:
    shared = {
        "numMapPartitions": partitions,
        "recordSize": 32752,
        "concurrency": concurrency,
        "maxInFlightPerPartition": 16,
        "initialCredit": initial_credit,
    }
    return {
        "mode": "map_partition",
        "numClients": num_clients,
        "replicate": False,
        "ioMode": io_mode,
        "maxInFlightPerWorker": max_in_flight,
        "connectionsPerPeer": conns,
        "clientIoThreads": io_threads,
        "cold": {**shared, **cold},
        "warmup": {**shared, **warmup},
        "measure": {**shared, **measure},
    }


def build_workload_configs(smoke: bool, io_mode: str) -> dict[str, Any]:
    if smoke:
        return {
            "cold_start_runs": 2,
            "default_trials": 1,
            "reduce_memory": _reduce_cfg(
                io_mode, num_clients=2, max_in_flight=32, conns=2, io_threads=2, partitions=2, mappers=2, reducers=2,
                cold={"recordsPerMapperPerPartition": 16, "recordSize": 65536, "iterations": 1},
                warmup={"recordsPerMapperPerPartition": 16, "recordSize": 16384, "iterations": 1},
                measure={"recordsPerMapperPerPartition": 16, "recordSize": 65536, "iterations": 1},
            ),
            "reduce_disk": _reduce_cfg(
                io_mode, max_in_flight=64, conns=4, io_threads=4, partitions=4, mappers=4, reducers=4,
                cold={"recordsPerMapperPerPartition": 16, "recordSize": 65536, "iterations": 1},
                warmup={"recordsPerMapperPerPartition": 8, "recordSize": 65536, "iterations": 1},
                measure={"recordsPerMapperPerPartition": 16, "recordSize": 65536, "iterations": 1},
            ),
            "map_partition": _map_cfg(
                io_mode, max_in_flight=32, conns=2, io_threads=2, partitions=2, concurrency=2, initial_credit=64,
                cold={"recordsPerPartition": 64, "iterations": 1},
                warmup={"recordsPerPartition": 32, "iterations": 1},
                measure={"recordsPerPartition": 64, "iterations": 1},
            ),
            "replicated_push": _reduce_cfg(
                io_mode, max_in_flight=64, conns=4, io_threads=4, partitions=4, mappers=4, reducers=4,
                replicate=True,
                cold={"recordsPerMapperPerPartition": 16, "recordSize": 65536, "iterations": 1},
                warmup={"recordsPerMapperPerPartition": 8, "recordSize": 65536, "iterations": 1},
                measure={"recordsPerMapperPerPartition": 16, "recordSize": 65536, "iterations": 1},
            ),
            "high_fanout": _reduce_cfg(
                io_mode, num_clients=2, max_in_flight=32, conns=2, io_threads=2,
                partitions=16, mappers=2, reducers=2,
                push_api="merge", push_buffer_max_size="16K",
                cold={"recordsPerMapperPerPartition": 8, "recordSize": 4096, "iterations": 1},
                warmup={"recordsPerMapperPerPartition": 8, "recordSize": 4096, "iterations": 1},
                measure={"recordsPerMapperPerPartition": 8, "recordSize": 4096, "iterations": 1},
            ),
            "memory_pressure": _reduce_cfg(
                io_mode, num_clients=2, max_in_flight=32, conns=2, io_threads=2,
                partitions=4, mappers=2, reducers=2,
                cold={"recordsPerMapperPerPartition": 36, "recordSize": 65536, "iterations": 1},
                warmup={"recordsPerMapperPerPartition": 36, "recordSize": 65536, "iterations": 1},
                measure={"recordsPerMapperPerPartition": 36, "recordSize": 65536, "iterations": 1},
            ),
            "mixed_rw": _reduce_cfg(
                io_mode, mode="mixed_rw", num_clients=2, max_in_flight=32, conns=2, io_threads=2,
                partitions=4, mappers=2, reducers=2,
                cold={"recordsPerMapperPerPartition": 8, "recordSize": 32768, "iterations": 1, "fetchRepeats": 1},
                warmup={"recordsPerMapperPerPartition": 8, "recordSize": 32768, "iterations": 1, "fetchRepeats": 1},
                measure={"recordsPerMapperPerPartition": 8, "recordSize": 32768, "iterations": 1, "fetchRepeats": 1},
            ),
        }

    # Full suite: cold (unwarmed) pass + 12k-24.5k RPC C2 warmup + steady-state pass.
    # reduce_memory total volume across 3 clients: cold (48 MiB) + 16 KiB warmup (192 MiB, 12,288 RPCs)
    # + measure (384 MiB) = 624 MiB < 716 MiB (0.35 * 2 GiB), keeping 0 disk spill until post-measure expiry.
    # Multi-client scenarios use 2-3 lightweight client processes to saturate a 2-core worker without saturating the host.
    return {
        "cold_start_runs": 7,
        "default_trials": 3,
        "reduce_memory": _reduce_cfg(
            io_mode, num_clients=3, max_in_flight=128, conns=4, io_threads=2, partitions=8, mappers=4, reducers=4,
            cold={"recordsPerMapperPerPartition": 8, "recordSize": 65536, "iterations": 1},
            warmup={"recordsPerMapperPerPartition": 32, "recordSize": 16384, "iterations": 4},
            measure={"recordsPerMapperPerPartition": 64, "recordSize": 65536, "iterations": 1},
        ),
        "reduce_disk": _reduce_cfg(
            io_mode, max_in_flight=64, conns=4, io_threads=4, partitions=16, mappers=8, reducers=8,
            cold={"recordsPerMapperPerPartition": 64, "recordSize": 65536, "iterations": 1},
            warmup={"recordsPerMapperPerPartition": 64, "recordSize": 65536, "iterations": 2},
            measure={"recordsPerMapperPerPartition": 128, "recordSize": 65536, "iterations": 3},
        ),
        "map_partition": _map_cfg(
            io_mode, max_in_flight=64, conns=4, io_threads=4, partitions=8, concurrency=4, initial_credit=128,
            cold={"recordsPerPartition": 1024, "iterations": 1},
            warmup={"recordsPerPartition": 1024, "iterations": 3},
            measure={"recordsPerPartition": 1024, "iterations": 3},
        ),
        "replicated_push": _reduce_cfg(
            io_mode, max_in_flight=64, conns=4, io_threads=4, partitions=16, mappers=8, reducers=8,
            replicate=True,
            cold={"recordsPerMapperPerPartition": 64, "recordSize": 65536, "iterations": 1},
            warmup={"recordsPerMapperPerPartition": 64, "recordSize": 65536, "iterations": 2},
            measure={"recordsPerMapperPerPartition": 128, "recordSize": 65536, "iterations": 2},
        ),
        # 3 client procs x 128 partitions = 384 active partitions, 32 KiB merged wire frames
        "high_fanout": _reduce_cfg(
            io_mode, num_clients=3, max_in_flight=128, conns=4, io_threads=2,
            partitions=128, mappers=4, reducers=4,
            push_api="merge", push_buffer_max_size="32K",
            cold={"recordsPerMapperPerPartition": 32, "recordSize": 4096, "iterations": 1},
            warmup={"recordsPerMapperPerPartition": 64, "recordSize": 4096, "iterations": 1},
            measure={"recordsPerMapperPerPartition": 64, "recordSize": 4096, "iterations": 3},
        ),
        # 2 client procs streaming 3 GiB pushed + 3 GiB fetched through a 1 GiB off-heap / 256 MiB memory tier (512 MiB JVM heap);
        # every partition (>4 MiB) starts in MEMORY and evicts MEMORY->SSD mid-write (0 cold leak into measure).
        "memory_pressure": _reduce_cfg(
            io_mode, num_clients=2, max_in_flight=64, conns=4, io_threads=2,
            partitions=32, mappers=4, reducers=4,
            cold={"recordsPerMapperPerPartition": 32, "recordSize": 65536, "iterations": 1},
            warmup={"recordsPerMapperPerPartition": 48, "recordSize": 32768, "iterations": 2},
            measure={"recordsPerMapperPerPartition": 64, "recordSize": 65536, "iterations": 3},
        ),
        # 3 client procs x 32 partitions (96 active), 32 KiB merged frames, overlapping push(N) + 3x fetch(N-1) (576 MiB push + 1728 MiB fetch)
        "mixed_rw": _reduce_cfg(
            io_mode, mode="mixed_rw", num_clients=3, max_in_flight=128, conns=4, io_threads=2,
            partitions=32, mappers=4, reducers=4,
            push_api="merge", push_buffer_max_size="32K",
            cold={"recordsPerMapperPerPartition": 32, "recordSize": 8192, "iterations": 1, "fetchRepeats": 3},
            warmup={"recordsPerMapperPerPartition": 32, "recordSize": 8192, "iterations": 2, "fetchRepeats": 1},
            measure={"recordsPerMapperPerPartition": 64, "recordSize": 8192, "iterations": 3, "fetchRepeats": 3},
        ),
    }


SCENARIO_SPECS: list[dict[str, Any]] = [
    {
        "name": "reduce_memory",
        "profile": "standard",
        "title": "[2/8] Single-Worker Reduce Shuffle (In-Memory Tier: MEMORY,HDD)",
        "heading": "2a. Single-Worker Reduce Shuffle (In-Memory Tier: `MEMORY,HDD`)",
        "storage_types": "MEMORY,HDD",
        "extra_props": {
            "celeborn.storage.availableTypes": "MEMORY,HDD",
            "celeborn.worker.storage.storagePolicy.createFilePolicy": "MEMORY,HDD",
            "celeborn.worker.storage.storagePolicy.evictPolicy": "MEMORY,HDD",
            "celeborn.worker.memoryFileStorage.maxFileSize": "64m",
            "celeborn.worker.directMemoryRatioForMemoryFileStorage": "0.35",
        },
        "assert_zero_disk": True,
    },
    {
        "name": "reduce_disk",
        "profile": "standard",
        "title": "[3/8] Single-Worker Reduce Shuffle (pushData, Local Disk + Warm Page-Cache Fetch)",
        "heading": "2b. Single-Worker Reduce Shuffle (`pushData`, Local Disk + Warm Page-Cache Fetch)",
        "storage_types": "HDD",
        "extra_props": {"celeborn.storage.availableTypes": "HDD"},
    },
    {
        "name": "map_partition",
        "profile": "standard",
        "title": "[4/8] Single-Worker Map Partition (Push + Commit + Credit-Stream Fetch)",
        "heading": "2c. Single-Worker Map Partition (Push + Commit + Credit-Stream Fetch)",
        "storage_types": "HDD",
        "extra_props": {
            "celeborn.storage.availableTypes": "HDD",
            "celeborn.worker.memory.readBuffer.size": "32k",
        },
    },
    {
        "name": "replicated_push",
        "profile": "standard",
        "title": "[5/8] Replicated Push Throughput & Tail Latency (2 Workers)",
        "storage_types": "HDD",
        "extra_props": {"celeborn.client.push.replicate.enabled": "true"},
        "replicated": True,
    },
    {
        "name": "high_fanout",
        "profile": "scale",
        "title": "[6/8] High-Fanout Multi-Client CPU Saturation (384 Partitions, 32 KiB Frames, HDD)",
        "heading": "3a. High-Fanout Multi-Client CPU Saturation (384 Partitions, 32 KiB Frames, Local Disk)",
        "storage_types": "HDD",
        "extra_props": {"celeborn.storage.availableTypes": "HDD"},
    },
    {
        "name": "memory_pressure",
        "profile": "scale",
        "title": "[7/8] Tight-Memory Pressure & Spill (512 MiB Heap / 1 GiB Off-Heap, MEMORY->SSD Eviction)",
        "heading": "3b. Tight-Memory Pressure & Spill (512 MiB Heap / 1 GiB Off-Heap, `MEMORY->SSD` Eviction)",
        "storage_types": "MEMORY,SSD,HDD",
        "extra_props": {
            "celeborn.storage.availableTypes": "MEMORY,SSD,HDD",
            "celeborn.worker.storage.storagePolicy.createFilePolicy": "MEMORY,SSD,HDD",
            "celeborn.worker.storage.storagePolicy.evictPolicy": "MEMORY,SSD",
            "celeborn.worker.memoryFileStorage.maxFileSize": "4m",
            "celeborn.worker.directMemoryRatioForMemoryFileStorage": "0.25",
            "celeborn.worker.directMemoryRatioToPauseReceive": "0.85",
            "celeborn.worker.directMemoryRatioToResume": "0.70",
            "celeborn.worker.monitor.pinnedMemory.check.enabled": "true",
            "celeborn.worker.pinnedMemoryRatioToResume": "0.70",
        },
        "assert_eviction": True,
        "jvm_mem": {"xms": "256m", "xmx": "512m", "direct": "1g"},
        "rust_offheap": "1g",
    },
    {
        "name": "mixed_rw",
        "profile": "scale",
        "title": "[8/8] Concurrent Push + Fetch (Overlapping Shuffles, HDD)",
        "heading": "3c. Concurrent Push + Fetch (Overlapping Shuffles, Local Disk)",
        "storage_types": "HDD",
        "extra_props": {"celeborn.storage.availableTypes": "HDD"},
    },
]

PROFILE_SCENARIOS: dict[str, list[str]] = {
    "standard": ["cold_start", *(s["name"] for s in SCENARIO_SPECS if s["profile"] == "standard")],
    "scale": [s["name"] for s in SCENARIO_SPECS if s["profile"] == "scale"],
    "all": ["cold_start", *(s["name"] for s in SCENARIO_SPECS)],
}


def main() -> int:
    all_scenarios = PROFILE_SCENARIOS["all"]
    parser = argparse.ArgumentParser(
        description="Apples-to-apples performance benchmarks for celeborn-worker-rs vs Celeborn 0.7.0 JVM Worker"
    )
    parser.add_argument("--smoke", action="store_true", help="Run fast small-volume end-to-end verification")
    parser.add_argument(
        "--profile", choices=["all", "standard", "scale"], default="all",
        help="Scenario preset to run when --scenarios is not specified (default: all)",
    )
    parser.add_argument("--scenarios", nargs="+", choices=all_scenarios, default=None)
    parser.add_argument("--trials", type=int, default=None, help="Interleaved trials per scenario (default: 3 full, 1 smoke)")
    parser.add_argument(
        "--worker-cores", type=int, default=DEFAULT_WORKER_CORES,
        help="Pin/cap each worker process to N cores (default: 2; 0 = unconstrained 4-thread legacy parity)",
    )
    parser.add_argument(
        "--client-procs", type=int, default=None,
        help="Override number of parallel BenchClient processes across all steady-state scenarios",
    )
    parser.add_argument(
        "--tokio-threads", type=str, default="match",
        help="Rust TOKIO_WORKER_THREADS policy: 'match' (matches --worker-cores), 'auto' (all CPUs), or explicit int",
    )
    parser.add_argument(
        "--jvm-io-mode", type=str, choices=["NIO", "EPOLL"], default=default_jvm_io_mode(),
        help="Netty I/O transport mode for JVM worker/client (default: EPOLL on Linux, NIO on macOS)",
    )
    parser.add_argument("--disable-metrics", action="store_true", help="Disable celeborn.metrics.enabled on both workers")
    parser.add_argument("--celeborn-source", type=Path, default=DEFAULT_CELEBORN_SOURCE)
    parser.add_argument("--rust-bin", type=Path, default=DEFAULT_RUST_BIN)
    parser.add_argument("--setup-baseline", action="store_true", help="Clone and build pinned Apache Celeborn 0.7.0 baseline and exit")
    parser.add_argument("--build-rust", action="store_true", help="Build fresh release Rust worker binary before benchmarking")
    parser.add_argument("--rebuild-jvm", action="store_true", help="Force recompiling CelebornBench.scala")
    parser.add_argument("--update-readme", action="store_true", help="Update root README.md benchmark tables (full runs only)")
    parser.add_argument("--render-only", type=Path, default=None, help="Re-render report.md (and README.md with --update-readme) from an existing results.json")
    parser.add_argument("--compare", nargs=2, type=Path, metavar=("BASE_JSON", "HEAD_JSON"), default=None, help="Print Markdown diff table comparing two results.json files")
    parser.add_argument("--out-dir", type=Path, default=None, help="Directory for results.json and report.md")
    args = parser.parse_args()

    if args.compare is not None:
        base_rep = json.loads(args.compare[0].read_text(encoding="utf-8"))
        head_rep = json.loads(args.compare[1].read_text(encoding="utf-8"))
        print(render_comparison(base_rep, head_rep))
        return 0

    if args.render_only is not None:
        rep = json.loads(args.render_only.read_text(encoding="utf-8"))
        md_out = (args.out_dir / "report.md") if args.out_dir else (args.render_only.parent / "report.md")
        md_out.write_text(render_markdown(rep), encoding="utf-8")
        print(f"Wrote Markdown     : {md_out}", flush=True)
        if args.update_readme:
            update_readme(rep)
            print(f"Updated README     : {REPO_ROOT / 'README.md'}", flush=True)
        return 0

    if args.setup_baseline:
        setup_celeborn_baseline(args.celeborn_source)
        return 0

    if args.smoke and args.update_readme:
        raise ValueError("--update-readme cannot be combined with --smoke")
    selected_list = args.scenarios if args.scenarios is not None else PROFILE_SCENARIOS[args.profile]
    if args.update_readme and set(selected_list) != set(PROFILE_SCENARIOS["all"]):
        raise ValueError("--update-readme requires running all scenarios (--profile all without filtering --scenarios)")
    if args.worker_cores < 0:
        raise ValueError("--worker-cores must be >= 0")
    if args.client_procs is not None and args.client_procs < 1:
        raise ValueError("--client-procs must be >= 1")

    if args.build_rust:
        print("[build] Building fresh release celeborn-worker...", flush=True)
        subprocess.run(
            ["cargo", "build", "--release", "--locked", "--bin", "celeborn-worker"],
            cwd=str(REPO_ROOT),
            check=True,
        )
    if not args.rust_bin.exists():
        raise FileNotFoundError(
            f"Missing release Rust binary at {args.rust_bin}. Pass --build-rust or run: cargo build --release --locked --bin celeborn-worker"
        )
    check_rust_binary_freshness(args.rust_bin)
    if not args.celeborn_source.exists():
        raise FileNotFoundError(
            f"Missing pinned Celeborn 0.7.0 source at {args.celeborn_source}. "
            "Run: python3 benchmarks/run.py --setup-baseline "
            "(or pass --celeborn-source <path> / set CELEBORN_SOURCE)."
        )

    actual_commit = cmd_out(["git", "-C", str(args.celeborn_source), "rev-parse", "HEAD"])
    if actual_commit != PINNED_CELEBORN_COMMIT:
        raise RuntimeError(f"Celeborn source commit mismatch: expected {PINNED_CELEBORN_COMMIT}, got {actual_commit}")

    base_worker_props = {
        **build_shared_worker_tuning(args.worker_cores),
        **({"celeborn.metrics.enabled": "false"} if args.disable_metrics else {}),
        **{f"celeborn.{mod}.io.mode": args.jvm_io_mode for mod in ("data", "push", "fetch", "replicate", "rpc")},
    }

    cfgs = build_workload_configs(args.smoke, args.jvm_io_mode)
    trials = args.trials if args.trials is not None else int(cfgs["default_trials"])
    if trials < 1:
        raise ValueError("--trials must be >= 1")

    single_tokio_threads = resolve_tokio_threads(args.tokio_threads, args.worker_cores, replicated=False)
    repl_tokio_threads = resolve_tokio_threads(args.tokio_threads, args.worker_cores, replicated=True)

    runtime_cp = compile_bench_jvm(args.celeborn_source, force=args.rebuild_jvm)
    env_info = collect_environment(
        args.celeborn_source, args.rust_bin, base_worker_props, args.worker_cores,
        args.tokio_threads, args.jvm_io_mode, trials,
    )

    ts = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    mode_tag = "smoke" if args.smoke else "full"
    out_dir = args.out_dir or (SCRIPT_DIR / "results" / f"{ts}-{mode_tag}")
    out_dir.mkdir(parents=True, exist_ok=True)

    tmp_root = Path(tempfile.mkdtemp(prefix="celeborn-bench-"))
    _TEMP_DIRS.append(tmp_root)

    selected = set(selected_list)

    print(f"Benchmark mode : {mode_tag.upper()} (profile={args.profile}, trials={trials})", flush=True)
    print(
        f"Parity config  : worker_cores={args.worker_cores or 'auto'} "
        f"(linux_taskset={env_info['linux_taskset_pinning']}), "
        f"tokio_threads={args.tokio_threads} (single={single_tokio_threads}, repl={repl_tokio_threads}), "
        f"jvm_io_mode={args.jvm_io_mode}, metrics={base_worker_props['celeborn.metrics.enabled']}",
        flush=True,
    )
    print(f"Scenarios      : {', '.join(selected_list)}", flush=True)
    print(f"Rust binary    : {args.rust_bin}", flush=True)
    print(f"JVM baseline   : Apache Celeborn 0.7.0 ({actual_commit[:12]})", flush=True)
    print(f"Output dir     : {out_dir}", flush=True)

    benchmarks: dict[str, Any] = {}
    json_path = out_dir / "results.json"
    md_path = out_dir / "report.md"

    def _write_checkpoint() -> None:
        report = {"schema_version": 3, "smoke": args.smoke, "environment": env_info, "benchmarks": benchmarks}
        json_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        md_path.write_text(render_markdown(report), encoding="utf-8")

    if "cold_start" in selected:
        benchmarks["cold_start"] = run_cold_start_benchmark(
            runtime_cp, args.rust_bin, cfgs["cold_start_runs"], tmp_root,
            base_worker_props, single_tokio_threads, args.worker_cores,
        )
        _write_checkpoint()

    for spec in SCENARIO_SPECS:
        name = spec["name"]
        if name not in selected:
            continue
        is_repl = bool(spec.get("replicated", False))
        client_cfg = dict(cfgs[name])
        if args.client_procs is not None:
            client_cfg["numClients"] = args.client_procs
        benchmarks[name] = run_scenario(
            name=name,
            title=spec["title"],
            runtime_cp=runtime_cp,
            rust_bin=args.rust_bin,
            tmp_root=tmp_root,
            storage_types=spec["storage_types"],
            worker_props={**base_worker_props, **spec["extra_props"]},
            client_template=client_cfg,
            trials=trials,
            rust_tokio_threads=repl_tokio_threads if is_repl else single_tokio_threads,
            worker_cores=args.worker_cores,
            replicated=is_repl,
            assert_zero_disk=bool(spec.get("assert_zero_disk", False)),
            assert_eviction=bool(spec.get("assert_eviction", False)),
            jvm_mem=spec.get("jvm_mem"),
            rust_offheap=spec.get("rust_offheap"),
        )
        _write_checkpoint()

    _write_checkpoint()
    print(f"\nWrote JSON results : {json_path}", flush=True)
    print(f"Wrote Markdown     : {md_path}", flush=True)
    if args.update_readme:
        update_readme({"schema_version": 3, "smoke": args.smoke, "environment": env_info, "benchmarks": benchmarks})
        print(f"Updated README     : {REPO_ROOT / 'README.md'}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
