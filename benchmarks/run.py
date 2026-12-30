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
import glob
import json
import math
import os
import platform
import shutil
import signal
import socket
import statistics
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

JVM_WORKER_FLAGS = [
    "-Xms512m",
    "-Xmx2g",
    "-XX:MaxDirectMemorySize=2g",
    "-Dio.netty.tryReflectionSetAccessible=true",
    "-Dio.netty.allocator.type=pooled",
    "-Dio.netty.handler.ssl.defaultEndpointVerificationAlgorithm=NONE",
    *COMMON_JVM_MODULE_FLAGS,
]

JVM_MASTER_FLAGS = [
    "-Xms512m",
    "-Xmx1g",
    *COMMON_JVM_MODULE_FLAGS,
]

JVM_CLIENT_FLAGS = [
    "-Xms512m",
    "-Xmx4g",
    "-XX:MaxDirectMemorySize=2g",
    "-Dio.netty.tryReflectionSetAccessible=true",
    "-Dio.netty.allocator.type=pooled",
    *COMMON_JVM_MODULE_FLAGS,
]

SHARED_WORKER_TUNING = {
    "celeborn.worker.push.io.threads": "4",
    "celeborn.worker.fetch.io.threads": "4",
    "celeborn.worker.replicate.io.threads": "4",
    "celeborn.worker.rpc.io.threads": "2",
    "celeborn.worker.flusher.threads": "4",
    "celeborn.worker.flusher.hdd.threads": "4",
    "celeborn.worker.flusher.ssd.threads": "4",
    "celeborn.worker.flusher.buffer.size": "256k",
    "celeborn.worker.disk.monitor.enabled": "false",
    "celeborn.metrics.enabled": "true",
    "celeborn.port.maxRetry": "0",
    "celeborn.worker.register.timeout": "60s",
    "celeborn.worker.heartbeat.timeout": "120s",
    "celeborn.worker.directMemoryRatioToPauseReceive": "0.85",
    "celeborn.worker.directMemoryRatioToPauseReplicate": "0.95",
    "celeborn.worker.directMemoryRatioToResume": "0.50",
    "celeborn.worker.partitionSorter.directMemoryRatioThreshold": "0.60",
    "celeborn.worker.directMemoryRatioForReadBuffer": "0.10",
    "celeborn.worker.graceful.shutdown.enabled": "false",
}

RUST_WORKER_ENV = {
    "CELEBORN_WORKER_OFFHEAP_MEMORY": "2g",
    "RUST_LOG": "warn",
}


def default_jvm_io_mode() -> str:
    return "EPOLL" if platform.system() == "Linux" else "NIO"


def resolve_tokio_threads(mode: str, replicated: bool) -> int | None:
    """Resolves TOKIO_WORKER_THREADS for Rust worker parity.

    In 'match' mode:
    - Single-worker push/fetch phases each use 4 JVM Netty I/O threads -> 4 Tokio threads.
    - 2-worker replicated push activates 4 push + 4 replicate JVM Netty threads -> 8 Tokio threads.
    In 'auto' (or '0') mode: leaves TOKIO_WORKER_THREADS unset (all logical CPUs).
    """
    m = mode.strip().lower()
    if m in ("auto", "0", "none"):
        return None
    if m == "match":
        return 8 if replicated else 4
    n = int(m)
    if n <= 0:
        return None
    return n

_ACTIVE_PROCS: list[subprocess.Popen[Any]] = []
_TEMP_DIRS: list[Path] = []


def _cleanup_all() -> None:
    for proc in list(_ACTIVE_PROCS):
        terminate_proc(proc)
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


def terminate_proc(proc: subprocess.Popen[Any] | None, timeout: float = 5.0) -> None:
    if proc is None:
        return
    if proc.poll() is not None:
        if proc in _ACTIVE_PROCS:
            _ACTIVE_PROCS.remove(proc)
        return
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
        rc = _LIBSYSTEM.proc_pid_rusage(pid, 4, ctypes.byref(info))
        if rc != 0:
            return None
        scale = _TIMEBASE.numer / _TIMEBASE.denom / 1e9
        return {
            "rss_bytes": float(info.ri_resident_size),
            "phys_footprint_bytes": float(info.ri_phys_footprint),
            "lifetime_max_phys_footprint_bytes": float(info.ri_lifetime_max_phys_footprint),
            "user_s": float(info.ri_user_time) * scale,
            "sys_s": float(info.ri_system_time) * scale,
            "disk_read_bytes": float(info.ri_diskio_bytesread),
            "disk_write_bytes": float(info.ri_diskio_byteswritten),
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
            with open(f"/proc/{pid}/status", "r", encoding="utf-8") as fh:
                for line in fh:
                    if line.startswith("VmRSS:"):
                        rss_kb = int(line.split()[1])
                        break
            rss_bytes = float(rss_kb * 1024)
            return {
                "rss_bytes": rss_bytes,
                "phys_footprint_bytes": rss_bytes,
                "lifetime_max_phys_footprint_bytes": rss_bytes,
                "user_s": user_s,
                "sys_s": sys_s,
                "disk_read_bytes": 0.0,
                "disk_write_bytes": 0.0,
            }
        except OSError:
            return None


class WorkerResourceMonitor:
    """Samples one or more worker processes at 100ms intervals and computes exact
    CPU deltas and RSS / physical memory footprint statistics.
    """

    def __init__(self, workers: list[dict[str, Any]], interval_s: float = 0.1) -> None:
        self.workers = workers
        self.interval_s = interval_s
        self.idle: dict[str, dict[str, float]] = {}
        self.before: dict[str, dict[str, float]] = {}
        self.after: dict[str, dict[str, float]] = {}
        self.samples_rss: dict[str, list[float]] = {w["label"]: [] for w in workers}
        self.samples_phys: dict[str, list[float]] = {w["label"]: [] for w in workers}
        self.total_rss_samples: list[float] = []
        self.total_phys_samples: list[float] = []
        self._phase_starts: dict[str, dict[str, dict[str, float]]] = {}
        self.phase_cpu: dict[str, dict[str, float]] = {
            p: {"user_s": 0.0, "sys_s": 0.0} for p in ("push", "commit", "fetch", "cleanup")
        }
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def on_phase_boundary(self, boundary: str) -> None:
        if boundary.endswith("_start"):
            phase = boundary[: -len("_start")]
            snap: dict[str, dict[str, float]] = {}
            for w in self.workers:
                st = read_proc_stats(w["proc"].pid)
                if st is not None:
                    snap[w["label"]] = st
            self._phase_starts[phase] = snap
        elif boundary.endswith("_end"):
            phase = boundary[: -len("_end")]
            starts = self._phase_starts.pop(phase, None)
            if not starts:
                return
            acc = self.phase_cpu.setdefault(phase, {"user_s": 0.0, "sys_s": 0.0})
            for w in self.workers:
                lbl = w["label"]
                b = starts.get(lbl)
                a = read_proc_stats(w["proc"].pid)
                if b is not None and a is not None:
                    acc["user_s"] += max(0.0, a["user_s"] - b["user_s"])
                    acc["sys_s"] += max(0.0, a["sys_s"] - b["sys_s"])

    def snapshot_idle(self) -> None:
        for w in self.workers:
            st = read_proc_stats(w["proc"].pid)
            if st is not None:
                self.idle[w["label"]] = st

    def start_measured(self) -> None:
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
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        self._sample_once()
        for w in self.workers:
            st = read_proc_stats(w["proc"].pid)
            if st is not None:
                self.after[w["label"]] = st

    def summarize(
        self,
        logical_bytes: int,
        wire_bytes: int,
        pushed_wire_bytes: int = 0,
        fetched_bytes: int = 0,
    ) -> dict[str, Any]:
        mib = 1024.0 * 1024.0
        gib = 1024.0 * 1024.0 * 1024.0
        logical_gib = logical_bytes / gib if logical_bytes > 0 else 0.0
        wire_gib = wire_bytes / gib if wire_bytes > 0 else 0.0
        pushed_wire_gib = pushed_wire_bytes / gib if pushed_wire_bytes > 0 else 0.0
        fetched_gib = fetched_bytes / gib if fetched_bytes > 0 else 0.0

        per_worker: dict[str, Any] = {}
        total_user_s = 0.0
        total_sys_s = 0.0
        total_idle_rss = 0.0
        total_idle_phys = 0.0
        total_lifetime_max_phys = 0.0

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
            total_idle_rss += idle_rss
            total_idle_phys += idle_phys
            lifetime_max = a.get("lifetime_max_phys_footprint_bytes", 0.0)
            total_lifetime_max_phys += lifetime_max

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
            }

        total_cpu_s = total_user_s + total_sys_s
        tot_rss_list = self.total_rss_samples or [0.0]
        tot_phys_list = self.total_phys_samples or [0.0]

        by_phase: dict[str, Any] = {}
        for phase, vals in self.phase_cpu.items():
            pu = vals["user_s"]
            ps = vals["sys_s"]
            pt = pu + ps
            entry: dict[str, Any] = {
                "cpu_user_s": round(pu, 4),
                "cpu_sys_s": round(ps, 4),
                "cpu_total_s": round(pt, 4),
            }
            if phase == "push" and pushed_wire_gib > 0:
                entry["cpu_s_per_gib"] = round(pt / pushed_wire_gib, 4)
            elif phase == "fetch" and fetched_gib > 0:
                entry["cpu_s_per_gib"] = round(pt / fetched_gib, 4)
            by_phase[phase] = entry

        return {
            "sample_count": len(self.total_rss_samples),
            "sample_interval_ms": int(self.interval_s * 1000),
            "idle_rss_mib": round(total_idle_rss / mib, 2),
            "idle_phys_footprint_mib": round(total_idle_phys / mib, 2),
            "steady_median_rss_mib": round(statistics.median(tot_rss_list) / mib, 2),
            "p95_rss_mib": round(percentile(tot_rss_list, 0.95) / mib, 2),
            "peak_rss_mib": round(max(tot_rss_list) / mib, 2),
            "steady_median_phys_footprint_mib": round(statistics.median(tot_phys_list) / mib, 2),
            "peak_phys_footprint_mib": round(max(tot_phys_list) / mib, 2),
            "lifetime_max_phys_footprint_mib": round(total_lifetime_max_phys / mib, 2),
            "cpu_user_s": round(total_user_s, 4),
            "cpu_sys_s": round(total_sys_s, 4),
            "cpu_total_s": round(total_cpu_s, 4),
            "cpu_s_per_gib_logical": round(total_cpu_s / logical_gib, 4) if logical_gib > 0 else None,
            "cpu_s_per_gib_wire": round(total_cpu_s / wire_gib, 4) if wire_gib > 0 else None,
            "by_phase": by_phase,
            "per_worker": per_worker,
        }


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = min(len(s) - 1, max(0, math.ceil(p * len(s)) - 1))
    return s[idx]


def summary_stats(values: list[float]) -> dict[str, float]:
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


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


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
    total = 0
    files = 0
    if not path.exists():
        return 0, 0
    for root, _dirs, filenames in os.walk(path):
        for fn in filenames:
            fp = os.path.join(root, fn)
            try:
                total += os.path.getsize(fp)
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
    worker_jars_dir = celeborn_source / "worker" / "target" / f"scala-2.12" / "jars"
    if not worker_jars_dir.exists():
        raise FileNotFoundError(f"Celeborn worker dependency JARs not found at {worker_jars_dir}")
    project_cp = ":".join([
        *module_classes,
        f"{worker_jars_dir}/*",
        str(celeborn_source / "master/target/celeborn-master_2.12-0.7.0.jar"),
        str(celeborn_source / "client/target/celeborn-client_2.12-0.7.0.jar"),
        *codec_jars,
    ])
    runtime_cp = f"{BUILD_CLASSES_DIR}:{project_cp}"
    return project_cp, runtime_cp


def compile_bench_jvm(celeborn_source: Path, force: bool = False) -> str:
    project_cp, runtime_cp = resolve_celeborn_classpath(celeborn_source)
    marker = BUILD_CLASSES_DIR / "org" / "apache" / "celeborn" / "bench" / "BenchClient.class"
    if not force and marker.exists() and marker.stat().st_mtime >= SCALA_SRC.stat().st_mtime:
        return runtime_cp

    m2 = Path.home() / ".m2" / "repository"
    scala_root = m2 / "org" / "scala-lang"
    scala_cp = ":".join([
        str(scala_root / "scala-compiler" / SCALA_VERSION / f"scala-compiler-{SCALA_VERSION}.jar"),
        str(scala_root / "scala-library" / SCALA_VERSION / f"scala-library-{SCALA_VERSION}.jar"),
        str(scala_root / "scala-reflect" / SCALA_VERSION / f"scala-reflect-{SCALA_VERSION}.jar"),
    ])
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
) -> dict[str, str]:
    props = dict(SHARED_WORKER_TUNING)
    props["celeborn.master.endpoints"] = f"127.0.0.1:{master_port}"
    props["celeborn.master.internal.endpoints"] = f"127.0.0.1:{master_port}"
    props["celeborn.worker.rpc.port"] = str(ports["rpc"])
    props["celeborn.worker.push.port"] = str(ports["push"])
    props["celeborn.worker.fetch.port"] = str(ports["fetch"])
    props["celeborn.worker.replicate.port"] = str(ports["replicate"])
    props["celeborn.worker.http.port"] = str(ports["http"])
    props["celeborn.worker.http.host"] = "127.0.0.1"
    props["celeborn.worker.storage.dirs"] = f"{storage_dir}:disktype=SSD:flushthread=4"
    if extra_props:
        props.update(extra_props)
    lines = [f"{k}={v}" for k, v in sorted(props.items())]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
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
    env = dict(os.environ)
    env["CELEBORN_LOCAL_HOSTNAME"] = "127.0.0.1"
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=err_fh,
        text=True,
        env=env,
        start_new_session=True,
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
            ev = json.loads(line[len("BENCH_EVENT "):])
            if ev.get("event") == "master_ready":
                return proc, master_port, control_port
    terminate_proc(proc)
    raise TimeoutError("Timed out waiting for BenchMaster ready event")


def stop_master(proc: subprocess.Popen[Any], control_port: int) -> None:
    try:
        http_json(f"http://127.0.0.1:{control_port}/shutdown", method="POST", timeout=5.0)
        proc.wait(timeout=10.0)
    except Exception:
        pass
    terminate_proc(proc)


def spawn_worker(
    kind: str,
    label: str,
    master_port: int,
    runtime_cp: str,
    rust_bin: Path,
    work_dir: Path,
    extra_props: dict[str, str] | None = None,
    rust_tokio_threads: int | None = None,
) -> dict[str, Any]:
    rpc_p, push_p, fetch_p, rep_p, http_p = free_ports(5)
    ports = {"rpc": rpc_p, "push": push_p, "fetch": fetch_p, "replicate": rep_p, "http": http_p}
    storage_dir = work_dir / f"storage-{label}"
    storage_dir.mkdir(parents=True, exist_ok=True)
    props_path = work_dir / f"worker-{label}.properties"
    props = write_worker_properties(props_path, master_port, ports, storage_dir, extra_props)
    log_path = work_dir / f"worker-{label}.log"
    log_fh = open(log_path, "w", encoding="utf-8")

    env = dict(os.environ)
    env["CELEBORN_LOCAL_HOSTNAME"] = "127.0.0.1"
    if kind == "jvm":
        cmd = [
            "java",
            *JVM_WORKER_FLAGS,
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
        if rust_tokio_threads is not None:
            env["TOKIO_WORKER_THREADS"] = str(rust_tokio_threads)
        else:
            env.pop("TOKIO_WORKER_THREADS", None)
        cmd = [
            str(rust_bin),
            "--host",
            "127.0.0.1",
            "--properties-file",
            str(props_path),
        ]
    else:
        raise ValueError(f"Unknown worker kind: {kind}")

    t_spawn = time.perf_counter()
    proc = subprocess.Popen(
        cmd,
        stdout=log_fh,
        stderr=subprocess.STDOUT,
        env=env,
        start_new_session=True,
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
                f"Worker {worker['label']} ({worker['kind']}) exited during startup (rc={worker['proc'].returncode}):\n{log_tail}"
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
    raise RuntimeError(f"Worker {worker['label']} ({worker['kind']}) did not register within {timeout_ms}ms:\n{log_tail}")


def stop_worker(worker: dict[str, Any]) -> None:
    terminate_proc(worker["proc"])
    try:
        worker["log_fh"].close()
    except Exception:
        pass


def run_client_session(
    runtime_cp: str,
    client_cfg: dict[str, Any],
    monitor: WorkerResourceMonitor | None,
    work_dir: Path,
    tag: str,
    on_client_warmup_done: Callable[[], tuple[WorkerResourceMonitor, dict[str, str]]] | None = None,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None, dict[str, Any], dict[str, Any], dict[str, Any]]:
    cfg_path = work_dir / f"client-{tag}.json"
    cfg_path.write_text(json.dumps(client_cfg, indent=2), encoding="utf-8")
    err_path = work_dir / f"client-{tag}.err.log"
    err_fh = open(err_path, "w", encoding="utf-8")

    cmd = [
        "java",
        *JVM_CLIENT_FLAGS,
        f"-Dlog4j2.configurationFile=file://{LOG4J_QUIET}",
        "-cp",
        runtime_cp,
        "org.apache.celeborn.bench.BenchClient",
        str(cfg_path),
    ]
    env = dict(os.environ)
    env["CELEBORN_LOCAL_HOSTNAME"] = "127.0.0.1"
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

    warm_monitor: WorkerResourceMonitor | None = monitor
    cold_monitor: WorkerResourceMonitor | None = None
    updated_labels: dict[str, str] | None = None
    cold_data: dict[str, Any] | None = None
    warmup_data: dict[str, Any] | None = None
    measure_data: dict[str, Any] | None = None
    active_monitor: WorkerResourceMonitor | None = None

    try:
        assert proc.stdout is not None and proc.stdin is not None
        for line in proc.stdout:
            line = line.strip()
            if not line.startswith("BENCH_EVENT "):
                continue
            ev = json.loads(line[len("BENCH_EVENT "):])
            name = ev.get("event")
            if name == "client_warmup_done":
                if on_client_warmup_done is not None:
                    warm_monitor, updated_labels = on_client_warmup_done()
            elif name == "cold_ready":
                if warm_monitor is None:
                    raise RuntimeError("Target worker monitor not initialized before cold_ready")
                cold_monitor = WorkerResourceMonitor(warm_monitor.workers, interval_s=warm_monitor.interval_s)
                cold_monitor.idle = dict(warm_monitor.idle)
                cold_monitor.start_measured()
                active_monitor = cold_monitor
                if updated_labels is not None:
                    proc.stdin.write(f"GO_COLD {json.dumps(updated_labels)}\n")
                else:
                    proc.stdin.write("GO_COLD\n")
                proc.stdin.flush()
            elif name == "cold_done":
                if active_monitor is not None:
                    active_monitor.stop_measured()
                    active_monitor = None
                cold_data = ev["data"]
            elif name == "warmup_done":
                warmup_data = ev["data"]
                if warm_monitor is None:
                    raise RuntimeError("Target worker monitor not initialized before warmup_done")
                warm_monitor.start_measured()
                active_monitor = warm_monitor
                proc.stdin.write("GO\n")
                proc.stdin.flush()
            elif name == "phase_boundary":
                if active_monitor is not None:
                    active_monitor.on_phase_boundary(str(ev["data"]["phase"]))
            elif name == "measure_done":
                if active_monitor is not None:
                    active_monitor.stop_measured()
                    active_monitor = None
                measure_data = ev["data"]
                break

        rc = proc.wait(timeout=60.0)
        if rc != 0:
            err_fh.close()
            err_text = err_path.read_text(encoding="utf-8", errors="replace")[-4000:]
            raise RuntimeError(f"BenchClient ({tag}) failed with exit code {rc}:\n{err_text}")
    finally:
        if active_monitor is not None:
            active_monitor.stop_measured()
        terminate_proc(proc)
        try:
            err_fh.close()
        except Exception:
            pass

    if warmup_data is None or measure_data is None or warm_monitor is None:
        err_text = err_path.read_text(encoding="utf-8", errors="replace")[-4000:]
        raise RuntimeError(f"BenchClient ({tag}) did not emit both warmup and measure events:\n{err_text}")

    replicate_mult = 2 if client_cfg.get("replicate") else 1

    def _summarize_phase(mon: WorkerResourceMonitor, data: dict[str, Any]) -> dict[str, Any]:
        logical_bytes = int(data["bytesPushed"])
        fetched_bytes = int(data["bytesFetched"])
        pushed_wire_bytes = logical_bytes * replicate_mult
        wire_bytes = pushed_wire_bytes + fetched_bytes
        return mon.summarize(
            logical_bytes=logical_bytes,
            wire_bytes=wire_bytes,
            pushed_wire_bytes=pushed_wire_bytes,
            fetched_bytes=fetched_bytes,
        )

    cold_resources = (
        _summarize_phase(cold_monitor, cold_data)
        if cold_data is not None and cold_monitor is not None
        else None
    )
    warm_resources = _summarize_phase(warm_monitor, measure_data)
    return cold_data, cold_resources, warmup_data, measure_data, warm_resources


# ---------------------------------------------------------------------------
# Benchmark Scenarios
# ---------------------------------------------------------------------------

def _summarize_phase_trials(
    trials: list[dict[str, Any]],
    measured_key: str,
    resources_key: str,
) -> dict[str, Any]:
    push_vals = [float(t[measured_key]["pushMiBPerSec"]) for t in trials]
    fetch_vals = [float(t[measured_key]["fetchMiBPerSec"]) for t in trials]
    e2e_vals = [float(t[measured_key]["endToEndMiBPerSec"]) for t in trials]
    commit_vals = [float(t[measured_key]["commitSeconds"]) for t in trials]
    p50_vals = [float(t[measured_key].get("pushLatency", {}).get("overall", {}).get("p50_ms", 0.0)) for t in trials]
    p95_vals = [float(t[measured_key].get("pushLatency", {}).get("overall", {}).get("p95_ms", 0.0)) for t in trials]
    p99_vals = [float(t[measured_key].get("pushLatency", {}).get("overall", {}).get("p99_ms", 0.0)) for t in trials]
    p999_vals = [float(t[measured_key].get("pushLatency", {}).get("overall", {}).get("p99_9_ms", 0.0)) for t in trials]
    peak_rss_vals = [float(t[resources_key]["peak_rss_mib"]) for t in trials]
    med_rss_vals = [float(t[resources_key]["steady_median_rss_mib"]) for t in trials]
    idle_rss_vals = [float(t[resources_key]["idle_rss_mib"]) for t in trials]
    peak_phys_vals = [float(t[resources_key]["peak_phys_footprint_mib"]) for t in trials]
    cpu_total_vals = [float(t[resources_key]["cpu_total_s"]) for t in trials]
    cpu_wire_vals = [float(t[resources_key]["cpu_s_per_gib_wire"] or 0.0) for t in trials]
    push_cpu_gib = [
        float(t[resources_key].get("by_phase", {}).get("push", {}).get("cpu_s_per_gib") or 0.0)
        for t in trials
    ]
    fetch_cpu_gib = [
        float(t[resources_key].get("by_phase", {}).get("fetch", {}).get("cpu_s_per_gib") or 0.0)
        for t in trials
    ]
    return {
        "push_mib_per_sec": summary_stats(push_vals),
        "fetch_mib_per_sec": summary_stats(fetch_vals),
        "end_to_end_mib_per_sec": summary_stats(e2e_vals),
        "commit_seconds": summary_stats(commit_vals),
        "p50_ms": summary_stats(p50_vals),
        "p95_ms": summary_stats(p95_vals),
        "p99_ms": summary_stats(p99_vals),
        "p99_9_ms": summary_stats(p999_vals),
        "idle_rss_mib": summary_stats(idle_rss_vals),
        "steady_median_rss_mib": summary_stats(med_rss_vals),
        "peak_rss_mib": summary_stats(peak_rss_vals),
        "peak_phys_footprint_mib": summary_stats(peak_phys_vals),
        "cpu_total_s": summary_stats(cpu_total_vals),
        "cpu_s_per_gib_wire": summary_stats(cpu_wire_vals),
        "push_cpu_s_per_gib": summary_stats(push_cpu_gib),
        "fetch_cpu_s_per_gib": summary_stats(fetch_cpu_gib),
    }


def aggregate_trial_records(trials: list[dict[str, Any]]) -> dict[str, Any]:
    """Computes median + IQR summary across interleaved trials (both cold/unwarmed and
    C2-warmed steady-state) and selects the representative median-push trial.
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
) -> dict[str, Any]:
    print(f"\n=== [1/6] Cold Start Benchmark ({runs} alternating runs per worker) ===", flush=True)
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
                    kind,
                    f"{kind}-{i}",
                    master_port,
                    runtime_cp,
                    rust_bin,
                    run_dir,
                    extra_props=base_worker_props,
                    rust_tokio_threads=rust_tokio_threads,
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
        "rust_tokio_threads": rust_tokio_threads,
        "jvm": {
            "startup_ms": summary_stats(results["jvm"]),
            "idle_rss_mib": summary_stats(idle_rss["jvm"]),
            "idle_phys_footprint_mib": summary_stats(idle_phys["jvm"]),
        },
        "rust": {
            "startup_ms": summary_stats(results["rust"]),
            "idle_rss_mib": summary_stats(idle_rss["rust"]),
            "idle_phys_footprint_mib": summary_stats(idle_phys["rust"]),
        },
    }


def run_single_worker_scenario(
    name: str,
    title: str,
    runtime_cp: str,
    rust_bin: Path,
    tmp_root: Path,
    storage_types: str,
    extra_worker_props: dict[str, str],
    client_template: dict[str, Any],
    trials: int,
    rust_tokio_threads: int | None,
    assert_zero_disk: bool = False,
) -> dict[str, Any]:
    print(f"\n=== {title} ({trials} interleaved trial{'s' if trials != 1 else ''}) ===", flush=True)
    scen_dir = tmp_root / name
    scen_dir.mkdir(parents=True, exist_ok=True)
    out: dict[str, Any] = {
        "storage_types": storage_types,
        "extra_worker_props": extra_worker_props,
        "trials": trials,
        "rust_tokio_threads": rust_tokio_threads,
        "workload": {
            "mode": client_template["mode"],
            "cold": client_template.get("cold"),
            "warmup": client_template["warmup"],
            "measure": client_template["measure"],
        },
    }

    per_kind_trials: dict[str, list[dict[str, Any]]] = {"jvm": [], "rust": []}

    for trial_idx in range(trials):
        order = ["jvm", "rust"] if trial_idx % 2 == 0 else ["rust", "jvm"]
        for kind in order:
            run_dir = scen_dir / f"{kind}-t{trial_idx}"
            run_dir.mkdir(parents=True, exist_ok=True)
            master_proc, master_port, control_port = start_master(runtime_cp, storage_types, run_dir)
            prewarm_worker: dict[str, Any] | None = None
            worker: dict[str, Any] | None = None
            reg_ms = 0.0
            try:
                # Start throwaway Rust worker to C2-warm BenchClient & BenchMaster before
                # spawning the brand-new cold target worker.
                prewarm_dir = run_dir / "prewarm"
                prewarm_dir.mkdir(parents=True, exist_ok=True)
                prewarm_worker = spawn_worker(
                    "rust",
                    "prewarm",
                    master_port,
                    runtime_cp,
                    rust_bin,
                    prewarm_dir,
                    extra_props=extra_worker_props,
                    rust_tokio_threads=rust_tokio_threads,
                )
                wait_worker_registered(prewarm_worker, control_port)

                def _swap_to_cold_target() -> tuple[WorkerResourceMonitor, dict[str, str]]:
                    nonlocal prewarm_worker, worker, reg_ms
                    if prewarm_worker is not None:
                        stop_worker(prewarm_worker)
                        prewarm_worker = None
                    shutil.rmtree(prewarm_dir, ignore_errors=True)
                    http_json(f"http://127.0.0.1:{control_port}/clear-workers", method="POST")

                    worker = spawn_worker(
                        kind,
                        kind,
                        master_port,
                        runtime_cp,
                        rust_bin,
                        run_dir,
                        extra_props=extra_worker_props,
                        rust_tokio_threads=rust_tokio_threads,
                    )
                    reg_ms = wait_worker_registered(worker, control_port)
                    time.sleep(0.25)
                    mon = WorkerResourceMonitor([worker], interval_s=0.1)
                    mon.snapshot_idle()
                    labels = {f"127.0.0.1:{worker['ports']['push']}": kind}
                    return mon, labels

                cfg = dict(client_template)
                cfg["masterPort"] = master_port
                cfg["storageTypes"] = storage_types
                cfg["appId"] = f"bench-{name}-{kind}-t{trial_idx}"
                cfg["clientWarmup"] = dict(client_template["warmup"])
                cfg["workerLabels"] = {}

                cold_measured, cold_resources, warmup, measured, resources = run_client_session(
                    runtime_cp,
                    cfg,
                    None,
                    run_dir,
                    f"{name}-{kind}-t{trial_idx}",
                    on_client_warmup_done=_swap_to_cold_target,
                )
                assert worker is not None
                disk_bytes, disk_files = directory_size_bytes(worker["storage_dir"])
                if assert_zero_disk and disk_bytes > 0:
                    raise RuntimeError(
                        f"Scenario {name} ({kind} trial {trial_idx + 1}) spilled {disk_bytes} bytes "
                        f"({disk_files} files) to disk despite MEMORY tier assertion"
                    )

                record = {
                    "trial": trial_idx,
                    "order_index": order.index(kind),
                    "register_ms": round(reg_ms, 2),
                    "cold_measured": cold_measured,
                    "cold_resources": cold_resources,
                    "warmup": warmup,
                    "measured": measured,
                    "resources": resources,
                    "post_run_disk_bytes": disk_bytes,
                    "post_run_disk_files": disk_files,
                }
                per_kind_trials[kind].append(record)
                lat = measured.get("pushLatency", {}).get("overall", {})
                by_p = resources.get("by_phase", {})
                push_cpu = by_p.get("push", {}).get("cpu_s_per_gib")
                fetch_cpu = by_p.get("fetch", {}).get("cpu_s_per_gib")
                cold_str = ""
                if cold_measured is not None and cold_resources is not None:
                    clat = cold_measured.get("pushLatency", {}).get("overall", {})
                    cold_str = (
                        f" | cold: push={cold_measured['pushMiBPerSec']:6.1f} "
                        f"fetch={cold_measured['fetchMiBPerSec']:6.1f} "
                        f"p99={clat.get('p99_ms', 0.0):5.2f}ms"
                    )
                print(
                    f"  t{trial_idx + 1}/{trials} [{kind:4s}] warm: push={measured['pushMiBPerSec']:7.1f} MiB/s | "
                    f"fetch={measured['fetchMiBPerSec']:7.1f} MiB/s | "
                    f"p99={lat.get('p99_ms', 0.0):5.2f} ms | "
                    f"peakRSS={resources['peak_rss_mib']:6.1f} MiB | "
                    f"CPU={resources['cpu_total_s']:5.2f}s (push={push_cpu} fetch={fetch_cpu} s/GiB)"
                    f"{cold_str} | integrity={'OK' if measured['integrityVerified'] else 'FAIL'}",
                    flush=True,
                )
            finally:
                if prewarm_worker is not None:
                    stop_worker(prewarm_worker)
                if worker is not None:
                    stop_worker(worker)
                stop_master(master_proc, control_port)
                shutil.rmtree(run_dir, ignore_errors=True)

    for kind in ("jvm", "rust"):
        out[kind] = aggregate_trial_records(per_kind_trials[kind])

    return out


def run_replicated_scenario(
    runtime_cp: str,
    rust_bin: Path,
    tmp_root: Path,
    client_template: dict[str, Any],
    base_worker_props: dict[str, str],
    trials: int,
    rust_tokio_threads: int | None,
) -> dict[str, Any]:
    print(
        f"\n=== [6/6] Replicated Push Throughput & Tail Latency (2 Workers, {trials} interleaved trial{'s' if trials != 1 else ''}) ===",
        flush=True,
    )
    scen_dir = tmp_root / "replicated_push"
    scen_dir.mkdir(parents=True, exist_ok=True)
    topo_specs: dict[str, list[tuple[str, str]]] = {
        "jvm_to_jvm": [("jvm", "jvm-1"), ("jvm", "jvm-2")],
        "rust_to_rust": [("rust", "rust-1"), ("rust", "rust-2")],
        "mixed_interop": [("jvm", "jvm-worker"), ("rust", "rust-worker")],
    }
    out: dict[str, Any] = {
        "trials": trials,
        "rust_tokio_threads": rust_tokio_threads,
        "workload": {
            "mode": client_template["mode"],
            "replicate": True,
            "cold": client_template.get("cold"),
            "warmup": client_template["warmup"],
            "measure": client_template["measure"],
        },
        "topologies": {},
    }

    extra_props = dict(base_worker_props)
    extra_props["celeborn.client.push.replicate.enabled"] = "true"
    per_topo_trials: dict[str, list[dict[str, Any]]] = {k: [] for k in topo_specs}

    for trial_idx in range(trials):
        topo_order = (
            ["jvm_to_jvm", "rust_to_rust", "mixed_interop"]
            if trial_idx % 2 == 0
            else ["rust_to_rust", "jvm_to_jvm", "mixed_interop"]
        )
        for topo_name in topo_order:
            specs = topo_specs[topo_name]
            run_dir = scen_dir / f"{topo_name}-t{trial_idx}"
            run_dir.mkdir(parents=True, exist_ok=True)
            master_proc, master_port, control_port = start_master(runtime_cp, "HDD", run_dir)
            prewarm_workers: list[dict[str, Any]] = []
            workers: list[dict[str, Any]] = []
            reg_times: dict[str, float] = {}
            try:
                # Start 2 throwaway Rust workers to C2-warm BenchClient & BenchMaster before
                # spawning the brand-new cold target workers.
                prewarm_dir = run_dir / "prewarm"
                prewarm_dir.mkdir(parents=True, exist_ok=True)
                for idx in (1, 2):
                    pw = spawn_worker(
                        "rust",
                        f"prewarm-{idx}",
                        master_port,
                        runtime_cp,
                        rust_bin,
                        prewarm_dir,
                        extra_props=extra_props,
                        rust_tokio_threads=rust_tokio_threads,
                    )
                    prewarm_workers.append(pw)
                for pw in prewarm_workers:
                    wait_worker_registered(pw, control_port)

                def _swap_to_cold_targets() -> tuple[WorkerResourceMonitor, dict[str, str]]:
                    nonlocal prewarm_workers, workers, reg_times
                    for pw in prewarm_workers:
                        stop_worker(pw)
                    prewarm_workers = []
                    shutil.rmtree(prewarm_dir, ignore_errors=True)
                    http_json(f"http://127.0.0.1:{control_port}/clear-workers", method="POST")

                    for kind, label in specs:
                        w = spawn_worker(
                            kind,
                            label,
                            master_port,
                            runtime_cp,
                            rust_bin,
                            run_dir,
                            extra_props=extra_props,
                            rust_tokio_threads=rust_tokio_threads,
                        )
                        workers.append(w)
                    reg_times = {
                        w["label"]: round(wait_worker_registered(w, control_port), 2)
                        for w in workers
                    }
                    time.sleep(0.25)
                    mon = WorkerResourceMonitor(workers, interval_s=0.1)
                    mon.snapshot_idle()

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
                    return mon, labels

                cfg = dict(client_template)
                cfg["masterPort"] = master_port
                cfg["replicate"] = True
                cfg["storageTypes"] = "HDD"
                cfg["appId"] = f"bench-repl-{topo_name}-t{trial_idx}"
                cfg["clientWarmup"] = dict(client_template["warmup"])
                cfg["workerLabels"] = {}

                cold_measured, cold_resources, warmup, measured, resources = run_client_session(
                    runtime_cp,
                    cfg,
                    None,
                    run_dir,
                    f"{topo_name}-t{trial_idx}",
                    on_client_warmup_done=_swap_to_cold_targets,
                )

                # Verify BOTH workers actually persisted replicated shuffle data on disk
                disk_by_worker: dict[str, dict[str, int]] = {}
                measured_iters = max(1, int(measured.get("iterations", 1)))
                min_expected_disk = (
                    int(measured["bytesPushed"]) // measured_iters
                    if cfg.get("measure", {}).get("cleanupBetweenIterations")
                    else int(measured["bytesPushed"])
                )
                for w in workers:
                    b, f = directory_size_bytes(w["storage_dir"])
                    disk_by_worker[w["label"]] = {"bytes": b, "files": f}
                    if b < min_expected_disk:
                        raise RuntimeError(
                            f"Replication storage verification failed on {topo_name}/{w['label']}: "
                            f"disk_bytes={b} < expected_per_iter={min_expected_disk}"
                        )

                if topo_name == "mixed_interop":
                    placement = measured.get("partitionPlacement", {})
                    by_target = measured.get("pushLatency", {}).get("by_target", {})
                    if (
                        "jvm_primary_to_rust_replica" not in by_target
                        or "rust_primary_to_jvm_replica" not in by_target
                    ):
                        raise RuntimeError(
                            f"Mixed interop did not exercise both directions! placement={placement} by_target={list(by_target.keys())}"
                        )

                per_topo_trials[topo_name].append(
                    {
                        "trial": trial_idx,
                        "order_index": topo_order.index(topo_name),
                        "register_ms": reg_times,
                        "cold_measured": cold_measured,
                        "cold_resources": cold_resources,
                        "warmup": warmup,
                        "measured": measured,
                        "resources": resources,
                        "disk_by_worker": disk_by_worker,
                        "replica_disk_verified": True,
                    }
                )
                lat = measured.get("pushLatency", {}).get("overall", {})
                by_p = resources.get("by_phase", {})
                push_cpu = by_p.get("push", {}).get("cpu_s_per_gib")
                fetch_cpu = by_p.get("fetch", {}).get("cpu_s_per_gib")
                cold_str = ""
                if cold_measured is not None:
                    clat = cold_measured.get("pushLatency", {}).get("overall", {})
                    cold_str = (
                        f" | cold: push={cold_measured['pushMiBPerSec']:6.1f} "
                        f"p99={clat.get('p99_ms', 0.0):5.2f}ms"
                    )
                print(
                    f"  t{trial_idx + 1}/{trials} [{topo_name:13s}] warm: push={measured['pushMiBPerSec']:7.1f} MiB/s | "
                    f"fetch={measured['fetchMiBPerSec']:7.1f} MiB/s | "
                    f"p50={lat.get('p50_ms', 0.0):5.2f} ms p99={lat.get('p99_ms', 0.0):5.2f} ms | "
                    f"peakRSS={resources['peak_rss_mib']:6.1f} MiB | "
                    f"CPU={resources['cpu_total_s']:5.2f}s (push={push_cpu} fetch={fetch_cpu} s/GiB)"
                    f"{cold_str} | replicaDisk=OK",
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
                for pw in prewarm_workers:
                    stop_worker(pw)
                for w in workers:
                    stop_worker(w)
                stop_master(master_proc, control_port)
                shutil.rmtree(run_dir, ignore_errors=True)

    for topo_name in ("jvm_to_jvm", "rust_to_rust", "mixed_interop"):
        out["topologies"][topo_name] = aggregate_trial_records(per_topo_trials[topo_name])

    return out


# ---------------------------------------------------------------------------
# Metadata & Markdown Report Generation
# ---------------------------------------------------------------------------

def cmd_out(cmd: list[str]) -> str:
    res = subprocess.run(cmd, capture_output=True, text=True)
    return (res.stdout.strip() or res.stderr.strip())


def collect_environment(
    celeborn_source: Path,
    rust_bin: Path,
    shared_props: dict[str, str],
    tokio_threads_mode: str,
    jvm_io_mode: str,
    trials: int,
) -> dict[str, Any]:
    cpu_brand = cmd_out(["sysctl", "-n", "machdep.cpu.brand_string"]) if platform.system() == "Darwin" else platform.processor()
    mem_bytes = (
        int(cmd_out(["sysctl", "-n", "hw.memsize"]))
        if platform.system() == "Darwin"
        else os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    )
    os_ver = (
        f"macOS {cmd_out(['sw_vers', '-productVersion'])} ({cmd_out(['sw_vers', '-buildVersion'])})"
        if platform.system() == "Darwin"
        else platform.platform()
    )
    java_ver = cmd_out(["java", "-version"]).splitlines()[0]
    rustc_ver = cmd_out(["rustc", "--version"])
    # Exercise both executables once before cold-start timing so OS binary verification
    # (e.g. macOS AMFI first-exec cache) does not skew only run 1 of a fresh build.
    _ = cmd_out([str(rust_bin), "--help"])
    rust_sha = cmd_out(["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"])
    celeborn_sha = cmd_out(["git", "-C", str(celeborn_source), "rev-parse", "HEAD"])

    return {
        "timestamp_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "os": os_ver,
        "arch": platform.machine(),
        "cpu": cpu_brand,
        "logical_cpus": os.cpu_count(),
        "memory_gib": round(mem_bytes / (1024 ** 3), 2),
        "java_version": java_ver,
        "rustc_version": rustc_ver,
        "celeborn_worker_rs_git_sha": rust_sha,
        "celeborn_worker_rs_binary": str(rust_bin),
        "celeborn_jvm_source": str(celeborn_source),
        "celeborn_jvm_git_sha": celeborn_sha,
        "celeborn_jvm_version": "0.7.0",
        "jvm_worker_flags": JVM_WORKER_FLAGS,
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
    if stats.get("count", 1) <= 1:
        return f"{med:.{decimals}f}"
    return f"{med:.{decimals}f} (IQR {stats['iqr']:.{decimals}f})"


def render_markdown(report: dict[str, Any]) -> str:
    env = report["environment"]
    b = report["benchmarks"]
    mode_label = "SMOKE" if report["smoke"] else "FULL"
    metrics_enabled = env["shared_worker_properties"].get("celeborn.metrics.enabled", "true")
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
        f"- **Thread / Transport / Metrics Parity:** `tokio_threads={env['tokio_threads_mode']}`, `jvm_io_mode={env['jvm_io_mode']}`, `celeborn.metrics.enabled={metrics_enabled}`, `trials={env['steady_state_trials']}` (alternating order)",
        "- **Driver:** Unchanged Apache Celeborn 0.7.0 JVM `Master`, `LifecycleManager`, and `ShuffleClientImpl` in isolated OS processes",
        "- **Methodology Notes:** Both workers share identical `worker.properties`, 2 GiB direct/off-heap memory budgets (`-Xms512m -Xmx2g -XX:MaxDirectMemorySize=2g` + pooled Netty on JVM; `CELEBORN_WORKER_OFFHEAP_MEMORY=2g` on Rust), WARN-level logging, explicit C2-JIT warmup passes with warmup cleanup before timing, per-phase worker CPU accounting (`push` vs `fetch`), fresh temp storage dirs per trial, and 100% per-record CRC32 + exact-once BitSet verification. Note: single-host disk fetches primarily hit the warm OS page cache unless dataset size exceeds host RAM or caches are dropped.",
        "",
    ]

    if "cold_start" in b:
        cs = b["cold_start"]
        jm = cs["jvm"]["startup_ms"]
        rm = cs["rust"]["startup_ms"]
        jr = cs["jvm"]["idle_rss_mib"]
        rr = cs["rust"]["idle_rss_mib"]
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
            f"| Post-Registration Idle RSS (MiB) | {jr['median']:.1f} | {rr['median']:.1f} | **{fmt_ratio(jr['median'], rr['median'])} lower** |",
            "",
        ]

    single_sections = [
        ("reduce_memory", "2a. Single-Worker Reduce Shuffle (In-Memory Tier: `MEMORY,HDD`)"),
        ("reduce_disk", "2b. Single-Worker Reduce Shuffle (`pushData`, Local Disk + Warm Page-Cache Fetch)"),
        ("reduce_merged", "2c. Single-Worker Reduce Shuffle (`mergeData` / `PushMergedData`, Local Disk)"),
        ("map_partition", "2d. Single-Worker Map Partition (Push + Commit + Credit-Stream Fetch)"),
    ]
    for key, heading in single_sections:
        if key not in b:
            continue
        sc = b[key]
        jm, jr, js = sc["jvm"]["measured"], sc["jvm"]["resources"], sc["jvm"]["summary"]
        rm, rr, rs = sc["rust"]["measured"], sc["rust"]["resources"], sc["rust"]["summary"]
        jcs = sc["jvm"].get("cold_summary")
        rcs = sc["rust"].get("cold_summary")
        vol_mib = jm["bytesPushed"] / (1024.0 * 1024.0)
        tokio_lbl = sc.get("rust_tokio_threads") or "auto"
        lines += [
            f"## {heading}",
            "",
            f"Trials: `{sc.get('trials', 1)}` (alternating order), `TOKIO_WORKER_THREADS={tokio_lbl}`, "
            f"warm logical payload: `{vol_mib:.1f} MiB` pushed + `{vol_mib:.1f} MiB` fetched (`{vol_mib * 2:.1f} MiB` wire), "
            f"records verified: `{jm['recordsVerified']:,}` (JVM) / `{rm['recordsVerified']:,}` (Rust).",
            "",
        ]
        if jcs is not None and rcs is not None:
            lines += [
                "### Unwarmed (Cold Start Traffic) vs C2-Warmed (Steady-State)",
                "",
                "| Metric | JVM Cold | Rust Cold | Rust vs JVM (Cold) | JVM Warm | Rust Warm | Rust vs JVM (Warm) |",
                "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
                f"| Push Throughput (MiB/s) | {fmt_med_iqr(jcs['push_mib_per_sec'])} | {fmt_med_iqr(rcs['push_mib_per_sec'])} | {fmt_ratio(rcs['push_mib_per_sec']['median'], jcs['push_mib_per_sec']['median'])} | {fmt_med_iqr(js['push_mib_per_sec'])} | {fmt_med_iqr(rs['push_mib_per_sec'])} | {fmt_ratio(rs['push_mib_per_sec']['median'], js['push_mib_per_sec']['median'])} |",
                f"| Fetch Throughput (MiB/s) | {fmt_med_iqr(jcs['fetch_mib_per_sec'])} | {fmt_med_iqr(rcs['fetch_mib_per_sec'])} | {fmt_ratio(rcs['fetch_mib_per_sec']['median'], jcs['fetch_mib_per_sec']['median'])} | {fmt_med_iqr(js['fetch_mib_per_sec'])} | {fmt_med_iqr(rs['fetch_mib_per_sec'])} | {fmt_ratio(rs['fetch_mib_per_sec']['median'], js['fetch_mib_per_sec']['median'])} |",
                f"| End-to-End Wire (MiB/s) | {fmt_med_iqr(jcs['end_to_end_mib_per_sec'])} | {fmt_med_iqr(rcs['end_to_end_mib_per_sec'])} | {fmt_ratio(rcs['end_to_end_mib_per_sec']['median'], jcs['end_to_end_mib_per_sec']['median'])} | {fmt_med_iqr(js['end_to_end_mib_per_sec'])} | {fmt_med_iqr(rs['end_to_end_mib_per_sec'])} | {fmt_ratio(rs['end_to_end_mib_per_sec']['median'], js['end_to_end_mib_per_sec']['median'])} |",
                f"| Push Latency p50 / p99 (ms) | {jcs['p50_ms']['median']:.2f} / {jcs['p99_ms']['median']:.2f} | {rcs['p50_ms']['median']:.2f} / {rcs['p99_ms']['median']:.2f} | - | {js['p50_ms']['median']:.2f} / {js['p99_ms']['median']:.2f} | {rs['p50_ms']['median']:.2f} / {rs['p99_ms']['median']:.2f} | - |",
                f"| Push Phase CPU (CPU-s/GiB) | {jcs['push_cpu_s_per_gib']['median']:.3f} | {rcs['push_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(jcs['push_cpu_s_per_gib']['median'], rcs['push_cpu_s_per_gib']['median'])} less | {js['push_cpu_s_per_gib']['median']:.3f} | {rs['push_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(js['push_cpu_s_per_gib']['median'], rs['push_cpu_s_per_gib']['median'])} less |",
                f"| Fetch Phase CPU (CPU-s/GiB) | {jcs['fetch_cpu_s_per_gib']['median']:.3f} | {rcs['fetch_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(jcs['fetch_cpu_s_per_gib']['median'], rcs['fetch_cpu_s_per_gib']['median'])} less | {js['fetch_cpu_s_per_gib']['median']:.3f} | {rs['fetch_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(js['fetch_cpu_s_per_gib']['median'], rs['fetch_cpu_s_per_gib']['median'])} less |",
                f"| Peak RSS (MiB) | {fmt_med_iqr(jcs['peak_rss_mib'])} | {fmt_med_iqr(rcs['peak_rss_mib'])} | {fmt_ratio(jcs['peak_rss_mib']['median'], rcs['peak_rss_mib']['median'])} lower | {fmt_med_iqr(js['peak_rss_mib'])} | {fmt_med_iqr(rs['peak_rss_mib'])} | {fmt_ratio(js['peak_rss_mib']['median'], rs['peak_rss_mib']['median'])} lower |",
                "",
            ]
        lines += [
            "### Detailed C2-Warmed Steady-State Metrics",
            "",
            "| Metric | JVM Worker (0.7.0) | Rust Worker (`--release`) | Rust vs JVM |",
            "| --- | ---: | ---: | ---: |",
            f"| Push Throughput (MiB/s) | {fmt_med_iqr(js['push_mib_per_sec'])} | {fmt_med_iqr(rs['push_mib_per_sec'])} | {fmt_ratio(rs['push_mib_per_sec']['median'], js['push_mib_per_sec']['median'])} |",
            f"| Commit Time (s) | {js['commit_seconds']['median']:.3f} | {rs['commit_seconds']['median']:.3f} | - |",
            f"| Fetch Throughput (MiB/s) | {fmt_med_iqr(js['fetch_mib_per_sec'])} | {fmt_med_iqr(rs['fetch_mib_per_sec'])} | {fmt_ratio(rs['fetch_mib_per_sec']['median'], js['fetch_mib_per_sec']['median'])} |",
            f"| End-to-End Wire Throughput (MiB/s) | {fmt_med_iqr(js['end_to_end_mib_per_sec'])} | {fmt_med_iqr(rs['end_to_end_mib_per_sec'])} | {fmt_ratio(rs['end_to_end_mib_per_sec']['median'], js['end_to_end_mib_per_sec']['median'])} |",
            f"| Push RPC Latency p50 / p95 / p99 (ms) | {js['p50_ms']['median']:.2f} / {js['p95_ms']['median']:.2f} / {js['p99_ms']['median']:.2f} | {rs['p50_ms']['median']:.2f} / {rs['p95_ms']['median']:.2f} / {rs['p99_ms']['median']:.2f} | - |",
            f"| Idle RSS (MiB) | {js['idle_rss_mib']['median']:.1f} | {rs['idle_rss_mib']['median']:.1f} | {fmt_ratio(js['idle_rss_mib']['median'], rs['idle_rss_mib']['median'])} lower |",
            f"| Steady-State Median RSS (MiB) | {js['steady_median_rss_mib']['median']:.1f} | {rs['steady_median_rss_mib']['median']:.1f} | {fmt_ratio(js['steady_median_rss_mib']['median'], rs['steady_median_rss_mib']['median'])} lower |",
            f"| Peak RSS (MiB) | {fmt_med_iqr(js['peak_rss_mib'])} | {fmt_med_iqr(rs['peak_rss_mib'])} | {fmt_ratio(js['peak_rss_mib']['median'], rs['peak_rss_mib']['median'])} lower |",
            f"| Peak Mach Phys Footprint (MiB) | {js['peak_phys_footprint_mib']['median']:.1f} | {rs['peak_phys_footprint_mib']['median']:.1f} | {fmt_ratio(js['peak_phys_footprint_mib']['median'], rs['peak_phys_footprint_mib']['median'])} lower |",
            f"| Worker CPU Total (s, median) | {js['cpu_total_s']['median']:.3f} ({jr['cpu_user_s']:.2f}u+{jr['cpu_sys_s']:.2f}s) | {rs['cpu_total_s']['median']:.3f} ({rr['cpu_user_s']:.2f}u+{rr['cpu_sys_s']:.2f}s) | {fmt_ratio(js['cpu_total_s']['median'], rs['cpu_total_s']['median'])} less CPU |",
            f"| Push Phase CPU (CPU-s / GiB pushed) | {js['push_cpu_s_per_gib']['median']:.3f} | {rs['push_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(js['push_cpu_s_per_gib']['median'], rs['push_cpu_s_per_gib']['median'])} more efficient |",
            f"| Fetch Phase CPU (CPU-s / GiB fetched) | {js['fetch_cpu_s_per_gib']['median']:.3f} | {rs['fetch_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(js['fetch_cpu_s_per_gib']['median'], rs['fetch_cpu_s_per_gib']['median'])} more efficient |",
            f"| Total CPU Efficiency (CPU-s / GiB wire) | {js['cpu_s_per_gib_wire']['median']:.3f} | {rs['cpu_s_per_gib_wire']['median']:.3f} | {fmt_ratio(js['cpu_s_per_gib_wire']['median'], rs['cpu_s_per_gib_wire']['median'])} more efficient |",
            f"| Client CRC Overhead (fill / verify CPU-s) | {jm.get('clientFillCpuSeconds', 0.0):.2f} / {jm.get('clientVerifyCpuSeconds', 0.0):.2f} | {rm.get('clientFillCpuSeconds', 0.0):.2f} / {rm.get('clientVerifyCpuSeconds', 0.0):.2f} | - |",
            f"| Data Integrity (CRC32 + BitSet) | {'PASS' if jm['integrityVerified'] else 'FAIL'} | {'PASS' if rm['integrityVerified'] else 'FAIL'} | - |",
            "",
        ]

    if "replicated_push" in b:
        rep_sec = b["replicated_push"]
        rep = rep_sec["topologies"]
        tokio_lbl = rep_sec.get("rust_tokio_threads") or "auto"
        lines += [
            "## 3. Replicated Push Throughput & Tail Latency (`pushReplicateEnabled=true`)",
            "",
            f"Trials: `{rep_sec.get('trials', 1)}` (alternating order), `TOKIO_WORKER_THREADS={tokio_lbl}`.",
            "",
            "| Topology | Phase | Push (MiB/s) | Fetch (MiB/s) | p50 (ms) | p95 (ms) | p99 (ms) | p99.9 (ms) | Peak RSS (MiB, 2w) | Push CPU-s/GiB | Fetch CPU-s/GiB | Replica Disk |",
            "| --- | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |",
        ]
        for topo in ["jvm_to_jvm", "rust_to_rust", "mixed_interop"]:
            if topo not in rep:
                continue
            t = rep[topo]
            m = t["measured"]
            cs = t.get("cold_summary")
            if cs is not None:
                lines.append(
                    f"| `{topo}` | cold | {fmt_med_iqr(cs['push_mib_per_sec'])} | {fmt_med_iqr(cs['fetch_mib_per_sec'])} | "
                    f"{cs['p50_ms']['median']:.2f} | {cs['p95_ms']['median']:.2f} | {cs['p99_ms']['median']:.2f} | {cs['p99_9_ms']['median']:.2f} | "
                    f"{cs['peak_rss_mib']['median']:.1f} | {cs['push_cpu_s_per_gib']['median']:.3f} | {cs['fetch_cpu_s_per_gib']['median']:.3f} | "
                    f"{'PASS' if t['replica_disk_verified'] and m['integrityVerified'] else 'FAIL'} |"
                )
            s = t["summary"]
            lines.append(
                f"| `{topo}` | warm | {fmt_med_iqr(s['push_mib_per_sec'])} | {fmt_med_iqr(s['fetch_mib_per_sec'])} | "
                f"{s['p50_ms']['median']:.2f} | {s['p95_ms']['median']:.2f} | {s['p99_ms']['median']:.2f} | {s['p99_9_ms']['median']:.2f} | "
                f"{s['peak_rss_mib']['median']:.1f} | {s['push_cpu_s_per_gib']['median']:.3f} | {s['fetch_cpu_s_per_gib']['median']:.3f} | "
                f"{'PASS' if t['replica_disk_verified'] and m['integrityVerified'] else 'FAIL'} |"
            )
        if "mixed_interop" in rep:
            mi = rep["mixed_interop"]["measured"]
            by_t = mi["pushLatency"]["by_target"]
            lines += [
                "",
                "### Mixed Interop Per-Direction Breakdown (`JVM <-> Rust`)",
                "",
                "| Direction | RPCs | p50 (ms) | p95 (ms) | p99 (ms) | p99.9 (ms) | Max (ms) |",
                "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
            ]
            for direction, dlat in by_t.items():
                lines.append(
                    f"| `{direction}` | {dlat['count']:,} | {dlat['p50_ms']:.2f} | {dlat['p95_ms']:.2f} | "
                    f"{dlat['p99_ms']:.2f} | {dlat['p99_9_ms']:.2f} | {dlat['max_ms']:.2f} |"
                )
        lines.append("")

    lines += [
        "## Exact Worker Flags & Properties",
        "",
        "### JVM Worker Flags",
        "```",
        " ".join(env["jvm_worker_flags"]),
        "```",
        "",
        "### Rust Worker Environment",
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


# ---------------------------------------------------------------------------
# Main Entrypoint
# ---------------------------------------------------------------------------

def build_workload_configs(smoke: bool, io_mode: str) -> dict[str, Any]:
    if smoke:
        return {
            "cold_start_runs": 2,
            "default_trials": 1,
            "reduce_memory": {
                "mode": "reduce",
                "replicate": False,
                "ioMode": io_mode,
                "maxInFlightPerWorker": 32,
                "connectionsPerPeer": 2,
                "clientIoThreads": 2,
                "cold": {
                    "numPartitions": 2,
                    "numMappers": 2,
                    "numReducers": 2,
                    "recordsPerMapperPerPartition": 16,
                    "recordSize": 65536,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
                "warmup": {
                    "numPartitions": 2,
                    "numMappers": 2,
                    "numReducers": 2,
                    "recordsPerMapperPerPartition": 16,
                    "recordSize": 16384,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
                "measure": {
                    "numPartitions": 2,
                    "numMappers": 2,
                    "numReducers": 2,
                    "recordsPerMapperPerPartition": 16,
                    "recordSize": 65536,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
            },
            "reduce_disk": {
                "mode": "reduce",
                "replicate": False,
                "ioMode": io_mode,
                "maxInFlightPerWorker": 64,
                "connectionsPerPeer": 4,
                "clientIoThreads": 4,
                "cold": {
                    "numPartitions": 4,
                    "numMappers": 4,
                    "numReducers": 4,
                    "recordsPerMapperPerPartition": 16,
                    "recordSize": 65536,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
                "warmup": {
                    "numPartitions": 4,
                    "numMappers": 4,
                    "numReducers": 4,
                    "recordsPerMapperPerPartition": 8,
                    "recordSize": 65536,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
                "measure": {
                    "numPartitions": 4,
                    "numMappers": 4,
                    "numReducers": 4,
                    "recordsPerMapperPerPartition": 16,
                    "recordSize": 65536,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
            },
            "reduce_merged": {
                "mode": "reduce",
                "replicate": False,
                "ioMode": io_mode,
                "pushBufferMaxSize": "64K",
                "maxInFlightPerWorker": 64,
                "connectionsPerPeer": 4,
                "clientIoThreads": 4,
                "cold": {
                    "pushApi": "merge",
                    "numPartitions": 8,
                    "numMappers": 4,
                    "numReducers": 4,
                    "recordsPerMapperPerPartition": 32,
                    "recordSize": 8192,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
                "warmup": {
                    "pushApi": "merge",
                    "numPartitions": 8,
                    "numMappers": 4,
                    "numReducers": 4,
                    "recordsPerMapperPerPartition": 16,
                    "recordSize": 8192,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
                "measure": {
                    "pushApi": "merge",
                    "numPartitions": 8,
                    "numMappers": 4,
                    "numReducers": 4,
                    "recordsPerMapperPerPartition": 32,
                    "recordSize": 8192,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
            },
            "map_partition": {
                "mode": "map_partition",
                "replicate": False,
                "ioMode": io_mode,
                "maxInFlightPerWorker": 32,
                "connectionsPerPeer": 2,
                "clientIoThreads": 2,
                "cold": {
                    "numMapPartitions": 2,
                    "recordsPerPartition": 64,
                    "recordSize": 32752,
                    "concurrency": 2,
                    "maxInFlightPerPartition": 16,
                    "initialCredit": 64,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
                "warmup": {
                    "numMapPartitions": 2,
                    "recordsPerPartition": 32,
                    "recordSize": 32752,
                    "concurrency": 2,
                    "maxInFlightPerPartition": 16,
                    "initialCredit": 64,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
                "measure": {
                    "numMapPartitions": 2,
                    "recordsPerPartition": 64,
                    "recordSize": 32752,
                    "concurrency": 2,
                    "maxInFlightPerPartition": 16,
                    "initialCredit": 64,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
            },
            "replicated_push": {
                "mode": "reduce",
                "replicate": True,
                "ioMode": io_mode,
                "maxInFlightPerWorker": 64,
                "connectionsPerPeer": 4,
                "clientIoThreads": 4,
                "cold": {
                    "numPartitions": 4,
                    "numMappers": 4,
                    "numReducers": 4,
                    "recordsPerMapperPerPartition": 16,
                    "recordSize": 65536,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
                "warmup": {
                    "numPartitions": 4,
                    "numMappers": 4,
                    "numReducers": 4,
                    "recordsPerMapperPerPartition": 8,
                    "recordSize": 65536,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
                "measure": {
                    "numPartitions": 4,
                    "numMappers": 4,
                    "numReducers": 4,
                    "recordsPerMapperPerPartition": 16,
                    "recordSize": 65536,
                    "iterations": 1,
                    "cleanupBetweenIterations": True,
                },
            },
        }

    # Full benchmark suite: each scenario measures BOTH cold (unwarmed) traffic right after
    # startup and C2-warmed steady-state traffic after 12k-24.5k warmup RPCs.
    return {
        "cold_start_runs": 7,
        "default_trials": 3,
        "reduce_memory": {
            "mode": "reduce",
            "replicate": False,
            "ioMode": io_mode,
            "maxInFlightPerWorker": 64,
            "connectionsPerPeer": 4,
            "clientIoThreads": 4,
            "cold": {
                # 1 iter * 64 MiB (1,024 RPCs) immediately on freshly started worker
                "numPartitions": 8,
                "numMappers": 8,
                "numReducers": 8,
                "recordsPerMapperPerPartition": 16,
                "recordSize": 65536,
                "iterations": 1,
                "cleanupBetweenIterations": True,
            },
            "warmup": {
                # 8 partitions * 8 mappers * 64 * 16 KiB = 64 MiB/iter * 4 iters = 16,384 RPCs = 256 MiB
                # Total across cold (64 MiB) + warmup (256 MiB) + measure (320 MiB) = 640 MiB < 716 MiB (0.35 * 2 GiB),
                # ensuring 0 disk spill deterministically under production 120s heartbeat timeout.
                "numPartitions": 8,
                "numMappers": 8,
                "numReducers": 8,
                "recordsPerMapperPerPartition": 64,
                "recordSize": 16384,
                "iterations": 4,
                "cleanupBetweenIterations": True,
            },
            "measure": {
                # 8 partitions * 8 mappers * 16 * 64 KiB = 64 MiB/iter * 5 iters = 320 MiB logical (640 MiB wire)
                "numPartitions": 8,
                "numMappers": 8,
                "numReducers": 8,
                "recordsPerMapperPerPartition": 16,
                "recordSize": 65536,
                "iterations": 5,
                "cleanupBetweenIterations": True,
            },
        },
        "reduce_disk": {
            "mode": "reduce",
            "replicate": False,
            "ioMode": io_mode,
            "maxInFlightPerWorker": 64,
            "connectionsPerPeer": 4,
            "clientIoThreads": 4,
            "cold": {
                # 1 iter * 512 MiB (8,192 RPCs) immediately on freshly started worker
                "numPartitions": 16,
                "numMappers": 8,
                "numReducers": 8,
                "recordsPerMapperPerPartition": 64,
                "recordSize": 65536,
                "iterations": 1,
                "cleanupBetweenIterations": True,
            },
            "warmup": {
                # 16 partitions * 8 mappers * 64 * 64 KiB = 512 MiB/iter * 2 iters = 16,384 RPCs C2 JIT warmup
                "numPartitions": 16,
                "numMappers": 8,
                "numReducers": 8,
                "recordsPerMapperPerPartition": 64,
                "recordSize": 65536,
                "iterations": 2,
                "cleanupBetweenIterations": True,
            },
            "measure": {
                # 16 partitions * 8 mappers * 128 * 64 KiB = 1024 MiB (1 GiB)/iter * 3 iters = 3 GiB logical (6 GiB wire)
                "numPartitions": 16,
                "numMappers": 8,
                "numReducers": 8,
                "recordsPerMapperPerPartition": 128,
                "recordSize": 65536,
                "iterations": 3,
                "cleanupBetweenIterations": True,
            },
        },
        "reduce_merged": {
            "mode": "reduce",
            "replicate": False,
            "ioMode": io_mode,
            "pushBufferMaxSize": "64K",
            "maxInFlightPerWorker": 64,
            "connectionsPerPeer": 4,
            "clientIoThreads": 4,
            "cold": {
                # 1 iter * 256 MiB batched via mergeData on freshly started worker
                "pushApi": "merge",
                "numPartitions": 16,
                "numMappers": 8,
                "numReducers": 8,
                "recordsPerMapperPerPartition": 256,
                "recordSize": 8192,
                "iterations": 1,
                "cleanupBetweenIterations": True,
            },
            "warmup": {
                # 16 partitions * 8 mappers * 256 * 8 KiB = 256 MiB/iter * 3 iters = 768 MiB batched into ~12,288 PushMergedData RPCs
                "pushApi": "merge",
                "numPartitions": 16,
                "numMappers": 8,
                "numReducers": 8,
                "recordsPerMapperPerPartition": 256,
                "recordSize": 8192,
                "iterations": 3,
                "cleanupBetweenIterations": True,
            },
            "measure": {
                # 16 partitions * 8 mappers * 512 * 8 KiB = 512 MiB/iter * 3 iters = 1.5 GiB logical (3 GiB wire)
                "pushApi": "merge",
                "numPartitions": 16,
                "numMappers": 8,
                "numReducers": 8,
                "recordsPerMapperPerPartition": 512,
                "recordSize": 8192,
                "iterations": 3,
                "cleanupBetweenIterations": True,
            },
        },
        "map_partition": {
            "mode": "map_partition",
            "replicate": False,
            "ioMode": io_mode,
            "maxInFlightPerWorker": 64,
            "connectionsPerPeer": 4,
            "clientIoThreads": 4,
            "cold": {
                # 1 iter * 256 MiB (8,192 RPCs) immediately on freshly started worker
                "numMapPartitions": 8,
                "recordsPerPartition": 1024,
                "recordSize": 32752,
                "concurrency": 4,
                "maxInFlightPerPartition": 16,
                "initialCredit": 128,
                "iterations": 1,
                "cleanupBetweenIterations": True,
            },
            "warmup": {
                # 8 partitions * 1024 * 32 KiB ~= 256 MiB/iter * 3 iters = 24,576 RPCs C2 JIT warmup
                "numMapPartitions": 8,
                "recordsPerPartition": 1024,
                "recordSize": 32752,
                "concurrency": 4,
                "maxInFlightPerPartition": 16,
                "initialCredit": 128,
                "iterations": 3,
                "cleanupBetweenIterations": True,
            },
            "measure": {
                # 8 partitions * 1024 * 32 KiB ~= 256 MiB/iter * 3 iters = 768 MiB pushed + 768 MiB fetched
                "numMapPartitions": 8,
                "recordsPerPartition": 1024,
                "recordSize": 32752,
                "concurrency": 4,
                "maxInFlightPerPartition": 16,
                "initialCredit": 128,
                "iterations": 3,
                "cleanupBetweenIterations": True,
            },
        },
        "replicated_push": {
            "mode": "reduce",
            "replicate": True,
            "ioMode": io_mode,
            "maxInFlightPerWorker": 64,
            "connectionsPerPeer": 4,
            "clientIoThreads": 4,
            "cold": {
                # 1 iter * 512 MiB logical (1,024 MiB replicated) immediately on freshly started workers
                "numPartitions": 16,
                "numMappers": 8,
                "numReducers": 8,
                "recordsPerMapperPerPartition": 64,
                "recordSize": 65536,
                "iterations": 1,
                "cleanupBetweenIterations": True,
            },
            "warmup": {
                # 16 partitions * 8 mappers * 64 * 64 KiB = 512 MiB/iter * 2 iters = 16,384 RPCs C2 JIT warmup
                "numPartitions": 16,
                "numMappers": 8,
                "numReducers": 8,
                "recordsPerMapperPerPartition": 64,
                "recordSize": 65536,
                "iterations": 2,
                "cleanupBetweenIterations": True,
            },
            "measure": {
                # 16 partitions * 8 mappers * 128 * 64 KiB = 1024 MiB/iter * 2 iters = 2048 MiB logical (4096 MiB replicated, 32,768 RPCs)
                "numPartitions": 16,
                "numMappers": 8,
                "numReducers": 8,
                "recordsPerMapperPerPartition": 128,
                "recordSize": 65536,
                "iterations": 2,
                "cleanupBetweenIterations": True,
            },
        },
    }


def main() -> int:
    all_scenarios = [
        "cold_start",
        "reduce_memory",
        "reduce_disk",
        "reduce_merged",
        "map_partition",
        "replicated_push",
    ]
    parser = argparse.ArgumentParser(
        description="Apples-to-apples performance benchmarks for celeborn-worker-rs vs Celeborn 0.7.0 JVM Worker"
    )
    parser.add_argument("--smoke", action="store_true", help="Run fast small-volume end-to-end verification")
    parser.add_argument(
        "--scenarios",
        nargs="+",
        choices=all_scenarios,
        default=all_scenarios,
        help="Subset of scenarios to execute",
    )
    parser.add_argument(
        "--trials",
        type=int,
        default=None,
        help="Number of interleaved trials per steady-state scenario (default: 3 full, 1 smoke)",
    )
    parser.add_argument(
        "--tokio-threads",
        type=str,
        default="match",
        help="Rust TOKIO_WORKER_THREADS policy: 'match' (4 single-worker / 8 replicated to match JVM Netty threads), 'auto' (all CPUs), or explicit integer",
    )
    parser.add_argument(
        "--jvm-io-mode",
        type=str,
        choices=["NIO", "EPOLL"],
        default=default_jvm_io_mode(),
        help="Netty I/O transport mode for JVM worker/client (default: EPOLL on Linux, NIO on macOS)",
    )
    parser.add_argument(
        "--disable-metrics",
        action="store_true",
        help="Disable celeborn.metrics.enabled on both workers (default: true, matching production)",
    )
    parser.add_argument("--celeborn-source", type=Path, default=DEFAULT_CELEBORN_SOURCE)
    parser.add_argument("--rust-bin", type=Path, default=DEFAULT_RUST_BIN)
    parser.add_argument("--rebuild-jvm", action="store_true", help="Force recompiling CelebornBench.scala")
    parser.add_argument("--out-dir", type=Path, default=None, help="Directory for results.json and report.md")
    args = parser.parse_args()

    if not args.rust_bin.exists():
        raise FileNotFoundError(
            f"Missing release Rust binary at {args.rust_bin}. Run: cargo build --release --locked --bin celeborn-worker"
        )
    if not args.celeborn_source.exists():
        raise FileNotFoundError(
            f"Missing pinned Celeborn 0.7.0 source at {args.celeborn_source}. "
            "See benchmarks/README.md to clone and build into benchmarks/.baseline/celeborn "
            "or pass --celeborn-source <path> (or set CELEBORN_SOURCE)."
        )

    actual_commit = cmd_out(["git", "-C", str(args.celeborn_source), "rev-parse", "HEAD"])
    if actual_commit != PINNED_CELEBORN_COMMIT:
        raise RuntimeError(
            f"Celeborn source commit mismatch: expected {PINNED_CELEBORN_COMMIT}, got {actual_commit}"
        )

    base_worker_props = dict(SHARED_WORKER_TUNING)
    if args.disable_metrics:
        base_worker_props["celeborn.metrics.enabled"] = "false"
    for mod in ("data", "push", "fetch", "replicate", "rpc"):
        base_worker_props[f"celeborn.{mod}.io.mode"] = args.jvm_io_mode

    cfgs = build_workload_configs(args.smoke, args.jvm_io_mode)
    trials = args.trials if args.trials is not None else int(cfgs["default_trials"])
    if trials < 1:
        raise ValueError("--trials must be >= 1")

    single_tokio_threads = resolve_tokio_threads(args.tokio_threads, replicated=False)
    repl_tokio_threads = resolve_tokio_threads(args.tokio_threads, replicated=True)

    runtime_cp = compile_bench_jvm(args.celeborn_source, force=args.rebuild_jvm)
    env_info = collect_environment(
        args.celeborn_source,
        args.rust_bin,
        base_worker_props,
        args.tokio_threads,
        args.jvm_io_mode,
        trials,
    )

    ts = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    mode_tag = "smoke" if args.smoke else "full"
    out_dir = args.out_dir or (SCRIPT_DIR / "results" / f"{ts}-{mode_tag}")
    out_dir.mkdir(parents=True, exist_ok=True)

    tmp_root = Path(tempfile.mkdtemp(prefix="celeborn-bench-"))
    _TEMP_DIRS.append(tmp_root)

    print(f"Benchmark mode : {mode_tag.upper()} (trials={trials})", flush=True)
    print(f"Parity config  : tokio_threads={args.tokio_threads} (single={single_tokio_threads}, repl={repl_tokio_threads}), jvm_io_mode={args.jvm_io_mode}, metrics={base_worker_props['celeborn.metrics.enabled']}", flush=True)
    print(f"Rust binary    : {args.rust_bin}", flush=True)
    print(f"JVM baseline   : Apache Celeborn 0.7.0 ({actual_commit[:12]})", flush=True)
    print(f"Output dir     : {out_dir}", flush=True)

    benchmarks: dict[str, Any] = {}
    selected = set(args.scenarios)

    if "cold_start" in selected:
        benchmarks["cold_start"] = run_cold_start_benchmark(
            runtime_cp,
            args.rust_bin,
            cfgs["cold_start_runs"],
            tmp_root,
            base_worker_props,
            single_tokio_threads,
        )

    if "reduce_memory" in selected:
        mem_props = dict(base_worker_props)
        mem_props.update({
            "celeborn.storage.availableTypes": "MEMORY,HDD",
            "celeborn.worker.storage.createFilePolicy": "MEMORY,HDD",
            "celeborn.worker.storage.evictFilePolicy": "MEMORY,HDD",
            "celeborn.worker.memoryFileStorage.maxFileSize": "64m",
            "celeborn.worker.directMemoryRatioForMemoryFileStorage": "0.35",
        })
        benchmarks["reduce_memory"] = run_single_worker_scenario(
            "reduce_memory",
            "[2/6] Single-Worker Reduce Shuffle (In-Memory Tier: MEMORY,HDD)",
            runtime_cp,
            args.rust_bin,
            tmp_root,
            "MEMORY,HDD",
            mem_props,
            cfgs["reduce_memory"],
            trials=trials,
            rust_tokio_threads=single_tokio_threads,
            assert_zero_disk=True,
        )

    if "reduce_disk" in selected:
        disk_props = dict(base_worker_props)
        disk_props["celeborn.storage.availableTypes"] = "HDD"
        benchmarks["reduce_disk"] = run_single_worker_scenario(
            "reduce_disk",
            "[3/6] Single-Worker Reduce Shuffle (pushData, Local Disk + Warm Page-Cache Fetch)",
            runtime_cp,
            args.rust_bin,
            tmp_root,
            "HDD",
            disk_props,
            cfgs["reduce_disk"],
            trials=trials,
            rust_tokio_threads=single_tokio_threads,
        )

    if "reduce_merged" in selected:
        merged_props = dict(base_worker_props)
        merged_props["celeborn.storage.availableTypes"] = "HDD"
        benchmarks["reduce_merged"] = run_single_worker_scenario(
            "reduce_merged",
            "[4/6] Single-Worker Reduce Shuffle (mergeData / PushMergedData, Local Disk)",
            runtime_cp,
            args.rust_bin,
            tmp_root,
            "HDD",
            merged_props,
            cfgs["reduce_merged"],
            trials=trials,
            rust_tokio_threads=single_tokio_threads,
        )

    if "map_partition" in selected:
        map_props = dict(base_worker_props)
        map_props.update({
            "celeborn.storage.availableTypes": "HDD",
            "celeborn.worker.memory.readBuffer.size": "32k",
        })
        benchmarks["map_partition"] = run_single_worker_scenario(
            "map_partition",
            "[5/6] Single-Worker Map Partition (Push + Commit + Credit-Stream Fetch)",
            runtime_cp,
            args.rust_bin,
            tmp_root,
            "HDD",
            map_props,
            cfgs["map_partition"],
            trials=trials,
            rust_tokio_threads=single_tokio_threads,
        )

    if "replicated_push" in selected:
        benchmarks["replicated_push"] = run_replicated_scenario(
            runtime_cp,
            args.rust_bin,
            tmp_root,
            cfgs["replicated_push"],
            base_worker_props,
            trials=trials,
            rust_tokio_threads=repl_tokio_threads,
        )

    report = {
        "schema_version": 2,
        "smoke": args.smoke,
        "environment": env_info,
        "benchmarks": benchmarks,
    }

    json_path = out_dir / "results.json"
    md_path = out_dir / "report.md"
    json_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(render_markdown(report), encoding="utf-8")

    print(f"\nWrote JSON results : {json_path}", flush=True)
    print(f"Wrote Markdown     : {md_path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
