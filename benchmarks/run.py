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

JVM_MASTER_FLAGS = ["-Xms512m", "-Xmx1g", *COMMON_JVM_MODULE_FLAGS]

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
    return n if n > 0 else None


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
            self._phase_starts[phase] = {
                w["label"]: st
                for w in self.workers
                if (st := read_proc_stats(w["proc"].pid)) is not None
            }
        elif boundary.endswith("_end"):
            phase = boundary[: -len("_end")]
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
            if (st := read_proc_stats(w["proc"].pid)) is not None:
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
        total_user_s = total_sys_s = 0.0
        total_idle_rss = total_idle_phys = total_lifetime_max_phys = 0.0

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

        phase_gib = {"push": pushed_wire_gib, "fetch": fetched_gib}
        by_phase: dict[str, Any] = {}
        for phase, vals in self.phase_cpu.items():
            pu, ps = vals["user_s"], vals["sys_s"]
            pt = pu + ps
            entry: dict[str, Any] = {
                "cpu_user_s": round(pu, 4),
                "cpu_sys_s": round(ps, 4),
                "cpu_total_s": round(pt, 4),
            }
            if phase_gib.get(phase, 0.0) > 0:
                entry["cpu_s_per_gib"] = round(pt / phase_gib[phase], 4)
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
) -> dict[str, str]:
    props = {
        **SHARED_WORKER_TUNING,
        "celeborn.master.endpoints": f"127.0.0.1:{master_port}",
        "celeborn.master.internal.endpoints": f"127.0.0.1:{master_port}",
        "celeborn.worker.rpc.port": str(ports["rpc"]),
        "celeborn.worker.push.port": str(ports["push"]),
        "celeborn.worker.fetch.port": str(ports["fetch"]),
        "celeborn.worker.replicate.port": str(ports["replicate"]),
        "celeborn.worker.http.port": str(ports["http"]),
        "celeborn.worker.http.host": "127.0.0.1",
        "celeborn.worker.storage.dirs": f"{storage_dir}:disktype=SSD:flushthread=4",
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

    env = {**os.environ, "CELEBORN_LOCAL_HOSTNAME": "127.0.0.1"}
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
        cmd = [str(rust_bin), "--host", "127.0.0.1", "--properties-file", str(props_path)]
    else:
        raise ValueError(f"Unknown worker kind: {kind}")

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
    terminate_proc(worker["proc"])
    try:
        worker["log_fh"].close()
    except Exception:
        pass


def run_client_session(
    runtime_cp: str,
    client_cfg: dict[str, Any],
    work_dir: Path,
    tag: str,
    on_client_warmup_done: Callable[[], tuple[WorkerResourceMonitor, dict[str, str]]],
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

    warm_monitor: WorkerResourceMonitor | None = None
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
                warm_monitor, updated_labels = on_client_warmup_done()
            elif name == "cold_ready":
                if warm_monitor is None:
                    raise RuntimeError("Target worker monitor not initialized before cold_ready")
                cold_monitor = WorkerResourceMonitor(warm_monitor.workers, interval_s=warm_monitor.interval_s)
                cold_monitor.idle = dict(warm_monitor.idle)
                cold_monitor.start_measured()
                active_monitor = cold_monitor
                go_cmd = f"GO_COLD {json.dumps(updated_labels)}\n" if updated_labels is not None else "GO_COLD\n"
                proc.stdin.write(go_cmd)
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
        return mon.summarize(
            logical_bytes=logical_bytes,
            wire_bytes=pushed_wire_bytes + fetched_bytes,
            pushed_wire_bytes=pushed_wire_bytes,
            fetched_bytes=fetched_bytes,
        )

    cold_resources = (
        _summarize_phase(cold_monitor, cold_data)
        if cold_data is not None and cold_monitor is not None
        else None
    )
    return cold_data, cold_resources, warmup_data, measure_data, _summarize_phase(warm_monitor, measure_data)


# ---------------------------------------------------------------------------
# Trial Aggregation & Scenario Runners
# ---------------------------------------------------------------------------

_PHASE_SUMMARY_METRICS: list[tuple[str, Callable[[dict[str, Any], dict[str, Any]], float]]] = [
    ("push_mib_per_sec", lambda m, _r: float(m["pushMiBPerSec"])),
    ("fetch_mib_per_sec", lambda m, _r: float(m["fetchMiBPerSec"])),
    ("end_to_end_mib_per_sec", lambda m, _r: float(m["endToEndMiBPerSec"])),
    ("commit_seconds", lambda m, _r: float(m["commitSeconds"])),
    ("p50_ms", lambda m, _r: float(m.get("pushLatency", {}).get("overall", {}).get("p50_ms", 0.0))),
    ("p95_ms", lambda m, _r: float(m.get("pushLatency", {}).get("overall", {}).get("p95_ms", 0.0))),
    ("p99_ms", lambda m, _r: float(m.get("pushLatency", {}).get("overall", {}).get("p99_ms", 0.0))),
    ("p99_9_ms", lambda m, _r: float(m.get("pushLatency", {}).get("overall", {}).get("p99_9_ms", 0.0))),
    ("idle_rss_mib", lambda _m, r: float(r["idle_rss_mib"])),
    ("steady_median_rss_mib", lambda _m, r: float(r["steady_median_rss_mib"])),
    ("peak_rss_mib", lambda _m, r: float(r["peak_rss_mib"])),
    ("peak_phys_footprint_mib", lambda _m, r: float(r["peak_phys_footprint_mib"])),
    ("cpu_total_s", lambda _m, r: float(r["cpu_total_s"])),
    ("cpu_s_per_gib_wire", lambda _m, r: float(r["cpu_s_per_gib_wire"] or 0.0)),
    ("push_cpu_s_per_gib", lambda _m, r: float(r.get("by_phase", {}).get("push", {}).get("cpu_s_per_gib") or 0.0)),
    ("fetch_cpu_s_per_gib", lambda _m, r: float(r.get("by_phase", {}).get("fetch", {}).get("cpu_s_per_gib") or 0.0)),
]


def _summarize_phase_trials(
    trials: list[dict[str, Any]],
    measured_key: str,
    resources_key: str,
) -> dict[str, Any]:
    return {
        name: summary_stats([extract(t[measured_key], t[resources_key]) for t in trials])
        for name, extract in _PHASE_SUMMARY_METRICS
    }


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
                    kind, f"{kind}-{i}", master_port, runtime_cp, rust_bin, run_dir,
                    extra_props=base_worker_props, rust_tokio_threads=rust_tokio_threads,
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
    replicated: bool = False,
    assert_zero_disk: bool = False,
) -> dict[str, Any]:
    """Runs an interleaved multi-trial scenario for either single-worker (jvm vs rust)
    or 2-worker replicated topologies (jvm_to_jvm, rust_to_rust, mixed_interop).
    """
    print(f"\n=== {title} ({trials} interleaved trial{'s' if trials != 1 else ''}) ===", flush=True)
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

    for trial_idx in range(trials):
        order = even_order if trial_idx % 2 == 0 else odd_order
        for topo_name in order:
            specs = topo_specs[topo_name]
            run_dir = scen_dir / f"{topo_name}-t{trial_idx}"
            run_dir.mkdir(parents=True, exist_ok=True)
            master_proc, master_port, control_port = start_master(runtime_cp, storage_types, run_dir)
            prewarm_workers: list[dict[str, Any]] = []
            workers: list[dict[str, Any]] = []
            reg_times: dict[str, float] = {}
            try:
                prewarm_dir = run_dir / "prewarm"
                prewarm_dir.mkdir(parents=True, exist_ok=True)
                for idx in range(len(specs)):
                    prewarm_workers.append(
                        spawn_worker(
                            "rust", f"prewarm-{idx + 1}", master_port, runtime_cp, rust_bin,
                            prewarm_dir, extra_props=worker_props, rust_tokio_threads=rust_tokio_threads,
                        )
                    )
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
                        workers.append(
                            spawn_worker(
                                kind, label, master_port, runtime_cp, rust_bin, run_dir,
                                extra_props=worker_props, rust_tokio_threads=rust_tokio_threads,
                            )
                        )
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

                cfg = {
                    **client_template,
                    "masterPort": master_port,
                    "replicate": replicated,
                    "storageTypes": storage_types,
                    "appId": f"bench-{name}-{topo_name}-t{trial_idx}",
                    "clientWarmup": dict(client_template["warmup"]),
                    "workerLabels": {},
                }
                cold_measured, cold_resources, warmup, measured, resources = run_client_session(
                    runtime_cp, cfg, run_dir, f"{name}-{topo_name}-t{trial_idx}",
                    on_client_warmup_done=_swap_to_cold_targets,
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
                    disk_by_worker: dict[str, dict[str, int]] = {}
                    min_expected = int(measured["bytesPushed"]) // max(1, int(measured.get("iterations", 1)))
                    for w in workers:
                        b, f = directory_size_bytes(w["storage_dir"])
                        disk_by_worker[w["label"]] = {"bytes": b, "files": f}
                        if b < min_expected:
                            raise RuntimeError(
                                f"Replication storage verification failed on {topo_name}/{w['label']}: "
                                f"disk_bytes={b} < expected_per_iter={min_expected}"
                            )
                    if topo_name == "mixed_interop":
                        by_target = measured.get("pushLatency", {}).get("by_target", {})
                        if (
                            "jvm_primary_to_rust_replica" not in by_target
                            or "rust_primary_to_jvm_replica" not in by_target
                        ):
                            raise RuntimeError(
                                f"Mixed interop did not exercise both directions! by_target={list(by_target.keys())}"
                            )
                    record.update({
                        "register_ms": reg_times,
                        "disk_by_worker": disk_by_worker,
                        "replica_disk_verified": True,
                    })
                else:
                    disk_bytes, disk_files = directory_size_bytes(workers[0]["storage_dir"])
                    if assert_zero_disk and disk_bytes > 0:
                        raise RuntimeError(
                            f"Scenario {name} ({topo_name} trial {trial_idx + 1}) spilled {disk_bytes} bytes "
                            f"({disk_files} files) to disk despite MEMORY tier assertion"
                        )
                    record.update({
                        "register_ms": next(iter(reg_times.values())),
                        "post_run_disk_bytes": disk_bytes,
                        "post_run_disk_files": disk_files,
                    })

                per_topo_trials[topo_name].append(record)
                lat = measured.get("pushLatency", {}).get("overall", {})
                by_p = resources.get("by_phase", {})
                push_cpu = by_p.get("push", {}).get("cpu_s_per_gib")
                fetch_cpu = by_p.get("fetch", {}).get("cpu_s_per_gib")
                cold_str = ""
                if cold_measured is not None:
                    clat = cold_measured.get("pushLatency", {}).get("overall", {})
                    cold_str = (
                        f" | cold: push={cold_measured['pushMiBPerSec']:6.1f} "
                        f"fetch={cold_measured['fetchMiBPerSec']:6.1f} "
                        f"p99={clat.get('p99_ms', 0.0):5.2f}ms"
                    )
                tail_status = "replicaDisk=OK" if replicated else f"integrity={'OK' if measured['integrityVerified'] else 'FAIL'}"
                print(
                    f"  t{trial_idx + 1}/{trials} [{topo_name:{13 if replicated else 4}s}] warm: "
                    f"push={measured['pushMiBPerSec']:7.1f} MiB/s | fetch={measured['fetchMiBPerSec']:7.1f} MiB/s | "
                    f"p99={lat.get('p99_ms', 0.0):5.2f} ms | peakRSS={resources['peak_rss_mib']:6.1f} MiB | "
                    f"CPU={resources['cpu_total_s']:5.2f}s (push={push_cpu} fetch={fetch_cpu} s/GiB)"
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
                for w in (*prewarm_workers, *workers):
                    stop_worker(w)
                stop_master(master_proc, control_port)
                shutil.rmtree(run_dir, ignore_errors=True)

    out: dict[str, Any] = {
        "trials": trials,
        "rust_tokio_threads": rust_tokio_threads,
        "workload": {
            "mode": client_template["mode"],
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
        "celeborn_worker_rs_binary": str(rust_bin),
        "celeborn_jvm_source": str(celeborn_source),
        "celeborn_jvm_git_sha": cmd_out(["git", "-C", str(celeborn_source), "rev-parse", "HEAD"]),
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
    return f"{med:.{decimals}f}" if stats.get("count", 1) <= 1 else f"{med:.{decimals}f} (IQR {stats['iqr']:.{decimals}f})"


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
        "- **Methodology Notes:** Both workers share identical `worker.properties`, 2 GiB direct/off-heap memory budgets (`-Xms512m -Xmx2g -XX:MaxDirectMemorySize=2g` + pooled Netty on JVM; `CELEBORN_WORKER_OFFHEAP_MEMORY=2g` on Rust), WARN-level logging, pre-warmed client isolation before the Cold pass, explicit C2-JIT warmup passes excluded from timing, per-phase worker CPU accounting (`push` vs `fetch`), fresh temp storage dirs per trial, and 100% per-record CRC32 + exact-once BitSet verification. Note: single-host disk fetches primarily hit the warm OS page cache unless dataset size exceeds host RAM or caches are dropped.",
        "",
    ]

    if "cold_start" in b:
        cs = b["cold_start"]
        jm, rm = cs["jvm"]["startup_ms"], cs["rust"]["startup_ms"]
        jr, rr = cs["jvm"]["idle_rss_mib"], cs["rust"]["idle_rss_mib"]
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
        jcs, rcs = sc["jvm"].get("cold_summary"), sc["rust"].get("cold_summary")
        vol_mib = jm["bytesPushed"] / (1024.0 * 1024.0)
        tokio_lbl = sc.get("rust_tokio_threads") or "auto"
        lines += [
            f"## {heading}",
            "",
            f"Trials: `{sc.get('trials', 1)}` (alternating order), `TOKIO_WORKER_THREADS={tokio_lbl}`, "
            f"warm logical payload: `{vol_mib:.1f} MiB` pushed + `{vol_mib:.1f} MiB` fetched (`{vol_mib * 2:.1f} MiB` wire), "
            f"records verified: `{jm['recordsVerified']:,}` (JVM) / `{rm['recordsVerified']:,}` (Rust).",
            "",
            "| Metric | JVM Cold | Rust Cold | Rust vs JVM (Cold) | JVM Warm | Rust Warm | Rust vs JVM (Warm) |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
        if jcs is not None and rcs is not None:
            lines += [
                f"| Push Throughput (MiB/s) | {fmt_med_iqr(jcs['push_mib_per_sec'])} | {fmt_med_iqr(rcs['push_mib_per_sec'])} | {fmt_ratio(rcs['push_mib_per_sec']['median'], jcs['push_mib_per_sec']['median'])} | {fmt_med_iqr(js['push_mib_per_sec'])} | {fmt_med_iqr(rs['push_mib_per_sec'])} | {fmt_ratio(rs['push_mib_per_sec']['median'], js['push_mib_per_sec']['median'])} |",
                f"| Fetch Throughput (MiB/s) | {fmt_med_iqr(jcs['fetch_mib_per_sec'])} | {fmt_med_iqr(rcs['fetch_mib_per_sec'])} | {fmt_ratio(rcs['fetch_mib_per_sec']['median'], jcs['fetch_mib_per_sec']['median'])} | {fmt_med_iqr(js['fetch_mib_per_sec'])} | {fmt_med_iqr(rs['fetch_mib_per_sec'])} | {fmt_ratio(rs['fetch_mib_per_sec']['median'], js['fetch_mib_per_sec']['median'])} |",
                f"| End-to-End Wire (MiB/s) | {fmt_med_iqr(jcs['end_to_end_mib_per_sec'])} | {fmt_med_iqr(rcs['end_to_end_mib_per_sec'])} | {fmt_ratio(rcs['end_to_end_mib_per_sec']['median'], jcs['end_to_end_mib_per_sec']['median'])} | {fmt_med_iqr(js['end_to_end_mib_per_sec'])} | {fmt_med_iqr(rs['end_to_end_mib_per_sec'])} | {fmt_ratio(rs['end_to_end_mib_per_sec']['median'], js['end_to_end_mib_per_sec']['median'])} |",
                f"| Commit Time (s) | {jcs['commit_seconds']['median']:.3f} | {rcs['commit_seconds']['median']:.3f} | - | {js['commit_seconds']['median']:.3f} | {rs['commit_seconds']['median']:.3f} | - |",
                f"| Push Latency p50 / p95 / p99 (ms) | {jcs['p50_ms']['median']:.2f} / {jcs['p95_ms']['median']:.2f} / {jcs['p99_ms']['median']:.2f} | {rcs['p50_ms']['median']:.2f} / {rcs['p95_ms']['median']:.2f} / {rcs['p99_ms']['median']:.2f} | - | {js['p50_ms']['median']:.2f} / {js['p95_ms']['median']:.2f} / {js['p99_ms']['median']:.2f} | {rs['p50_ms']['median']:.2f} / {rs['p95_ms']['median']:.2f} / {rs['p99_ms']['median']:.2f} | - |",
                f"| Push Phase CPU (CPU-s/GiB) | {jcs['push_cpu_s_per_gib']['median']:.3f} | {rcs['push_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(jcs['push_cpu_s_per_gib']['median'], rcs['push_cpu_s_per_gib']['median'])} less | {js['push_cpu_s_per_gib']['median']:.3f} | {rs['push_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(js['push_cpu_s_per_gib']['median'], rs['push_cpu_s_per_gib']['median'])} less |",
                f"| Fetch Phase CPU (CPU-s/GiB) | {jcs['fetch_cpu_s_per_gib']['median']:.3f} | {rcs['fetch_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(jcs['fetch_cpu_s_per_gib']['median'], rcs['fetch_cpu_s_per_gib']['median'])} less | {js['fetch_cpu_s_per_gib']['median']:.3f} | {rs['fetch_cpu_s_per_gib']['median']:.3f} | {fmt_ratio(js['fetch_cpu_s_per_gib']['median'], rs['fetch_cpu_s_per_gib']['median'])} less |",
                f"| Total CPU Efficiency (CPU-s/GiB wire) | {jcs['cpu_s_per_gib_wire']['median']:.3f} | {rcs['cpu_s_per_gib_wire']['median']:.3f} | {fmt_ratio(jcs['cpu_s_per_gib_wire']['median'], rcs['cpu_s_per_gib_wire']['median'])} less | {js['cpu_s_per_gib_wire']['median']:.3f} | {rs['cpu_s_per_gib_wire']['median']:.3f} | {fmt_ratio(js['cpu_s_per_gib_wire']['median'], rs['cpu_s_per_gib_wire']['median'])} less |",
                f"| Peak RSS (MiB) | {fmt_med_iqr(jcs['peak_rss_mib'])} | {fmt_med_iqr(rcs['peak_rss_mib'])} | {fmt_ratio(jcs['peak_rss_mib']['median'], rcs['peak_rss_mib']['median'])} lower | {fmt_med_iqr(js['peak_rss_mib'])} | {fmt_med_iqr(rs['peak_rss_mib'])} | {fmt_ratio(js['peak_rss_mib']['median'], rs['peak_rss_mib']['median'])} lower |",
                f"| Peak Phys Footprint (MiB) | {jcs['peak_phys_footprint_mib']['median']:.1f} | {rcs['peak_phys_footprint_mib']['median']:.1f} | {fmt_ratio(jcs['peak_phys_footprint_mib']['median'], rcs['peak_phys_footprint_mib']['median'])} lower | {js['peak_phys_footprint_mib']['median']:.1f} | {rs['peak_phys_footprint_mib']['median']:.1f} | {fmt_ratio(js['peak_phys_footprint_mib']['median'], rs['peak_phys_footprint_mib']['median'])} lower |",
                "",
                f"- **Warm Steady-State Details:** Idle RSS `{js['idle_rss_mib']['median']:.1f}` vs `{rs['idle_rss_mib']['median']:.1f} MiB` | "
                f"Median RSS `{js['steady_median_rss_mib']['median']:.1f}` vs `{rs['steady_median_rss_mib']['median']:.1f} MiB` | "
                f"Worker CPU `{js['cpu_total_s']['median']:.3f}s` (`{jr['cpu_user_s']:.2f}u+{jr['cpu_sys_s']:.2f}s`) vs "
                f"`{rs['cpu_total_s']['median']:.3f}s` (`{rr['cpu_user_s']:.2f}u+{rr['cpu_sys_s']:.2f}s`) | "
                f"Client CRC fill/verify `{jm.get('clientFillCpuSeconds', 0.0):.2f}s/{jm.get('clientVerifyCpuSeconds', 0.0):.2f}s` (JVM) vs "
                f"`{rm.get('clientFillCpuSeconds', 0.0):.2f}s/{rm.get('clientVerifyCpuSeconds', 0.0):.2f}s` (Rust) | "
                f"Integrity `{'PASS' if jm['integrityVerified'] and rm['integrityVerified'] else 'FAIL'}`",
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
        for topo in ("jvm_to_jvm", "rust_to_rust", "mixed_interop"):
            if topo not in rep:
                continue
            t = rep[topo]
            status = "PASS" if t["replica_disk_verified"] and t["measured"]["integrityVerified"] else "FAIL"
            for phase_label, stats_key in (("cold", "cold_summary"), ("warm", "summary")):
                s = t.get(stats_key)
                if s is None:
                    continue
                lines.append(
                    f"| `{topo}` | {phase_label} | {fmt_med_iqr(s['push_mib_per_sec'])} | {fmt_med_iqr(s['fetch_mib_per_sec'])} | "
                    f"{s['p50_ms']['median']:.2f} | {s['p95_ms']['median']:.2f} | {s['p99_ms']['median']:.2f} | {s['p99_9_ms']['median']:.2f} | "
                    f"{s['peak_rss_mib']['median']:.1f} | {s['push_cpu_s_per_gib']['median']:.3f} | {s['fetch_cpu_s_per_gib']['median']:.3f} | {status} |"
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
    replicate: bool = False,
    push_api: str | None = None,
    push_buffer_max_size: str | None = None,
) -> dict[str, Any]:
    shared = {"numPartitions": partitions, "numMappers": mappers, "numReducers": reducers}
    if push_api is not None:
        shared["pushApi"] = push_api
    cfg: dict[str, Any] = {
        "mode": "reduce",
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
                io_mode, max_in_flight=32, conns=2, io_threads=2, partitions=2, mappers=2, reducers=2,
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
            "reduce_merged": _reduce_cfg(
                io_mode, max_in_flight=64, conns=4, io_threads=4, partitions=8, mappers=4, reducers=4,
                push_api="merge", push_buffer_max_size="64K",
                cold={"recordsPerMapperPerPartition": 32, "recordSize": 8192, "iterations": 1},
                warmup={"recordsPerMapperPerPartition": 16, "recordSize": 8192, "iterations": 1},
                measure={"recordsPerMapperPerPartition": 32, "recordSize": 8192, "iterations": 1},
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
        }

    # Full suite: cold (unwarmed) pass + 12k-24.5k RPC C2 warmup + steady-state pass.
    # reduce_memory total volume: cold (64 MiB) + 16 KiB warmup (256 MiB, 16,384 RPCs) + measure (320 MiB)
    # = 640 MiB < 716 MiB (0.35 * 2 GiB), keeping 0 disk spill under the 120s heartbeat timeout.
    return {
        "cold_start_runs": 7,
        "default_trials": 3,
        "reduce_memory": _reduce_cfg(
            io_mode, max_in_flight=64, conns=4, io_threads=4, partitions=8, mappers=8, reducers=8,
            cold={"recordsPerMapperPerPartition": 16, "recordSize": 65536, "iterations": 1},
            warmup={"recordsPerMapperPerPartition": 64, "recordSize": 16384, "iterations": 4},
            measure={"recordsPerMapperPerPartition": 16, "recordSize": 65536, "iterations": 5},
        ),
        "reduce_disk": _reduce_cfg(
            io_mode, max_in_flight=64, conns=4, io_threads=4, partitions=16, mappers=8, reducers=8,
            cold={"recordsPerMapperPerPartition": 64, "recordSize": 65536, "iterations": 1},
            warmup={"recordsPerMapperPerPartition": 64, "recordSize": 65536, "iterations": 2},
            measure={"recordsPerMapperPerPartition": 128, "recordSize": 65536, "iterations": 3},
        ),
        "reduce_merged": _reduce_cfg(
            io_mode, max_in_flight=64, conns=4, io_threads=4, partitions=16, mappers=8, reducers=8,
            push_api="merge", push_buffer_max_size="64K",
            cold={"recordsPerMapperPerPartition": 256, "recordSize": 8192, "iterations": 1},
            warmup={"recordsPerMapperPerPartition": 256, "recordSize": 8192, "iterations": 3},
            measure={"recordsPerMapperPerPartition": 512, "recordSize": 8192, "iterations": 3},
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
    }


SCENARIO_SPECS: list[dict[str, Any]] = [
    {
        "name": "reduce_memory",
        "title": "[2/6] Single-Worker Reduce Shuffle (In-Memory Tier: MEMORY,HDD)",
        "storage_types": "MEMORY,HDD",
        "extra_props": {
            "celeborn.storage.availableTypes": "MEMORY,HDD",
            "celeborn.worker.storage.createFilePolicy": "MEMORY,HDD",
            "celeborn.worker.storage.evictFilePolicy": "MEMORY,HDD",
            "celeborn.worker.memoryFileStorage.maxFileSize": "64m",
            "celeborn.worker.directMemoryRatioForMemoryFileStorage": "0.35",
        },
        "assert_zero_disk": True,
    },
    {
        "name": "reduce_disk",
        "title": "[3/6] Single-Worker Reduce Shuffle (pushData, Local Disk + Warm Page-Cache Fetch)",
        "storage_types": "HDD",
        "extra_props": {"celeborn.storage.availableTypes": "HDD"},
    },
    {
        "name": "reduce_merged",
        "title": "[4/6] Single-Worker Reduce Shuffle (mergeData / PushMergedData, Local Disk)",
        "storage_types": "HDD",
        "extra_props": {"celeborn.storage.availableTypes": "HDD"},
    },
    {
        "name": "map_partition",
        "title": "[5/6] Single-Worker Map Partition (Push + Commit + Credit-Stream Fetch)",
        "storage_types": "HDD",
        "extra_props": {
            "celeborn.storage.availableTypes": "HDD",
            "celeborn.worker.memory.readBuffer.size": "32k",
        },
    },
    {
        "name": "replicated_push",
        "title": "[6/6] Replicated Push Throughput & Tail Latency (2 Workers)",
        "storage_types": "HDD",
        "extra_props": {"celeborn.client.push.replicate.enabled": "true"},
        "replicated": True,
    },
]


def main() -> int:
    all_scenarios = ["cold_start", *(s["name"] for s in SCENARIO_SPECS)]
    parser = argparse.ArgumentParser(
        description="Apples-to-apples performance benchmarks for celeborn-worker-rs vs Celeborn 0.7.0 JVM Worker"
    )
    parser.add_argument("--smoke", action="store_true", help="Run fast small-volume end-to-end verification")
    parser.add_argument("--scenarios", nargs="+", choices=all_scenarios, default=all_scenarios)
    parser.add_argument("--trials", type=int, default=None, help="Interleaved trials per scenario (default: 3 full, 1 smoke)")
    parser.add_argument(
        "--tokio-threads", type=str, default="match",
        help="Rust TOKIO_WORKER_THREADS policy: 'match' (4 single / 8 replicated), 'auto' (all CPUs), or explicit int",
    )
    parser.add_argument(
        "--jvm-io-mode", type=str, choices=["NIO", "EPOLL"], default=default_jvm_io_mode(),
        help="Netty I/O transport mode for JVM worker/client (default: EPOLL on Linux, NIO on macOS)",
    )
    parser.add_argument("--disable-metrics", action="store_true", help="Disable celeborn.metrics.enabled on both workers")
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
        raise RuntimeError(f"Celeborn source commit mismatch: expected {PINNED_CELEBORN_COMMIT}, got {actual_commit}")

    base_worker_props = {
        **SHARED_WORKER_TUNING,
        **({"celeborn.metrics.enabled": "false"} if args.disable_metrics else {}),
        **{f"celeborn.{mod}.io.mode": args.jvm_io_mode for mod in ("data", "push", "fetch", "replicate", "rpc")},
    }

    cfgs = build_workload_configs(args.smoke, args.jvm_io_mode)
    trials = args.trials if args.trials is not None else int(cfgs["default_trials"])
    if trials < 1:
        raise ValueError("--trials must be >= 1")

    single_tokio_threads = resolve_tokio_threads(args.tokio_threads, replicated=False)
    repl_tokio_threads = resolve_tokio_threads(args.tokio_threads, replicated=True)

    runtime_cp = compile_bench_jvm(args.celeborn_source, force=args.rebuild_jvm)
    env_info = collect_environment(
        args.celeborn_source, args.rust_bin, base_worker_props, args.tokio_threads, args.jvm_io_mode, trials
    )

    ts = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    mode_tag = "smoke" if args.smoke else "full"
    out_dir = args.out_dir or (SCRIPT_DIR / "results" / f"{ts}-{mode_tag}")
    out_dir.mkdir(parents=True, exist_ok=True)

    tmp_root = Path(tempfile.mkdtemp(prefix="celeborn-bench-"))
    _TEMP_DIRS.append(tmp_root)

    print(f"Benchmark mode : {mode_tag.upper()} (trials={trials})", flush=True)
    print(
        f"Parity config  : tokio_threads={args.tokio_threads} (single={single_tokio_threads}, repl={repl_tokio_threads}), "
        f"jvm_io_mode={args.jvm_io_mode}, metrics={base_worker_props['celeborn.metrics.enabled']}",
        flush=True,
    )
    print(f"Rust binary    : {args.rust_bin}", flush=True)
    print(f"JVM baseline   : Apache Celeborn 0.7.0 ({actual_commit[:12]})", flush=True)
    print(f"Output dir     : {out_dir}", flush=True)

    benchmarks: dict[str, Any] = {}
    selected = set(args.scenarios)

    if "cold_start" in selected:
        benchmarks["cold_start"] = run_cold_start_benchmark(
            runtime_cp, args.rust_bin, cfgs["cold_start_runs"], tmp_root, base_worker_props, single_tokio_threads
        )

    for spec in SCENARIO_SPECS:
        name = spec["name"]
        if name not in selected:
            continue
        is_repl = bool(spec.get("replicated", False))
        benchmarks[name] = run_scenario(
            name=name,
            title=spec["title"],
            runtime_cp=runtime_cp,
            rust_bin=args.rust_bin,
            tmp_root=tmp_root,
            storage_types=spec["storage_types"],
            worker_props={**base_worker_props, **spec["extra_props"]},
            client_template=cfgs[name],
            trials=trials,
            rust_tokio_threads=repl_tokio_threads if is_repl else single_tokio_threads,
            replicated=is_repl,
            assert_zero_disk=bool(spec.get("assert_zero_disk", False)),
        )

    report = {"schema_version": 2, "smoke": args.smoke, "environment": env_info, "benchmarks": benchmarks}
    json_path = out_dir / "results.json"
    md_path = out_dir / "report.md"
    json_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(render_markdown(report), encoding="utf-8")

    print(f"\nWrote JSON results : {json_path}", flush=True)
    print(f"Wrote Markdown     : {md_path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
