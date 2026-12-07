"""Declared conditions of a measurement: what the measuring container sees of the hardware (D11.2)."""

from __future__ import annotations

import os
import platform
from pathlib import Path
from typing import Any

MEMORY_VARIABLES = ("SPARK_DRIVER_MEMORY", "SPARK_LOCAL_CORES", "SPARK_THRIFT_DRIVER_MEMORY", "AIRFLOW_PARALLELISM")


def _first_line(path: str, prefix: str) -> str | None:
    file = Path(path)
    if not file.exists():
        return None
    for line in file.read_text(encoding="utf-8", errors="replace").splitlines():
        if line.startswith(prefix):
            return line.split(":", 1)[1].strip()
    return None


def _cgroup_value(name: str) -> str | None:
    file = Path("/sys/fs/cgroup") / name
    return file.read_text(encoding="utf-8").strip() if file.exists() else None


def describe() -> dict[str, Any]:
    return {
        "cpu_model": _first_line("/proc/cpuinfo", "model name"),
        "logical_cpus_visible": os.cpu_count(),
        "memory_total_visible": _first_line("/proc/meminfo", "MemTotal"),
        "container_memory_limit": _cgroup_value("memory.max"),
        "container_cpu_limit": _cgroup_value("cpu.max"),
        "kernel": platform.release(),
        "python": platform.python_version(),
        "profile_variables": {name: os.environ.get(name) for name in MEMORY_VARIABLES},
    }
