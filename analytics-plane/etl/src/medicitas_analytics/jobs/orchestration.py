"""Orchestration rules of the ``medicitas_olap_pipeline`` DAG that do not need Airflow (Etapa 8;
decisions D06.2–D06.7, precision P1). The DAG file only wires these into tasks, so they are unit
tested on their own.

- ``PIPELINE_PARAMS``: the run parameters with their JSON Schema (validated by Airflow's UI and API).
- ``PipelineParams.parse``: the cross-field rules JSON Schema cannot express (reprocess scope, test
  spaces only for fixtures and fault points, period order).
- ``months_between``: the scheduled months of a reprocess period.
- ``job_command``: the command line of a job, as the DAG runs it (``spark-submit`` for the Spark
  jobs, ``python -m`` for the others).
- ``task_failure``: how a job's exit code becomes a task outcome (retry or fail at once).
"""

from __future__ import annotations

import importlib
import re
import shlex
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

DAG_ID = "medicitas_olap_pipeline"
MODES: tuple[str, ...] = ("incremental", "initial", "reprocess", "fixture")
SPACES: tuple[str, ...] = ("main", "test", "perf")
FAULT_POINTS: tuple[str, ...] = ("extract.after_n_rows", "extract.before_rename", "stage.after_write",
                                 "publish.after_k_swaps", "publish.before_unlock")
_MONTH = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
_FAULT = re.compile(r"^(%s)(:[1-9]\d*)?$" % "|".join(re.escape(point) for point in FAULT_POINTS))

# JSON Schema of each DAG parameter (``airflow.sdk.Param(**schema)``).
PIPELINE_PARAMS: dict[str, dict[str, Any]] = {
    "mode": {"default": "incremental", "type": "string", "enum": list(MODES),
             "description": "incremental (por defecto), initial (carga histórica), reprocess (reconstruir "
                            "un periodo o lotes sin extraer) o fixture (lotes preparados; solo test/perf)"},
    "env": {"default": "main", "type": "string", "enum": list(SPACES),
            "description": "Espacio de ejecución (C1): main alimenta Superset; test/perf solo para pruebas"},
    "batch_ids": {"default": [], "type": "array", "items": {"type": "string"},
                  "description": "reprocess: lotes ya aplicados cuyas citas se reconstruyen (en lugar del periodo)"},
    "period_from": {"default": None, "type": ["null", "string"], "pattern": _MONTH.pattern,
                    "description": "reprocess: primer mes de atención programada (YYYY-MM)"},
    "period_to": {"default": None, "type": ["null", "string"], "pattern": _MONTH.pattern,
                  "description": "reprocess: último mes de atención programada (YYYY-MM)"},
    "fixture_path": {"default": None, "type": ["null", "string"],
                     "description": "fixture: carpeta con un subdirectorio por lote (solo test/perf)"},
    "fault_point": {"default": None, "type": ["null", "string"], "pattern": _FAULT.pattern,
                    "description": "Inyección de fallas (C12), solo test/perf; se aplica en el primer intento"},
}


class ParameterError(ValueError):
    """The run parameters are inconsistent: the run must not start."""


def months_between(first: str, last: str) -> list[str]:
    """``YYYY-MM`` months from ``first`` to ``last``, both included."""
    for month in (first, last):
        if not _MONTH.match(month or ""):
            raise ParameterError(f"invalid month {month!r} (expected YYYY-MM)")
    year, month = map(int, first.split("-"))
    end = tuple(map(int, last.split("-")))
    if (year, month) > end:
        raise ParameterError(f"period_from {first} is after period_to {last}")
    months = []
    while (year, month) <= end:
        months.append(f"{year:04d}-{month:02d}")
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return months


@dataclass(frozen=True)
class PipelineParams:
    mode: str = "incremental"
    env: str = "main"
    batch_ids: tuple[str, ...] = ()
    period_from: str | None = None
    period_to: str | None = None
    fixture_path: str | None = None
    fault_point: str | None = None
    rebuild_months: tuple[str, ...] = field(default=(), compare=False)

    @classmethod
    def parse(cls, raw: Mapping[str, Any]) -> PipelineParams:
        mode, env = raw.get("mode") or "incremental", raw.get("env") or "main"
        if mode not in MODES:
            raise ParameterError(f"unknown mode {mode!r}")
        if env not in SPACES:
            raise ParameterError(f"unknown execution space {env!r}")
        fault_point = raw.get("fault_point") or None
        if fault_point is not None:
            if env == "main":
                raise ParameterError("fault_point is only allowed in the test and perf spaces")
            if not _FAULT.match(fault_point):
                raise ParameterError(f"unknown fault point {fault_point!r}")
        fixture_path = raw.get("fixture_path") or None
        if mode == "fixture" and (env == "main" or not fixture_path):
            raise ParameterError("mode fixture needs fixture_path and a test or perf space")
        batch_ids = tuple(raw.get("batch_ids") or ())
        period_from, period_to = raw.get("period_from") or None, raw.get("period_to") or None
        months: tuple[str, ...] = ()
        if mode == "reprocess":
            has_period = period_from is not None or period_to is not None
            if has_period == bool(batch_ids):
                raise ParameterError("mode reprocess needs either period_from/period_to or batch_ids")
            if has_period:
                if period_from is None or period_to is None:
                    raise ParameterError("mode reprocess needs both period_from and period_to")
                months = tuple(months_between(period_from, period_to))
        return cls(mode, env, batch_ids, period_from, period_to, fixture_path, fault_point, months)

    def fault_for(self, prefix: str) -> str | None:
        """The fault point if it belongs to the jobs of ``prefix`` (``extract``, ``stage``, ``publish``)."""
        return self.fault_point if self.fault_point and self.fault_point.startswith(f"{prefix}.") else None


class TaskFailure(str, Enum):
    RETRY = "retry"   # exit 1: transient, the DAG retries with backoff
    FAIL = "fail"     # exit 2/3: configuration or data error, retrying cannot help


def task_failure(exit_code: int) -> TaskFailure | None:
    """None for success; whether a failed job should be retried."""
    if exit_code == 0:
        return None
    return TaskFailure.FAIL if exit_code in (2, 3) else TaskFailure.RETRY


SPARK_JOBS = frozenset({"stage_batch", "build_dimensions", "build_facts", "validate_publication"})


def _is_template(arg: str) -> bool:
    return "{{" in arg or "{%" in arg


def job_command(job: str, args: Sequence[str]) -> str:
    """Shell command of ``medicitas_analytics.jobs.<job>``: Spark jobs through ``spark-submit`` in local
    mode with the memory profile of the environment (D03.8, D07.8), the rest with ``python -m``.
    Literal arguments are shell-quoted; Jinja templates are inserted as they are and must quote what
    they render with the ``shell`` filter (an empty rendering then adds no argument)."""
    module = f"medicitas_analytics.jobs.{job}"
    quoted = " ".join(arg if _is_template(arg) else shlex.quote(arg) for arg in args)
    if job in SPARK_JOBS:
        path = importlib.import_module(module).__file__
        return ('spark-submit --master "local[${SPARK_LOCAL_CORES:-2}]" --driver-memory "${SPARK_DRIVER_MEMORY:-1g}" '
                f"{shlex.quote(path)} {quoted}").strip()
    return f"python -m {module} {quoted}".strip()
