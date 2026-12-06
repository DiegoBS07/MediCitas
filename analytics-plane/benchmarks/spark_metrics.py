"""Stage and scan metrics of one query from the Spark monitoring REST API (decision D11.2).

The API is served by the UI of the measuring application, enabled only inside the container for the
benchmark sessions (no port is published, D09.4): ``/api/v1/applications/<id>/stages`` (input bytes,
records, tasks, executor time) and ``/api/v1/applications/<id>/sql`` (metrics of the scan node:
files, partitions and bytes read).
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass
from typing import Any

import requests

_SIZE_UNITS = {"B": 1, "KiB": 1024, "MiB": 1024**2, "GiB": 1024**3, "TiB": 1024**4}
_DURATION_UNITS = {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000}
_NUMBER = r"(\d[\d,]*(?:\.\d+)?)"
SCAN_METRICS = {
    "number of files read": "files_read",
    "number of partitions read": "partitions_read",
    "size of files read": "bytes_read",
    "number of output rows": "rows_output",
    "metadata time": "metadata_time_ms",
    "scan time": "scan_time_ms",
}


def parse_metric_value(raw: str) -> float | None:
    """A SQL metric as a number: counts (``1,234``), sizes (``12.5 MiB``) and durations (``1.2 s``).
    Task-level metrics are shown as ``total (min, med, max ...)`` with the total on the next line."""
    lines = [line.strip() for line in raw.strip().splitlines() if line.strip()]
    if not lines:
        return None
    text = lines[1] if lines[0].startswith("total") and len(lines) > 1 else lines[0]
    match = re.match(_NUMBER + r"\s*([A-Za-z]+)?", text)
    if match is None:
        return None
    number = float(match.group(1).replace(",", ""))
    unit = match.group(2)
    if unit is None:
        return number
    if unit in _SIZE_UNITS:
        return number * _SIZE_UNITS[unit]
    if unit in _DURATION_UNITS:
        return number * _DURATION_UNITS[unit]
    return number


@dataclass(frozen=True)
class QueryMetrics:
    stages: list[dict[str, Any]]
    scan: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        totals = {key: sum(stage[key] for stage in self.stages)
                  for key in ("input_bytes", "input_records", "tasks", "executor_run_time_ms")}
        return {"stage_totals": totals, "stages": self.stages, "scan": self.scan}


def summarize_stages(stages: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{"stage_id": stage["stageId"], "name": stage.get("name", ""), "status": stage.get("status"),
             "tasks": stage.get("numCompleteTasks", 0), "input_bytes": stage.get("inputBytes", 0),
             "input_records": stage.get("inputRecords", 0), "executor_run_time_ms": stage.get("executorRunTime", 0),
             "shuffle_write_bytes": stage.get("shuffleWriteBytes", 0)}
            for stage in sorted(stages, key=lambda item: item["stageId"]) if stage.get("status") == "COMPLETE"]


def scan_metrics(executions: list[dict[str, Any]]) -> dict[str, Any]:
    """Metrics of the scan node(s) of the last execution that read a table."""
    for execution in reversed(executions):
        scans = [node for node in execution.get("nodes", []) if node.get("nodeName", "").startswith("Scan")]
        if not scans:
            continue
        result: dict[str, Any] = {"nodes": [node["nodeName"] for node in scans], "raw": {}}
        for node in scans:
            for metric in node.get("metrics", []):
                key = SCAN_METRICS.get(metric.get("name", ""))
                if key is None:
                    continue
                result["raw"][key] = metric.get("value")
                value = parse_metric_value(str(metric.get("value", "")))
                if value is not None:
                    result[key] = result.get(key, 0) + value
        return result
    return {"nodes": [], "raw": {}}


class SparkRestClient:
    def __init__(self, ui_url: str, application_id: str, timeout: float = 10) -> None:
        self._base = f"{ui_url.rstrip('/')}/api/v1/applications/{application_id}"
        self._timeout = timeout

    def _get(self, path: str, **params: Any) -> Any:
        response = requests.get(f"{self._base}{path}", params=params, timeout=self._timeout)
        response.raise_for_status()
        return response.json()

    def query_metrics(self, settle_seconds: float = 10) -> QueryMetrics:
        """Metrics once the listener has recorded the finished execution (the bus is asynchronous)."""
        deadline = time.monotonic() + settle_seconds
        while True:
            executions = self._get("/sql", details="true", planDescription="false")
            done = executions and all(item.get("status") == "COMPLETED" for item in executions)
            if done or time.monotonic() > deadline:
                break
            time.sleep(0.5)
        return QueryMetrics(stages=summarize_stages(self._get("/stages")), scan=scan_metrics(executions))
