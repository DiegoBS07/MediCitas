"""Pure helpers of the experiment: plan reading, result checksum and summary statistics (D11.2)."""

from __future__ import annotations

import hashlib
import json
import re
import statistics
from collections.abc import Iterable, Sequence
from decimal import Decimal
from typing import Any

CHECKSUM_DECIMALS = 6
_PLAN_FIELD = re.compile(r"^(PartitionFilters|PushedFilters|Location|ReadSchema|DataFilters)\s*:\s*(.*)$")


def plan_scan_fields(plan: str) -> dict[str, list[str]]:
    """The scan attributes of an ``EXPLAIN FORMATTED`` plan, per attribute, in plan order."""
    fields: dict[str, list[str]] = {}
    for line in plan.splitlines():
        match = _PLAN_FIELD.match(line.strip())
        if match:
            fields.setdefault(match.group(1), []).append(match.group(2).strip())
    return fields


def prunes_partitions(plan: str) -> bool:
    """True when some scan of the plan filters partitions (non-empty ``PartitionFilters``)."""
    return any(value not in ("", "[]") for value in plan_scan_fields(plan).get("PartitionFilters", []))


def _canonical(value: Any) -> Any:
    if isinstance(value, (float, Decimal)):
        return round(float(value), CHECKSUM_DECIMALS)
    return value


def result_checksum(rows: Iterable[Sequence[Any]]) -> str:
    """SHA-256 of the rows in order, rates rounded to 6 decimals (sums of doubles may differ in the
    last bits with the read order; the results are compared, not the bit patterns)."""
    canonical = [[_canonical(value) for value in row] for row in rows]
    return hashlib.sha256(json.dumps(canonical, separators=(",", ":"), default=str).encode()).hexdigest()


def summarize(values: Sequence[float]) -> dict[str, float | int]:
    """Count, median, mean, sample standard deviation, coefficient of variation, minimum and maximum."""
    if not values:
        return {"n": 0}
    mean = statistics.fmean(values)
    stdev = statistics.stdev(values) if len(values) > 1 else 0.0
    return {"n": len(values), "median": statistics.median(values), "mean": mean, "stdev": stdev,
            "cv": stdev / mean if mean else 0.0, "min": min(values), "max": max(values)}


def speedup(baseline: float, improved: float) -> float | None:
    return baseline / improved if improved else None
