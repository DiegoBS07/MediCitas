"""Settings, variants and the query of the partition-pruning experiment (decisions D11.1, D11.2)."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, timedelta
from enum import Enum
from pathlib import Path

from medicitas_analytics.config import ExecutionSpace
from medicitas_analytics.domain.warehouse import FACT_APPOINTMENT
from medicitas_analytics.generators.performance import PerformanceProfile

SPACE = ExecutionSpace.PERF
WAREHOUSE = SPACE.warehouse_database
PARTITIONED_TABLE = f"{WAREHOUSE}.{FACT_APPOINTMENT}"
UNPARTITIONED_TABLE = f"{WAREHOUSE}.bench_{FACT_APPOINTMENT}_unpartitioned"
QUERY_FILE = Path(__file__).with_name("sql") / "indicators_by_clinic.sql"
DEFAULT_OUTPUT = Path("/opt/medicitas/metrics/results/olap-partition-pruning.json")
DEFAULT_RUNS = 5
_MONTH = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


class Variant(str, Enum):
    """``initial`` and ``optimized`` are the comparison of D11.1. ``diagnostic`` reads the partitioned
    table with the date-key filter of the versioned indicator queries (``scheduled_date``), to show
    whether a predicate that does not name the partition column is pruned."""

    INITIAL = "initial"
    OPTIMIZED = "optimized"
    DIAGNOSTIC = "diagnostic"

    @property
    def table(self) -> str:
        return UNPARTITIONED_TABLE if self is Variant.INITIAL else PARTITIONED_TABLE

    @property
    def description(self) -> str:
        return {
            Variant.INITIAL: "copia no particionada del hecho, filtro por scheduled_month",
            Variant.OPTIMIZED: "hecho particionado por scheduled_month, filtro por la columna de partición",
            Variant.DIAGNOSTIC: "hecho particionado, filtro por scheduled_date_key (como sql/indicators)",
        }[self]


@dataclass(frozen=True)
class Period:
    """Months of scheduled care, both included (``YYYY-MM``)."""

    first: str
    last: str

    def __post_init__(self) -> None:
        for value in (self.first, self.last):
            if not _MONTH.match(value):
                raise ValueError(f"period month {value!r} is not YYYY-MM")
        if self.first > self.last:
            raise ValueError(f"period {self.first}..{self.last} is reversed")

    @classmethod
    def middle_month(cls, profile: PerformanceProfile) -> Period:
        """The month in the middle of the generated creation window (a full month of data)."""
        index = profile.start.month - 1 + profile.months // 2
        month = f"{profile.start.year + index // 12:04d}-{index % 12 + 1:02d}"
        return cls(month, month)

    @property
    def first_date_key(self) -> int:
        return int(self.first.replace("-", "")) * 100 + 1

    @property
    def last_date_key(self) -> int:
        year, month = (int(part) for part in self.last.split("-"))
        last_day = date(year + month // 12, month % 12 + 1, 1) - timedelta(days=1)
        return int(last_day.strftime("%Y%m%d"))

    def predicate(self, variant: Variant) -> str:
        if variant is Variant.DIAGNOSTIC:
            return f"scheduled_date_key BETWEEN {self.first_date_key} AND {self.last_date_key}"
        return f"scheduled_month BETWEEN '{self.first}' AND '{self.last}'"


@dataclass(frozen=True)
class ExperimentSettings:
    profile: PerformanceProfile
    period: Period
    runs: int = DEFAULT_RUNS
    output: Path = DEFAULT_OUTPUT
    variants: tuple[Variant, ...] = field(default=tuple(Variant))

    def __post_init__(self) -> None:
        if self.runs < 3:
            raise ValueError("E2-12 asks for at least three runs per variant (--runs >= 3)")


def render_query(variant: Variant, period: Period) -> str:
    """The query of one variant: only the table and the period predicate change (validated values)."""
    template = QUERY_FILE.read_text(encoding="utf-8")
    body = "\n".join(line for line in template.splitlines() if not line.lstrip().startswith("--"))
    return body.replace(":table", variant.table).replace(":predicate", period.predicate(variant)).strip()


def run_schedule(variants: tuple[Variant, ...], runs: int) -> list[tuple[int, Variant]]:
    """Run 0 of every variant first (cold), then ``runs`` warm rounds whose variant order rotates by
    one each round, so no variant always runs first or right after the same one."""
    schedule = [(0, variant) for variant in variants]
    for number in range(1, runs + 1):
        shift = (number - 1) % len(variants)
        rotated = variants[shift:] + variants[:shift]
        schedule.extend((number, variant) for variant in rotated)
    return schedule
