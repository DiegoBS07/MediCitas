"""Checks of the fact rows a publication stages (steps 6.4 and 7.1; E2-7, E2-8).

The catalog does not enforce constraints (E2-7), so before a partition is considered staged:

- required columns are present (keys, status, partition, applied version, lineage);
- ``(tenant_id, appointment_id)`` is unique: an appointment is never two facts (E2-8);
- every foreign key exists in its dimension — the special members ``-1``/``-2`` are rows of the
  dimensions, so they need no exception — and ``status_code`` is an in-scope status.

The dimensions passed in are the ones the publication will make visible (staged or, for the static
ones, already published). Each failed check is one ``FactViolation`` with examples.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from medicitas_analytics.domain.errors import DataError
from medicitas_analytics.domain.warehouse import (
    DIM_APPOINTMENT_STATUS,
    DIM_CLINIC,
    DIM_DATE,
    DIM_PROFESSIONAL,
    DIM_SERVICE,
    DIMENSION_KEYS,
    FACT_PARTITION_COLUMN,
)

EXAMPLES = 3
REQUIRED_COLUMNS = ("appointment_key", "tenant_id", "appointment_id", "clinic_key", "service_key",
                    "professional_key", "created_date_key", "scheduled_date_key", "cancelled_date_key",
                    "outcome_date_key", "status_code", "created_at_utc", "scheduled_start_utc",
                    "applied_version", "source_batch_id", FACT_PARTITION_COLUMN)
# Fact column → dimension it references.
FOREIGN_KEYS: dict[str, str] = {
    "clinic_key": DIM_CLINIC,
    "service_key": DIM_SERVICE,
    "professional_key": DIM_PROFESSIONAL,
    "created_date_key": DIM_DATE,
    "scheduled_date_key": DIM_DATE,
    "cancelled_date_key": DIM_DATE,
    "outcome_date_key": DIM_DATE,
    "status_code": DIM_APPOINTMENT_STATUS,
}


@dataclass(frozen=True)
class FactViolation:
    check: str
    rows: int
    examples: tuple[str, ...]

    def __str__(self) -> str:
        return f"{self.check} ({self.rows} rows, e.g. {', '.join(self.examples)})"


class FactValidationError(DataError):
    def __init__(self, violations: list[FactViolation]) -> None:
        super().__init__("invalid fact rows: " + "; ".join(str(violation) for violation in violations))
        self.violations = violations


def _violation(check: str, offending: DataFrame) -> FactViolation | None:
    rows = offending.count()
    if rows == 0:
        return None
    examples = tuple(row[0] for row in offending.select(F.concat_ws("/", "tenant_id", "appointment_id"))
                     .limit(EXAMPLES).collect())
    return FactViolation(check, rows, examples)


def _null_checks(rows: DataFrame) -> list[FactViolation | None]:
    """One aggregation counts the NULLs of every required column; examples only for the failing ones."""
    nulls = rows.select(*(F.sum(F.col(column).isNull().cast("int")).alias(column) for column in REQUIRED_COLUMNS)).first()
    return [_violation(f"{column} is null", rows.where(F.col(column).isNull()))
            for column in REQUIRED_COLUMNS if nulls is not None and (nulls[column] or 0) > 0]


def fact_violations(rows: DataFrame, dimensions: Mapping[str, DataFrame]) -> list[FactViolation]:
    """``rows`` should be persisted by the caller: every check is a Spark job over it."""
    checks = _null_checks(rows)
    duplicated = rows.groupBy("tenant_id", "appointment_id").count().where(F.col("count") > 1)
    checks.append(_violation("(tenant_id, appointment_id) is not unique", duplicated))
    for column, table in FOREIGN_KEYS.items():
        keys = dimensions[table].select(F.col(DIMENSION_KEYS[table]).alias(column)).distinct()
        orphans = rows.where(F.col(column).isNotNull()).join(F.broadcast(keys), column, "left_anti")
        checks.append(_violation(f"{column} has no row in {table}", orphans))
    return [violation for violation in checks if violation is not None]


def validate_facts(rows: DataFrame, dimensions: Mapping[str, DataFrame]) -> None:
    violations = fact_violations(rows, dimensions)
    if violations:
        raise FactValidationError(violations)
