"""Validation of the dimensions before they are published (step 6.3; decisions D04.3, D04.6).

The catalog enforces no constraint (E2-7), so the ETL checks, with Spark aggregations:

- every dimension: surrogate key present and unique;
- hash dimensions: no collision (one business key per surrogate key) and ``tenant_id`` present on
  every regular row;
- ``dim_professional``: per business key exactly one current version; every interval non-empty
  (``valid_from_utc < valid_to_utc``); intervals contiguous and without overlap, i.e. ordered by
  ``valid_from_utc`` the first starts at 0001-01-01, each one starts where the previous one ends,
  and the last one is the current one and ends at 9999-12-31.

Special members (``-2``) are excluded from the business-key checks. Each failed check is one
``DimensionViolation`` with the number of offending rows and a few examples.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from medicitas_analytics.domain.errors import DataError
from medicitas_analytics.domain.warehouse import (
    DIM_PROFESSIONAL,
    DIMENSION_BUSINESS_KEYS,
    DIMENSION_KEYS,
    UNKNOWN_KEY,
    valid_from_origin,
    valid_to_open,
)

EXAMPLES = 3


@dataclass(frozen=True)
class DimensionViolation:
    table: str
    check: str
    rows: int
    examples: tuple[str, ...]

    def __str__(self) -> str:
        return f"{self.table}: {self.check} ({self.rows} rows, e.g. {', '.join(self.examples)})"


class DimensionValidationError(DataError):
    def __init__(self, violations: list[DimensionViolation]) -> None:
        super().__init__("invalid dimensions: " + "; ".join(str(violation) for violation in violations))
        self.violations = violations


def _violation(table: str, check: str, offending: DataFrame, describe: Column) -> DimensionViolation | None:
    rows = offending.count()
    if rows == 0:
        return None
    examples = tuple(row[0] for row in offending.select(describe.cast("string")).limit(EXAMPLES).collect())
    return DimensionViolation(table, check, rows, examples)


def _key_checks(table: str, dimension: DataFrame) -> list[DimensionViolation | None]:
    key = DIMENSION_KEYS[table]
    duplicated = dimension.groupBy(key).count().where(F.col("count") > 1)
    checks = [
        _violation(table, f"{key} is null", dimension.where(F.col(key).isNull()), F.lit("null")),
        _violation(table, f"{key} is not unique", duplicated, F.col(key)),
    ]
    business_key = DIMENSION_BUSINESS_KEYS.get(table)
    if business_key:
        regular = dimension.where(F.col(key) != UNKNOWN_KEY)
        collisions = (regular.groupBy(key).agg(F.countDistinct(F.struct(*business_key)).alias("keys"))
                      .where(F.col("keys") > 1))
        checks += [
            _violation(table, "hash collision (one key, several business keys)", collisions, F.col(key)),
            _violation(table, "tenant_id is null", regular.where(F.col("tenant_id").isNull()), F.col(key)),
        ]
    return checks


def _scd2_checks(dimension: DataFrame) -> list[DimensionViolation | None]:
    table, business = DIM_PROFESSIONAL, ("tenant_id", "professional_id")
    versions = dimension.where(F.col("professional_key") != UNKNOWN_KEY)
    describe = F.concat_ws("/", *business)
    ordered = Window.partitionBy(*business).orderBy("valid_from_utc")
    sequenced = versions.select(
        *business, "valid_from_utc", "valid_to_utc", "is_current",
        F.lag("valid_to_utc").over(ordered).alias("previous_to"),
        F.row_number().over(ordered).alias("position"),
        F.count(F.lit(1)).over(Window.partitionBy(*business)).alias("versions"),
    )
    current_counts = versions.groupBy(*business).agg(F.sum(F.col("is_current").cast("int")).alias("current"))
    first, last = F.col("position") == 1, F.col("position") == F.col("versions")
    return [
        _violation(table, "not exactly one current version", current_counts.where(F.col("current") != 1), describe),
        _violation(table, "empty or undefined validity interval",
                   versions.where(~F.coalesce(F.col("valid_from_utc") < F.col("valid_to_utc"), F.lit(False))),
                   describe),
        _violation(table, "first version does not start at 0001-01-01",
                   sequenced.where(first & ~F.col("valid_from_utc").eqNullSafe(valid_from_origin())), describe),
        _violation(table, "intervals overlap or leave a gap",
                   sequenced.where(~first & ~F.col("valid_from_utc").eqNullSafe(F.col("previous_to"))), describe),
        _violation(table, "last version is not the open current one",
                   sequenced.where(last & ~(F.coalesce(F.col("is_current"), F.lit(False))
                                            & F.col("valid_to_utc").eqNullSafe(valid_to_open()))), describe),
    ]


def dimension_violations(dimensions: Mapping[str, DataFrame]) -> list[DimensionViolation]:
    checks: list[DimensionViolation | None] = []
    for table, dimension in dimensions.items():
        checks += _key_checks(table, dimension)
        if table == DIM_PROFESSIONAL:
            checks += _scd2_checks(dimension)
    return [violation for violation in checks if violation is not None]


def validate_dimensions(dimensions: Mapping[str, DataFrame]) -> None:
    """Raises ``DimensionValidationError`` with every violation found."""
    violations = dimension_violations(dimensions)
    if violations:
        raise DimensionValidationError(violations)
