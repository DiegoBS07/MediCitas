"""Inferred and unknown members shared by the dimension builders (decision D04.8).

- Inferred: a fact references a business key the dimension does not have yet. The row gets the
  definitive hash key and ``"Pendiente"`` attributes; when the real record arrives the next
  reconstruction overwrites its attributes and keeps the key, so no fact has to be rewritten.
- Unknown (``-2``): target of a reference that cannot be resolved at all, so a fact never points at a
  key the dimension lacks (inner joins in the exposed views would otherwise drop it).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from medicitas_analytics.application.frames import conform
from medicitas_analytics.domain.warehouse import UNKNOWN_KEY


def missing_keys(referenced: DataFrame, dimension: DataFrame, keys: Sequence[str]) -> DataFrame:
    """Distinct business keys of ``referenced`` that ``dimension`` does not contain."""
    return referenced.select(*keys).where(F.col(keys[0]).isNotNull()).distinct().join(
        dimension.select(*keys), list(keys), "left_anti")


def unknown_member(spark: SparkSession, schema: StructType, key_column: str,
                   labels: Mapping[str, object]) -> DataFrame:
    """The ``-2`` row of a dimension: its key, the given labels, NULL everywhere else."""
    values = {field.name: None for field in schema.fields}
    values.update(labels)
    values[key_column] = UNKNOWN_KEY
    return conform(spark.createDataFrame([tuple(values[name] for name in schema.fieldNames())], schema), schema)


def without_special_members(dimension: DataFrame, key_column: str) -> DataFrame:
    """The regular rows (special members are re-added by every build)."""
    return dimension.where(F.col(key_column) != UNKNOWN_KEY)
