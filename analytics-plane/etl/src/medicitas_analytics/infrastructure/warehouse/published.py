"""The warehouse as published now, read by name through the Hive Metastore (decisions D04.5, D05.2).

Whatever the catalog points at is, by construction, a complete and validated publication (or the
empty ``pub=initial`` directory before the first one). The builds start from it: dimensions are
rebuilt on top of it and the fact index (key, month, applied version) is read from it with column
pruning; the validation compares the new publication with it. Each job is a new Spark
application, so no stale file listing is cached.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.config.spaces import ExecutionSpace
from medicitas_analytics.domain.warehouse import GATE_TABLE, META_SCHEMAS, WAREHOUSE_SCHEMAS

PUBLISHED_SCHEMAS = {**WAREHOUSE_SCHEMAS, **META_SCHEMAS}


class CatalogPublishedWarehouse:
    def __init__(self, spark: SparkSession, space: ExecutionSpace) -> None:
        self._spark = spark
        self._space = space

    def _qualified(self, name: str) -> str:
        database = self._space.meta_database if name in META_SCHEMAS or name == GATE_TABLE \
            else self._space.warehouse_database
        return f"{database}.{name}"

    def table(self, name: str) -> DataFrame:
        if name not in PUBLISHED_SCHEMAS:
            raise ValueError(f"unknown warehouse table {name!r}")
        return self._spark.table(self._qualified(name)).select(*PUBLISHED_SCHEMAS[name].fieldNames())

    def is_empty(self, name: str) -> bool:
        return self.table(name).isEmpty()

    def gate_states(self) -> list[str]:
        """Every row of the publication gate (exactly one is expected, D05.3)."""
        return [row[0] for row in self._spark.table(self._qualified(GATE_TABLE)).select(F.col("state")).collect()]
