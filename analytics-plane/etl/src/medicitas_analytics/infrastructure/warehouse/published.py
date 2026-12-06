"""The warehouse as published now, read by name through the Hive Metastore (decisions D04.5, D05.2).

Whatever the catalog points at is, by construction, a complete and validated publication (or the
empty ``pub=initial`` directory before the first one). The builds start from it: dimensions are
rebuilt on top of it and the fact index (key, month, applied version) is read from it with column
pruning. Each job is a new Spark application, so no stale file listing is cached.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from medicitas_analytics.domain.warehouse import WAREHOUSE_SCHEMAS


class CatalogPublishedWarehouse:
    def __init__(self, spark: SparkSession, database: str) -> None:
        self._spark = spark
        self._database = database

    def table(self, name: str) -> DataFrame:
        if name not in WAREHOUSE_SCHEMAS:
            raise ValueError(f"unknown warehouse table {name!r}")
        frame = self._spark.table(f"{self._database}.{name}")
        return frame.select(*WAREHOUSE_SCHEMAS[name].fieldNames())

    def is_empty(self, name: str) -> bool:
        return self.table(name).isEmpty()
