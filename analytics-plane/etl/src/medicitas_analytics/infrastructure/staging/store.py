"""Writes the batch partitions of the ``medicitas_stage`` tables (steps 5.3, 5.5 and 5.6; contract C6).

Each batch owns one directory per table, ``staging/<table>/batch_id=<id>/`` (quarantine:
``quarantine/batch_id=<id>/``, contract C2). Writing a batch replaces exactly that directory
(``overwrite`` on the partition path, never on the table), and the partition is registered with
``ALTER TABLE … ADD IF NOT EXISTS PARTITION … LOCATION``: staging the same batch again rewrites the
same files at the same location and leaves every other batch untouched (idempotent, step 5.6).
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.domain.batches import BatchId
from medicitas_analytics.domain.schemas import PARTITION_COLUMN, QUARANTINE_TABLE

# Staging partitions are small (one batch): one file each keeps the lake free of tiny files.
FILES_PER_PARTITION = 1


class StagingStore:
    def __init__(self, spark: SparkSession, lake: LakePaths, database: str) -> None:
        self._spark = spark
        self._lake = lake
        self._database = database

    def location(self, table: str, batch_id: str) -> Path:
        if table == QUARANTINE_TABLE:
            return self._lake.quarantine_partition(batch_id)
        return self._lake.staging_partition(table, batch_id)

    def replace_partition(self, table: str, batch_id: str, rows: DataFrame) -> Path:
        """Writes ``rows`` (without ``batch_id``) as the batch's partition of ``table``."""
        BatchId.parse(batch_id)  # only well-formed ids reach a path or a SQL literal
        location = self.location(table, batch_id)
        rows.coalesce(FILES_PER_PARTITION).write.mode("overwrite").parquet(str(location))
        self._spark.sql(
            f"ALTER TABLE {self._database}.{table} ADD IF NOT EXISTS "
            f"PARTITION ({PARTITION_COLUMN} = '{batch_id}') LOCATION '{location}'"
        )
        return location
