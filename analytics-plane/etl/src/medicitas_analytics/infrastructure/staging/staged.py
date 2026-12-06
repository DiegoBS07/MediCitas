"""Reads the staged rows of given batches from ``medicitas_stage`` (Etapa 6 input; contract C6).

Partition pruning on ``batch_id``: only the publication's batches are listed and read. The rows keep
their ``batch_id`` (the builds order the batches and record each fact's source batch).
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.domain.schemas import PARTITION_COLUMN, STAGING_SCHEMAS, STAGING_TABLES
from medicitas_analytics.domain.sources import Source


class CatalogStagedTables:
    def __init__(self, spark: SparkSession, staging_database: str) -> None:
        self._spark = spark
        self._database = staging_database

    def read(self, source: Source, batch_ids: Sequence[str]) -> DataFrame:
        if not batch_ids:
            raise ValueError("at least one batch is required")
        table = self._spark.table(f"{self._database}.{STAGING_TABLES[source]}")
        return (table.where(F.col(PARTITION_COLUMN).isin(*batch_ids))
                .select(*STAGING_SCHEMAS[source].fieldNames(), PARTITION_COLUMN))
