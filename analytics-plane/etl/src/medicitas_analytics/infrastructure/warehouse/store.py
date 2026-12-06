"""Lake adapter of the publication staging area (step 6.4; decision D05.2; contract C2).

Every publication writes new, immutable directories and never touches a published one:

- dimensions: ``warehouse/<table>/pub=<publication_id>/`` (one file; they are small);
- meta tables (Etapa 7): ``meta/<table>/pub=<publication_id>/``;
- fact: ``warehouse/fact_appointment/scheduled_month=M/pub=<publication_id>/`` (one file per month:
  the rows are repartitioned by month, so the file count stays bounded).

Writing again for the same publication (a retried task) first removes that publication's own
directories, so the result never mixes two attempts. They are not referenced by the metastore until
Etapa 7 swaps them in, so removing or rewriting them is never visible.
"""

from __future__ import annotations

import shutil
from collections.abc import Mapping, Sequence
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.domain.publications import PublicationId, fact_partition_spec
from medicitas_analytics.domain.warehouse import (
    FACT_APPOINTMENT,
    FACT_DATA_SCHEMA,
    FACT_PARTITION_COLUMN,
    META_SCHEMAS,
    WAREHOUSE_SCHEMAS,
)

PUBLICATION_COLUMN = "pub"
TABLE_SCHEMAS = {**WAREHOUSE_SCHEMAS, **META_SCHEMAS}
FILES_PER_DIMENSION = 1


class LakePublicationStore:
    def __init__(self, spark: SparkSession, lake: LakePaths) -> None:
        self._spark = spark
        self._lake = lake

    # -- non-partitioned tables -----------------------------------------------------------------------
    def table_location(self, table: str, publication_id: str) -> Path:
        PublicationId.parse(publication_id)
        if table in META_SCHEMAS:
            return self._lake.meta_publication_location(table, publication_id)
        return self._lake.publication_location(table, publication_id)

    def write_table(self, table: str, publication_id: str, rows: DataFrame) -> str:
        location = self.table_location(table, publication_id)
        rows.coalesce(FILES_PER_DIMENSION).write.mode("overwrite").parquet(str(location))
        return str(location)

    def read_table(self, table: str, publication_id: str) -> DataFrame:
        location = str(self.table_location(table, publication_id))
        return self._spark.read.schema(TABLE_SCHEMAS[table]).parquet(location)

    # -- fact partitions --------------------------------------------------------------------------------
    def partition_location(self, month: str, publication_id: str) -> Path:
        PublicationId.parse(publication_id)
        return self._lake.partition_publication_location(FACT_APPOINTMENT, fact_partition_spec(month), publication_id)

    def write_fact_partitions(self, publication_id: str, rows: DataFrame, months: Sequence[str]) -> Mapping[str, str]:
        """Writes the complete content of every affected month in one Spark job. ``partitionBy``
        produces exactly the ``scheduled_month=M/pub=<id>/`` layout under the table root, and the
        data files hold neither partition column (the catalog supplies ``scheduled_month``)."""
        self.discard_fact_partitions(publication_id)
        locations = {month: self.partition_location(month, publication_id) for month in months}
        if months:
            root = self._lake.warehouse_table(FACT_APPOINTMENT)
            (rows.withColumn(PUBLICATION_COLUMN, F.lit(publication_id))
             .repartition(F.col(FACT_PARTITION_COLUMN))
             .write.mode("append").partitionBy(FACT_PARTITION_COLUMN, PUBLICATION_COLUMN)
             .parquet(str(root)))
        for location in locations.values():
            # A month left without rows still gets its (empty) directory: Etapa 7 swaps it in.
            location.mkdir(parents=True, exist_ok=True)
        return {month: str(location) for month, location in locations.items()}

    def read_fact_partitions(self, publication_id: str, months: Sequence[str]) -> DataFrame:
        """The rows written for ``months``, with ``scheduled_month`` added from each directory."""
        frames = [self._spark.read.schema(FACT_DATA_SCHEMA).parquet(str(self.partition_location(month, publication_id)))
                  .withColumn(FACT_PARTITION_COLUMN, F.lit(month)) for month in months]
        if not frames:
            raise ValueError("at least one month is required")
        result = frames[0]
        for frame in frames[1:]:
            result = result.unionByName(frame)
        return result

    def discard_fact_partitions(self, publication_id: str) -> None:
        """Removes every ``scheduled_month=*/pub=<id>/`` of this (unpublished) publication."""
        PublicationId.parse(publication_id)
        root = self._lake.warehouse_table(FACT_APPOINTMENT)
        for directory in root.glob(f"{FACT_PARTITION_COLUMN}=*/{PUBLICATION_COLUMN}={publication_id}"):
            shutil.rmtree(directory)
