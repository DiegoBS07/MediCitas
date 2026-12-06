"""R11 ``STALE_VERSION`` records in ``quarantine_records`` (rule R11 of contract C9; decision D03.3).

R11 is decided by the fact build (it needs the published ``applied_version``), after the staging
already wrote the batch's quarantine partition. The stale rows of a batch therefore live in one
extra file with a fixed name inside that partition (``r11-stale-version.parquet``): every fact build
replaces it as a whole (written aside on the same volume, then an atomic ``rename``), so a retry
never duplicates rows, and re-staging the batch, which rewrites the partition, removes it until the
next fact build. The catalog needs no change: the file is inside a registered partition.
"""

from __future__ import annotations

import os
import shutil

from pyspark.sql import DataFrame, SparkSession

from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.domain.batches import BatchId
from medicitas_analytics.domain.schemas import QUARANTINE_TABLE

PART_PATTERN = "part-*.parquet"


class QuarantineStaleRecords:
    def __init__(self, spark: SparkSession, lake: LakePaths, staging_database: str) -> None:
        self._spark = spark
        self._lake = lake
        self._table = f"{staging_database}.{QUARANTINE_TABLE}"

    def replace(self, batch_id: str, rows: DataFrame) -> int:
        """Replaces the R11 rows of ``batch_id`` (``rows`` in the quarantine column order, without
        ``batch_id``); no rows → the file is removed. Returns the rows written."""
        BatchId.parse(batch_id)  # only well-formed ids reach a path
        target = self._lake.quarantine_stale_file(batch_id)
        count = rows.count()
        if count == 0:
            target.unlink(missing_ok=True)
        else:
            scratch = self._lake.quarantine_scratch(batch_id)
            shutil.rmtree(scratch, ignore_errors=True)
            rows.coalesce(1).write.mode("overwrite").parquet(str(scratch))
            (part,) = scratch.glob(PART_PATTERN)
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(part, target)
            shutil.rmtree(scratch, ignore_errors=True)
        self._spark.sql(f"REFRESH TABLE {self._table}")
        return count
