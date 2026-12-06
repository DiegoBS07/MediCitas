"""Reads one source of a raw batch with its explicit schema (step 5.3; decisions D03.1, D03.4).

The part files are passed to Spark by name, so neither the manifest nor the ``batch_id=``
directory name (which Spark would otherwise infer as a column) becomes part of the records.
``PERMISSIVE`` keeps a malformed line as a row with ``_corrupt_record`` set (rule R01) instead of
dropping it or failing the job.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.domain.schemas import CORRUPT_RECORD_COLUMN, RAW_SCHEMAS
from medicitas_analytics.domain.sources import Source

RAW_PART_PATTERN = "part-*.jsonl.gz"
RAW_READ_OPTIONS = {
    "mode": "PERMISSIVE",
    "columnNameOfCorruptRecord": CORRUPT_RECORD_COLUMN,
    "encoding": "UTF-8",
}


class RawBatchReader:
    def __init__(self, spark: SparkSession, lake: LakePaths) -> None:
        self._spark = spark
        self._lake = lake

    def read(self, source: Source, batch_id: str) -> DataFrame:
        directory = self._lake.raw_batch(source.value, batch_id)
        parts = sorted(str(path) for path in directory.glob(RAW_PART_PATTERN))
        if not parts:
            raise FileNotFoundError(f"no {RAW_PART_PATTERN} files in {directory}")
        return self._spark.read.options(**RAW_READ_OPTIONS).schema(RAW_SCHEMAS[source]).json(parts)
