"""The initial variant (step 11.2; decision D11.1): a non-partitioned copy of the published fact of the
``perf`` space, with the same rows and the same number of Parquet files.

The copy is rebuilt on every run of the experiment from the published fact, so both variants always
hold the same data, which a fingerprint of every row checks. ``repartition(n)`` spreads the rows of
every month over all ``n`` files: the copy has no layout a filter could skip (no partition directories
and no month-sorted row groups), the situation the partitioning of D04.4 avoids.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from benchmarks.config import PARTITIONED_TABLE, UNPARTITIONED_TABLE


def _fingerprint(frame: DataFrame) -> dict[str, Any]:
    """Row count and the sum of a 64-bit hash of every row (all columns, fixed order)."""
    columns = sorted(frame.columns)
    row_hash = F.xxhash64(*(F.col(name) for name in columns)).cast("decimal(38,0)")
    row = frame.agg(F.count(F.lit(1)).alias("rows"), F.sum(row_hash).alias("hash_sum")).collect()[0]
    return {"rows": int(row["rows"]), "hash_sum": str(row["hash_sum"])}


def _local_path(uri: str) -> Path:
    return Path(unquote(urlparse(uri).path))


def _volume(paths: list[Path]) -> dict[str, int]:
    return {"files": len(paths), "bytes": sum(path.stat().st_size for path in paths)}


def build_unpartitioned_copy(spark: SparkSession, location: Path) -> dict[str, Any]:
    source = spark.table(PARTITIONED_TABLE)
    source_files = sorted({_local_path(row[0]) for row in source.select(F.input_file_name()).distinct().collect()})
    partitions = spark.sql(f"SHOW PARTITIONS {PARTITIONED_TABLE}").count()

    spark.sql(f"DROP TABLE IF EXISTS {UNPARTITIONED_TABLE}")  # external: dropping keeps no data behind
    source.repartition(len(source_files)).write.mode("overwrite").parquet(str(location))
    spark.sql(f"CREATE TABLE {UNPARTITIONED_TABLE} USING PARQUET LOCATION '{location}'")
    copy = spark.table(UNPARTITIONED_TABLE)

    source_print, copy_print = _fingerprint(source), _fingerprint(copy)
    return {
        "partitioned": {"table": PARTITIONED_TABLE, "partitions": partitions, **_volume(source_files),
                        **source_print},
        "unpartitioned": {"table": UNPARTITIONED_TABLE, "location": str(location),
                          **_volume(sorted(location.glob("part-*.parquet"))), **copy_print},
        "same_rows": source_print == copy_print,
    }
