"""The published meta tables (decision D06.6; contract C7): ``load_status`` and ``pipeline_runs``.

They are built by the validation, before the publication is VALIDATED, so a roll forward after a
crash always has every directory it swaps in complete. Both are published with the data (same
gate, same journal), which is how Superset shows "última carga completada" from the warehouse and
never from PostgreSQL.

- ``load_status``: one row per real clinic of the publication (``tenant_id`` lets each clinic's RLS
  rule apply), with the publication, the batches it applied and ``completed_at_utc``: the instant the
  publication was validated, i.e. when its content was final.
- ``pipeline_runs``: the previous history plus one row per run that built this publication
  (``tenant_id`` NULL = the whole run, for the administrators' dashboard), from ``run_metrics``.
  Its status is COMPLETED: these rows only become visible if the publication completes.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.application.frames import conform, utc_timestamp
from medicitas_analytics.domain.publications import PublicationStatus, RunSummary
from medicitas_analytics.domain.warehouse import LOAD_STATUS_SCHEMA, PIPELINE_RUNS_SCHEMA, UNKNOWN_KEY


def build_load_status(clinics: DataFrame, publication_id: str, completed_at: datetime,
                      batch_ids: Sequence[str]) -> DataFrame:
    regular = clinics.where((F.col("clinic_key") != UNKNOWN_KEY) & ~F.col("is_inferred")
                            & F.col("tenant_id").isNotNull())
    return conform(regular.select(
        "tenant_id", "clinic_name",
        F.lit(publication_id).alias("publication_id"),
        utc_timestamp(completed_at).alias("completed_at_utc"),
        F.array(*(F.lit(batch_id) for batch_id in batch_ids)).alias("batch_ids"),
    ), LOAD_STATUS_SCHEMA)


def build_pipeline_runs(spark: SparkSession, previous: DataFrame, runs: Sequence[RunSummary],
                        publication_id: str, finished_at: datetime) -> DataFrame:
    new_rows = spark.createDataFrame(
        [(run.run_id, publication_id, None, run.rows_read, run.rows_valid, run.rows_rejected, run.rows_applied,
          PublicationStatus.COMPLETED.value, finished_at) for run in runs],
        PIPELINE_RUNS_SCHEMA,
    )
    history = previous.where(F.col("publication_id").isNull() | (F.col("publication_id") != publication_id))
    return conform(history, PIPELINE_RUNS_SCHEMA).unionByName(conform(new_rows, PIPELINE_RUNS_SCHEMA))
