"""``run_metrics`` of the control database (contract C5, decision D06.6).

One row per pipeline run (``run_id``). Each task writes its own columns: the staging task the
reading/classification counters and its duration (Etapa 5); later tasks add theirs, and
``record_run_metrics`` sets the final status (Etapa 8). Writing the same task again for the same
run replaces its counters, so a retried task never counts twice.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from medicitas_analytics.config.settings import PostgresConnection
from medicitas_analytics.domain.publications import RunSummary
from medicitas_analytics.domain.facts import FactCounts
from medicitas_analytics.domain.reconciliation import StageCounts

APPLICATION_NAME = "medicitas-analytics-metrics"
STAGE_TASK = "stage_batch"
DIMENSIONS_TASK = "build_dimensions"
FACTS_TASK = "build_facts"
# Prepared for publication, nothing visible yet (the staging and build tasks of Etapas 5–6).
STAGED_RUN_STATUS = "STAGED"


@dataclass(frozen=True)
class StageRunMetrics:
    run_id: str
    dag_run_id: str | None
    mode: str
    batch_ids: Sequence[str]
    counts: StageCounts
    duration_seconds: float


@dataclass(frozen=True)
class DimensionRunMetrics:
    run_id: str
    dag_run_id: str | None
    mode: str
    batch_ids: Sequence[str]
    publication_id: str
    # Inferred members still present in the staged dimensions (D04.8: an alert when they persist).
    inferred_members: int
    duration_seconds: float


@dataclass(frozen=True)
class FactRunMetrics:
    run_id: str
    dag_run_id: str | None
    mode: str
    batch_ids: Sequence[str]
    publication_id: str
    counts: FactCounts
    duration_seconds: float


class RunMetricsRepository:
    def __init__(self, connection: PostgresConnection, schema: str) -> None:
        self._connection = connection
        self._schema = schema

    def _connect(self) -> psycopg.Connection:
        return psycopg.connect(**self._connection.connect_kwargs(application_name=APPLICATION_NAME, connect_timeout=10))

    def record_staging(self, metrics: StageRunMetrics) -> None:
        counts = metrics.counts
        with self._connect() as conn:
            conn.execute(
                sql.SQL(
                    "INSERT INTO {table} AS m (run_id, dag_run_id, mode, batch_ids, rows_read, rows_valid, "
                    "rows_rejected, rows_deferred, rows_out_of_scope, rows_duplicate, rejected_by_reason, "
                    "task_durations, status) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) "
                    "ON CONFLICT (run_id) DO UPDATE SET "
                    "dag_run_id = COALESCE(EXCLUDED.dag_run_id, m.dag_run_id), mode = EXCLUDED.mode, "
                    "batch_ids = EXCLUDED.batch_ids, rows_read = EXCLUDED.rows_read, "
                    "rows_valid = EXCLUDED.rows_valid, rows_rejected = EXCLUDED.rows_rejected, "
                    "rows_deferred = EXCLUDED.rows_deferred, rows_out_of_scope = EXCLUDED.rows_out_of_scope, "
                    "rows_duplicate = EXCLUDED.rows_duplicate, rejected_by_reason = EXCLUDED.rejected_by_reason, "
                    "task_durations = m.task_durations || EXCLUDED.task_durations, status = EXCLUDED.status"
                ).format(table=sql.Identifier(self._schema, "run_metrics")),
                (
                    metrics.run_id, metrics.dag_run_id, metrics.mode, list(metrics.batch_ids),
                    counts.read, counts.valid, counts.rejected, counts.deferred, counts.out_of_scope,
                    counts.duplicate, Jsonb(dict(counts.rejected_by_reason)),
                    Jsonb({STAGE_TASK: round(metrics.duration_seconds, 3)}), STAGED_RUN_STATUS,
                ),
            )

    def record_dimensions(self, metrics: DimensionRunMetrics) -> None:
        """Columns of the build_dimensions task (Etapa 6)."""
        self._upsert_build(metrics.run_id, metrics.dag_run_id, metrics.mode, metrics.batch_ids,
                           metrics.publication_id, {"inferred_members": metrics.inferred_members},
                           DIMENSIONS_TASK, metrics.duration_seconds)

    def record_facts(self, metrics: FactRunMetrics) -> None:
        """Columns of the build_facts task (Etapa 6): how the staged appointments were applied."""
        counts = metrics.counts
        self._upsert_build(metrics.run_id, metrics.dag_run_id, metrics.mode, metrics.batch_ids,
                           metrics.publication_id, {
                               "rows_stale": counts.stale,
                               "rows_inserted": counts.inserted,
                               "rows_updated": counts.updated,
                               "overlap_rows": counts.overlap,
                               "partitions_affected": counts.partitions_affected,
                           }, FACTS_TASK, metrics.duration_seconds)

    def _upsert_build(self, run_id: str, dag_run_id: str | None, mode: str, batch_ids: Sequence[str],
                      publication_id: str, columns: dict[str, int], task: str, duration_seconds: float) -> None:
        """Inserts the run (status STAGED) or updates only this task's columns: the staging counters
        and the status already recorded for the run are kept, and a retry replaces, never adds."""
        names = list(columns)
        insert_columns = ["run_id", "dag_run_id", "mode", "batch_ids", "publication_id", *names,
                          "task_durations", "status"]
        updates = [sql.SQL("{column} = EXCLUDED.{column}").format(column=sql.Identifier(name))
                   for name in ("publication_id", *names)]
        query = sql.SQL(
            "INSERT INTO {table} AS m ({columns}) VALUES ({values}) ON CONFLICT (run_id) DO UPDATE SET "
            "dag_run_id = COALESCE(EXCLUDED.dag_run_id, m.dag_run_id), {updates}, "
            "task_durations = m.task_durations || EXCLUDED.task_durations"
        ).format(
            table=sql.Identifier(self._schema, "run_metrics"),
            columns=sql.SQL(", ").join(map(sql.Identifier, insert_columns)),
            values=sql.SQL(", ").join([sql.Placeholder()] * len(insert_columns)),
            updates=sql.SQL(", ").join(updates),
        )
        with self._connect() as conn:
            conn.execute(query, (
                run_id, dag_run_id, mode, list(batch_ids), publication_id, *columns.values(),
                Jsonb({task: round(duration_seconds, 3)}), STAGED_RUN_STATUS,
            ))

    def runs_of_publication(self, publication_id: str) -> list[RunSummary]:
        """The counters of every run that built ``publication_id`` (for ``meta.pipeline_runs``)."""
        with self._connect() as conn:
            rows = conn.execute(
                sql.SQL("SELECT run_id, rows_read, rows_valid, rows_rejected, rows_inserted + rows_updated FROM {} "
                        "WHERE publication_id = %s ORDER BY started_at, run_id")
                .format(sql.Identifier(self._schema, "run_metrics")), (publication_id,),
            ).fetchall()
        return [RunSummary(*row) for row in rows]

    def finish(self, run_id: str, dag_run_id: str | None, mode: str, status: str,
               durations: dict[str, float] | None = None) -> None:
        """Final status and ``finished_at`` of a run (DAG task ``record_run_metrics``, which runs even
        when the run failed: a run that failed before staging still gets its row)."""
        with self._connect() as conn:
            conn.execute(
                sql.SQL(
                    "INSERT INTO {table} AS m (run_id, dag_run_id, mode, status, task_durations, finished_at) "
                    "VALUES (%s, %s, %s, %s, %s, now()) ON CONFLICT (run_id) DO UPDATE SET "
                    "dag_run_id = COALESCE(EXCLUDED.dag_run_id, m.dag_run_id), status = EXCLUDED.status, "
                    "task_durations = m.task_durations || EXCLUDED.task_durations, finished_at = now()"
                ).format(table=sql.Identifier(self._schema, "run_metrics")),
                (run_id, dag_run_id, mode, status, Jsonb({key: round(value, 3) for key, value in (durations or {}).items()})),
            )

    def get(self, run_id: str) -> dict | None:
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(sql.SQL("SELECT * FROM {} WHERE run_id = %s").format(
                sql.Identifier(self._schema, "run_metrics")), (run_id,))
            return cursor.fetchone()
