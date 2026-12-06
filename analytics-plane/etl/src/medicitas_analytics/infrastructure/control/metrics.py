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
from psycopg.types.json import Jsonb

from medicitas_analytics.config.settings import PostgresConnection
from medicitas_analytics.domain.reconciliation import StageCounts

APPLICATION_NAME = "medicitas-analytics-metrics"
STAGE_TASK = "stage_batch"
STAGED_RUN_STATUS = "STAGED"


@dataclass(frozen=True)
class StageRunMetrics:
    run_id: str
    dag_run_id: str | None
    mode: str
    batch_ids: Sequence[str]
    counts: StageCounts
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
