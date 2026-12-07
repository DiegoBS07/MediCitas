"""Repository over the control database ``analytics_control`` (contract C5, decision D02.6).

Every public method is one transaction. The only multi-statement transition is
``mark_validated_and_advance``: the batch becomes VALIDATED and the extraction checkpoint advances
atomically, so a checkpoint can never point past a batch that was not persisted and validated.
State transitions are guarded in SQL (``WHERE status = ...``) and raise ``ControlStateError`` when
the batch is not in the expected state. ``warehouse_apply`` (Etapa 5) records the application of each
VALIDATED batch to the warehouse, independently of its extraction state (E2-2).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from medicitas_analytics.domain.errors import DataError
from medicitas_analytics.config.settings import PostgresConnection
from medicitas_analytics.domain.batches import ApplyStatus, BatchStatus, ExtractionMode, Snapshot

APPLICATION_NAME = "medicitas-analytics-control"


class ControlStateError(DataError):
    """A batch is not in the state a transition requires."""


@dataclass(frozen=True)
class RawBatchRecord:
    batch_id: str
    mode: ExtractionMode
    status: BatchStatus
    snapshot: str | None
    xmin_from: str | None
    xmin_to: str | None
    schema_version: int
    record_counts: dict[str, int]
    files: list[dict[str, Any]]
    path: str
    error: str | None


@dataclass(frozen=True)
class Checkpoint:
    source: str
    last_batch_id: str
    snapshot: str
    snapshot_xmin: str


_BATCH_COLUMNS = sql.SQL(
    "batch_id, mode, status, snapshot, xmin_from::text AS xmin_from, xmin_to::text AS xmin_to, "
    "schema_version, record_counts, files, path, error"
)


class ControlRepository:
    def __init__(self, connection: PostgresConnection, schema: str) -> None:
        self._connection = connection
        self._schema = schema

    # -- infrastructure ---------------------------------------------------------------------------
    def _connect(self) -> psycopg.Connection:
        return psycopg.connect(**self._connection.connect_kwargs(application_name=APPLICATION_NAME, connect_timeout=10))

    def _table(self, name: str) -> sql.Identifier:
        return sql.Identifier(self._schema, name)

    @staticmethod
    def _to_record(row: Mapping[str, Any]) -> RawBatchRecord:
        return RawBatchRecord(
            batch_id=row["batch_id"],
            mode=ExtractionMode(row["mode"]),
            status=BatchStatus(row["status"]),
            snapshot=row["snapshot"],
            xmin_from=row["xmin_from"],
            xmin_to=row["xmin_to"],
            schema_version=row["schema_version"],
            record_counts=dict(row["record_counts"]),
            files=list(row["files"]),
            path=row["path"],
            error=row["error"],
        )

    @staticmethod
    def _expect_one(cursor: psycopg.Cursor, batch_id: str, expected: BatchStatus) -> None:
        if cursor.rowcount != 1:
            raise ControlStateError(f"batch {batch_id} is not in state {expected.value}")

    # -- raw batches ------------------------------------------------------------------------------
    def register_writing(
        self,
        batch_id: str,
        mode: ExtractionMode,
        snapshot: Snapshot,
        xmin_from: str | None,
        schema_version: int,
        path: str,
    ) -> None:
        """Step 1 of the batch protocol (D02.5): the batch exists, and is not ready."""
        with self._connect() as conn:
            conn.execute(
                sql.SQL(
                    "INSERT INTO {} (batch_id, mode, status, snapshot, xmin_from, xmin_to, schema_version, path) "
                    "VALUES (%s, %s, %s, %s, %s::xid8, %s::xid8, %s, %s)"
                ).format(self._table("raw_batch")),
                (batch_id, mode.value, BatchStatus.WRITING.value, snapshot.text, xmin_from, snapshot.xmin,
                 schema_version, path),
            )

    def mark_complete(
        self, batch_id: str, record_counts: Mapping[str, int], files: Sequence[Mapping[str, Any]], path: str
    ) -> None:
        """The batch was promoted to its final directories with its manifest."""
        with self._connect() as conn:
            cursor = conn.execute(
                sql.SQL(
                    "UPDATE {} SET status = %s, record_counts = %s, files = %s, path = %s, completed_at = now() "
                    "WHERE batch_id = %s AND status = %s"
                ).format(self._table("raw_batch")),
                (BatchStatus.COMPLETE.value, Jsonb(dict(record_counts)), Jsonb(list(files)), path, batch_id,
                 BatchStatus.WRITING.value),
            )
            self._expect_one(cursor, batch_id, BatchStatus.WRITING)

    def mark_validated_and_advance(self, batch_id: str, sources: Iterable[str]) -> bool:
        """VALIDATED and checkpoint advance in ONE transaction (D02.5, D02.6).

        Each source's checkpoint moves to the batch's snapshot xmin only forward: validating an
        older batch after a newer one never moves it back. Returns True if any checkpoint moved.
        """
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                sql.SQL("SELECT snapshot, xmin_to::text AS xmin_to FROM {} WHERE batch_id = %s AND status = %s "
                        "FOR UPDATE").format(self._table("raw_batch")),
                (batch_id, BatchStatus.COMPLETE.value),
            )
            row = cursor.fetchone()
            if row is None or row["xmin_to"] is None or row["snapshot"] is None:
                raise ControlStateError(f"batch {batch_id} is not in state COMPLETE")

            cursor.execute(
                sql.SQL("UPDATE {} SET status = %s, validated_at = now(), error = NULL WHERE batch_id = %s")
                .format(self._table("raw_batch")),
                (BatchStatus.VALIDATED.value, batch_id),
            )
            advanced = 0
            for source in sources:
                cursor.execute(
                    sql.SQL(
                        "INSERT INTO {table} AS c (source, last_batch_id, snapshot, snapshot_xmin, advanced_at) "
                        "VALUES (%s, %s, %s, %s::xid8, now()) "
                        "ON CONFLICT (source) DO UPDATE SET last_batch_id = EXCLUDED.last_batch_id, "
                        "snapshot = EXCLUDED.snapshot, snapshot_xmin = EXCLUDED.snapshot_xmin, advanced_at = now() "
                        "WHERE c.snapshot_xmin <= EXCLUDED.snapshot_xmin"
                    ).format(table=self._table("extraction_checkpoint")),
                    (source, batch_id, row["snapshot"], row["xmin_to"]),
                )
                advanced += cursor.rowcount
            return advanced > 0

    def mark_failed(self, batch_id: str, error: str) -> None:
        """Validation found the batch inconsistent: it is never applied and the checkpoint stays."""
        with self._connect() as conn:
            cursor = conn.execute(
                sql.SQL("UPDATE {} SET status = %s, error = %s WHERE batch_id = %s AND status = %s")
                .format(self._table("raw_batch")),
                (BatchStatus.FAILED.value, error, batch_id, BatchStatus.COMPLETE.value),
            )
            self._expect_one(cursor, batch_id, BatchStatus.COMPLETE)

    def mark_abandoned(self, batch_id: str, reason: str) -> None:
        """An interrupted batch (WRITING) is discarded by the next attempt (D02.5)."""
        with self._connect() as conn:
            cursor = conn.execute(
                sql.SQL("UPDATE {} SET status = %s, error = %s WHERE batch_id = %s AND status = %s")
                .format(self._table("raw_batch")),
                (BatchStatus.ABANDONED.value, reason, batch_id, BatchStatus.WRITING.value),
            )
            self._expect_one(cursor, batch_id, BatchStatus.WRITING)

    def register_abandoned(self, batch_id: str, mode: ExtractionMode, schema_version: int, path: str,
                           reason: str) -> None:
        """Records an orphan ``_incoming`` directory that has no batch row."""
        with self._connect() as conn:
            conn.execute(
                sql.SQL(
                    "INSERT INTO {} (batch_id, mode, status, schema_version, path, error) "
                    "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (batch_id) DO NOTHING"
                ).format(self._table("raw_batch")),
                (batch_id, mode.value, BatchStatus.ABANDONED.value, schema_version, path, reason),
            )

    def get_batch(self, batch_id: str) -> RawBatchRecord | None:
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                sql.SQL("SELECT {} FROM {} WHERE batch_id = %s").format(_BATCH_COLUMNS, self._table("raw_batch")),
                (batch_id,),
            )
            row = cursor.fetchone()
            return None if row is None else self._to_record(row)

    def batches_with_status(self, status: BatchStatus) -> list[RawBatchRecord]:
        """Batches in ``status``, in extraction order (registration time, then id)."""
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                sql.SQL("SELECT {} FROM {} WHERE status = %s ORDER BY created_at, batch_id")
                .format(_BATCH_COLUMNS, self._table("raw_batch")),
                (status.value,),
            )
            return [self._to_record(row) for row in cursor.fetchall()]

    # -- warehouse application state (warehouse_apply, E2-2) --------------------------------------
    def batches_to_stage(self, batch_id: str | None = None) -> list[RawBatchRecord]:
        """VALIDATED batches not yet PUBLISHED, in extraction order (developers' decision, Etapa 5:
        already STAGED batches are staged again, so a repeated run produces the same result).
        With ``batch_id``, only that batch, which must be one of them."""
        query = sql.SQL(
            "SELECT {columns} FROM {raw_batch} b WHERE b.status = %s "
            "AND NOT EXISTS (SELECT 1 FROM {apply} a WHERE a.batch_id = b.batch_id AND a.status = %s) "
            "AND (%s::text IS NULL OR b.batch_id = %s) ORDER BY b.created_at, b.batch_id"
        ).format(columns=_BATCH_COLUMNS, raw_batch=self._table("raw_batch"), apply=self._table("warehouse_apply"))
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(query, (BatchStatus.VALIDATED.value, ApplyStatus.PUBLISHED.value, batch_id, batch_id))
            records = [self._to_record(row) for row in cursor.fetchall()]
        if batch_id is not None and not records:
            raise ControlStateError(f"batch {batch_id} is not VALIDATED or is already PUBLISHED")
        return records

    def mark_apply_pending(self, batch_id: str) -> None:
        """The batch is being (re)staged: until ``mark_apply_staged`` its staging partitions are not
        a finished result. A PUBLISHED batch is never reopened."""
        with self._connect() as conn:
            cursor = conn.execute(
                sql.SQL(
                    "INSERT INTO {table} AS a (batch_id, status) VALUES (%s, %s) "
                    "ON CONFLICT (batch_id) DO UPDATE SET status = EXCLUDED.status, staged_at = NULL "
                    "WHERE a.status <> %s"
                ).format(table=self._table("warehouse_apply")),
                (batch_id, ApplyStatus.PENDING.value, ApplyStatus.PUBLISHED.value),
            )
            if cursor.rowcount != 1:
                raise ControlStateError(f"batch {batch_id} is already PUBLISHED")

    def mark_apply_staged(self, batch_id: str) -> None:
        """Every staging partition of the batch is written and registered."""
        with self._connect() as conn:
            cursor = conn.execute(
                sql.SQL("UPDATE {} SET status = %s, staged_at = now() WHERE batch_id = %s AND status = %s")
                .format(self._table("warehouse_apply")),
                (ApplyStatus.STAGED.value, batch_id, ApplyStatus.PENDING.value),
            )
            if cursor.rowcount != 1:
                raise ControlStateError(f"batch {batch_id} is not in state {ApplyStatus.PENDING.value}")

    def batches_ready_to_publish(self) -> list[RawBatchRecord]:
        """Batches whose staging is complete (``warehouse_apply = STAGED``), in extraction order:
        the batches a new publication applies (Etapa 6)."""
        query = sql.SQL(
            "SELECT {columns} FROM {raw_batch} WHERE status = %s "
            "AND batch_id IN (SELECT batch_id FROM {apply} WHERE status = %s) ORDER BY created_at, batch_id"
        ).format(columns=_BATCH_COLUMNS, raw_batch=self._table("raw_batch"), apply=self._table("warehouse_apply"))
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(query, (BatchStatus.VALIDATED.value, ApplyStatus.STAGED.value))
            return [self._to_record(row) for row in cursor.fetchall()]

    def applied_batches(self, batch_ids: Sequence[str] | None = None) -> list[RawBatchRecord]:
        """VALIDATED batches whose staging is complete or published (``warehouse_apply`` STAGED or
        PUBLISHED), in extraction order: the input of a reprocess (precision P1). With
        ``batch_ids``, only those, and every one of them must qualify."""
        query = sql.SQL(
            "SELECT {columns} FROM {raw_batch} WHERE status = %s AND batch_id IN "
            "(SELECT batch_id FROM {apply} WHERE status = ANY(%s)) AND (%s::text[] IS NULL OR batch_id = ANY(%s)) "
            "ORDER BY created_at, batch_id"
        ).format(columns=_BATCH_COLUMNS, raw_batch=self._table("raw_batch"), apply=self._table("warehouse_apply"))
        wanted = None if batch_ids is None else list(batch_ids)
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(query, (BatchStatus.VALIDATED.value, [ApplyStatus.STAGED.value, ApplyStatus.PUBLISHED.value],
                                   wanted, wanted))
            records = [self._to_record(row) for row in cursor.fetchall()]
        if wanted is not None and len(records) != len(set(wanted)):
            missing = sorted(set(wanted) - {record.batch_id for record in records})
            raise ControlStateError(f"batches not staged or published: {missing}")
        return records

    def apply_status(self, batch_id: str) -> ApplyStatus | None:
        with self._connect() as conn:
            row = conn.execute(
                sql.SQL("SELECT status FROM {} WHERE batch_id = %s").format(self._table("warehouse_apply")),
                (batch_id,),
            ).fetchone()
            return None if row is None else ApplyStatus(row[0])

    # -- checkpoints ------------------------------------------------------------------------------
    def checkpoint(self, source: str) -> Checkpoint | None:
        """Last safe checkpoint of ``source`` (only ever written by mark_validated_and_advance)."""
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                sql.SQL("SELECT source, last_batch_id, snapshot, snapshot_xmin::text AS snapshot_xmin FROM {} "
                        "WHERE source = %s").format(self._table("extraction_checkpoint")),
                (source,),
            )
            row = cursor.fetchone()
            return None if row is None else Checkpoint(**row)

    def has_any_checkpoint(self) -> bool:
        with self._connect() as conn:
            row = conn.execute(
                sql.SQL("SELECT EXISTS (SELECT 1 FROM {})").format(self._table("extraction_checkpoint"))
            ).fetchone()
            return bool(row[0])
