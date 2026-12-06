"""Publication journal in the control database (``publication`` and ``publication_partition``,
contract C5; decision D05.2, write-ahead journal).

Etapa 6 opens a publication (PLANNED), records one PENDING entry per table or fact partition whose
directory is fully written, and marks it STAGED. Every method is one transaction and every state
transition is guarded in SQL (``WHERE status = …``), raising ``PublicationStateError`` otherwise.
A publication can only be rebuilt while nothing of it is visible (PLANNED or STAGED).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from medicitas_analytics.config.settings import PostgresConnection
from medicitas_analytics.domain.publications import Publication, PublicationStatus, SwapEntry, SwapStatus

APPLICATION_NAME = "medicitas-analytics-publication"

_TERMINAL = [status.value for status in PublicationStatus if status.is_terminal]
_BUILDABLE = [status.value for status in PublicationStatus if status.is_buildable]
_COLUMNS = sql.SQL("publication_id, dag_run_id, mode, batch_ids, status, created_at, error")


class PublicationStateError(RuntimeError):
    """A publication is not in the state an operation requires."""


class PublicationJournalRepository:
    def __init__(self, connection: PostgresConnection, schema: str) -> None:
        self._connection = connection
        self._schema = schema

    def _connect(self) -> psycopg.Connection:
        return psycopg.connect(**self._connection.connect_kwargs(application_name=APPLICATION_NAME, connect_timeout=10))

    def _table(self, name: str) -> sql.Identifier:
        return sql.Identifier(self._schema, name)

    @staticmethod
    def _to_publication(row: Mapping[str, Any]) -> Publication:
        return Publication(
            publication_id=row["publication_id"],
            dag_run_id=row["dag_run_id"],
            mode=row["mode"],
            batch_ids=tuple(row["batch_ids"]),
            status=PublicationStatus(row["status"]),
            created_at=row["created_at"],
            error=row["error"],
        )

    # -- publications -------------------------------------------------------------------------------
    def get(self, publication_id: str) -> Publication | None:
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(sql.SQL("SELECT {} FROM {} WHERE publication_id = %s")
                           .format(_COLUMNS, self._table("publication")), (publication_id,))
            row = cursor.fetchone()
            return None if row is None else self._to_publication(row)

    def open_publications(self) -> list[Publication]:
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(sql.SQL("SELECT {} FROM {} WHERE status <> ALL(%s) ORDER BY created_at, publication_id")
                           .format(_COLUMNS, self._table("publication")), (_TERMINAL,))
            return [self._to_publication(row) for row in cursor.fetchall()]

    def create(self, publication_id: str, dag_run_id: str | None, mode: str,
               batch_ids: Sequence[str]) -> Publication:
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                sql.SQL("INSERT INTO {} (publication_id, dag_run_id, mode, batch_ids, status) "
                        "VALUES (%s, %s, %s, %s, %s) RETURNING {}").format(self._table("publication"), _COLUMNS),
                (publication_id, dag_run_id, mode, list(batch_ids), PublicationStatus.PLANNED.value),
            )
            return self._to_publication(cursor.fetchone())

    def restart(self, publication_id: str, dag_run_id: str | None, mode: str,
                batch_ids: Sequence[str]) -> Publication:
        """A buildable publication starts over: PLANNED, the given batches, no entries. Its
        ``created_at`` (the ``published_at_utc`` of its rows) does not change."""
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                sql.SQL("UPDATE {} SET status = %s, dag_run_id = COALESCE(%s, dag_run_id), mode = %s, "
                        "batch_ids = %s, error = NULL WHERE publication_id = %s AND status = ANY(%s) "
                        "RETURNING {}").format(self._table("publication"), _COLUMNS),
                (PublicationStatus.PLANNED.value, dag_run_id, mode, list(batch_ids), publication_id, _BUILDABLE),
            )
            row = cursor.fetchone()
            if row is None:
                raise PublicationStateError(f"publication {publication_id} is not PLANNED or STAGED")
            cursor.execute(sql.SQL("DELETE FROM {} WHERE publication_id = %s")
                           .format(self._table("publication_partition")), (publication_id,))
            return self._to_publication(row)

    def reopen(self, publication_id: str) -> None:
        self._transition(publication_id, PublicationStatus.STAGED, PublicationStatus.PLANNED)

    def mark_staged(self, publication_id: str) -> None:
        self._transition(publication_id, PublicationStatus.PLANNED, PublicationStatus.STAGED)

    def _transition(self, publication_id: str, expected: PublicationStatus, target: PublicationStatus) -> None:
        with self._connect() as conn:
            cursor = conn.execute(
                sql.SQL("UPDATE {} SET status = %s WHERE publication_id = %s AND status = %s")
                .format(self._table("publication")),
                (target.value, publication_id, expected.value),
            )
            if cursor.rowcount != 1:
                raise PublicationStateError(f"publication {publication_id} is not in state {expected.value}")

    # -- entries (publication_partition) ------------------------------------------------------------
    def entries(self, publication_id: str) -> list[SwapEntry]:
        with self._connect() as conn, conn.cursor(row_factory=dict_row) as cursor:
            cursor.execute(
                sql.SQL("SELECT table_name, partition_spec, old_location, new_location, status FROM {} "
                        "WHERE publication_id = %s ORDER BY table_name, partition_spec")
                .format(self._table("publication_partition")), (publication_id,))
            return [SwapEntry(row["table_name"], row["partition_spec"], row["old_location"], row["new_location"],
                              SwapStatus(row["status"])) for row in cursor.fetchall()]

    def replace_entries(self, publication_id: str, table_names: Sequence[str], entries: Sequence[SwapEntry]) -> None:
        """Replaces, in one transaction, every entry of ``table_names`` (only while PLANNED)."""
        foreign = {entry.table_name for entry in entries} - set(table_names)
        if foreign:
            raise ValueError(f"entries for tables outside {list(table_names)}: {sorted(foreign)}")
        with self._connect() as conn, conn.cursor() as cursor:
            cursor.execute(sql.SQL("SELECT status FROM {} WHERE publication_id = %s FOR UPDATE")
                           .format(self._table("publication")), (publication_id,))
            row = cursor.fetchone()
            if row is None or row[0] != PublicationStatus.PLANNED.value:
                raise PublicationStateError(f"publication {publication_id} is not in state PLANNED")
            cursor.execute(sql.SQL("DELETE FROM {} WHERE publication_id = %s AND table_name = ANY(%s)")
                           .format(self._table("publication_partition")), (publication_id, list(table_names)))
            if not entries:
                return
            cursor.executemany(
                sql.SQL("INSERT INTO {} (publication_id, table_name, partition_spec, old_location, new_location, "
                        "status) VALUES (%s, %s, %s, %s, %s, %s)").format(self._table("publication_partition")),
                [(publication_id, entry.table_name, entry.partition_spec, entry.old_location, entry.new_location,
                  entry.status.value) for entry in entries],
            )
