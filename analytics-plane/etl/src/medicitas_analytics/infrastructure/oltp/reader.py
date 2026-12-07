"""Snapshot reads from the OLTP (decisions D02.1–D02.3).

``OltpReader.snapshot_session()`` opens ONE ``REPEATABLE READ READ ONLY`` transaction whose first
statement captures ``pg_current_snapshot()``: every source streamed in that session sees exactly
that snapshot (facts and their dimensions are consistent, D02.2). Rows are streamed through
server-side cursors with a bounded ``itersize``, so memory stays flat during the initial load.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import psycopg
from psycopg import IsolationLevel, sql
from psycopg.rows import dict_row

from medicitas_analytics.config.settings import PostgresConnection
from medicitas_analytics.domain.batches import Snapshot
from medicitas_analytics.domain.sources import SourceSpec

APPLICATION_NAME = "medicitas-analytics-extractor"

_SNAPSHOT_QUERY = (
    "SELECT pg_current_snapshot()::text, pg_snapshot_xmin(pg_current_snapshot())::text, "
    "pg_snapshot_xmax(pg_current_snapshot())::text"
)


class SnapshotSession:
    """An open snapshot transaction. Valid only inside ``OltpReader.snapshot_session()``."""

    def __init__(self, connection: psycopg.Connection, snapshot: Snapshot, itersize: int) -> None:
        self._connection = connection
        self._itersize = itersize
        self.snapshot = snapshot

    def stream(self, spec: SourceSpec, since_xmin: str | None = None) -> Iterator[dict[str, Any]]:
        """Rows of ``spec`` as contract records. ``since_xmin`` (incremental mode) keeps the rows
        whose change mark is ``>= since_xmin``; it requires a source with a change column."""
        query = sql.SQL("SELECT {fields} FROM {table}").format(
            fields=sql.SQL(", ").join(
                sql.SQL("{} AS {}").format(sql.Identifier(field.column), sql.Identifier(field.name))
                for field in spec.fields
            ),
            table=sql.Identifier(spec.schema, spec.table),
        )
        params: tuple[Any, ...] = ()
        if since_xmin is not None:
            if spec.change_column is None:
                raise ValueError(f"source {spec.source.value} has no change column for incremental reads")
            query = query + sql.SQL(" WHERE {} >= %s::xid8").format(sql.Identifier(spec.change_column))
            params = (since_xmin,)

        with self._connection.cursor(name=f"extract_{spec.source.value}", row_factory=dict_row) as cursor:
            cursor.itersize = self._itersize
            cursor.execute(query, params)
            yield from cursor


class OltpReader:
    def __init__(self, connection: PostgresConnection, itersize: int) -> None:
        self._connection = connection
        self._itersize = itersize

    @contextmanager
    def snapshot_session(self) -> Iterator[SnapshotSession]:
        connection = psycopg.connect(
            **self._connection.connect_kwargs(
                application_name=APPLICATION_NAME,
                connect_timeout=10,
                # ISO-8601 offsets are rendered in UTC; set at connect time so the snapshot query
                # is the transaction's first statement.
                options="-c TimeZone=UTC",
            )
        )
        try:
            connection.isolation_level = IsolationLevel.REPEATABLE_READ
            connection.read_only = True
            text, xmin, xmax = connection.execute(_SNAPSHOT_QUERY).fetchone()
            yield SnapshotSession(connection, Snapshot(text=text, xmin=xmin, xmax=xmax), self._itersize)
        finally:
            # Read-only transaction: nothing to commit.
            connection.rollback()
            connection.close()
