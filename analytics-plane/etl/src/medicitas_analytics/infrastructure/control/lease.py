"""Pipeline lease of one execution space (decision D06.4; ``pipeline_lease`` of contract C5).

``max_active_runs=1`` already serializes the DAG runs; the lease also protects against a second
scheduler, a manual job or a run of another DAG version writing the same space at the same time.

Airflow tasks are separate processes, so a session-level advisory lock cannot span a run. The lease
is therefore a row (``lease_name``, ``owner`` = the DAG run id, ``expires_at``): acquiring it takes a
transaction-scoped ``pg_try_advisory_xact_lock`` first, so two runs never decide at the same time,
then claims the row only if it is free, expired or already its own. Every writing job verifies (and
renews) it; releasing deletes the row only for its owner. An expired lease (a run that died without
releasing) can be taken over by the next run, whose first task recovers any pending publication.
"""

from __future__ import annotations

from datetime import timedelta

import psycopg
from psycopg import sql

from medicitas_analytics.config.settings import PostgresConnection
from medicitas_analytics.domain.errors import DataError

APPLICATION_NAME = "medicitas-analytics-lease"
LEASE_NAME = "medicitas_olap_pipeline"
DEFAULT_TTL = timedelta(hours=2)


class LeaseError(DataError):
    """The pipeline lease is held by another run (or this run lost it)."""


class PipelineLease:
    def __init__(self, connection: PostgresConnection, schema: str, ttl: timedelta = DEFAULT_TTL) -> None:
        self._connection = connection
        self._schema = schema
        self._ttl = ttl

    def _connect(self) -> psycopg.Connection:
        return psycopg.connect(**self._connection.connect_kwargs(application_name=APPLICATION_NAME, connect_timeout=10))

    def _table(self) -> sql.Identifier:
        return sql.Identifier(self._schema, "pipeline_lease")

    def _lock_key(self) -> str:
        return f"{self._schema}.{LEASE_NAME}"

    def acquire(self, owner: str) -> bool:
        """True if ``owner`` holds the lease now (taken, renewed or taken over after expiry)."""
        with self._connect() as conn, conn.transaction():
            locked = conn.execute("SELECT pg_try_advisory_xact_lock(hashtext(%s))", (self._lock_key(),)).fetchone()[0]
            if not locked:
                return False
            cursor = conn.execute(
                sql.SQL(
                    "INSERT INTO {table} AS l (lease_name, owner, acquired_at, expires_at) "
                    "VALUES (%s, %s, now(), now() + %s) "
                    "ON CONFLICT (lease_name) DO UPDATE SET owner = EXCLUDED.owner, "
                    "acquired_at = CASE WHEN l.owner = EXCLUDED.owner THEN l.acquired_at ELSE now() END, "
                    "expires_at = EXCLUDED.expires_at "
                    "WHERE l.owner = EXCLUDED.owner OR l.expires_at < now()"
                ).format(table=self._table()),
                (LEASE_NAME, owner, self._ttl),
            )
            return cursor.rowcount == 1

    def verify(self, owner: str) -> None:
        """Renews the lease of ``owner``; raises ``LeaseError`` if another run holds it or it expired."""
        with self._connect() as conn:
            cursor = conn.execute(
                sql.SQL("UPDATE {} SET expires_at = now() + %s WHERE lease_name = %s AND owner = %s "
                        "AND expires_at >= now()").format(self._table()),
                (self._ttl, LEASE_NAME, owner),
            )
            if cursor.rowcount != 1:
                holder = conn.execute(sql.SQL("SELECT owner, expires_at FROM {} WHERE lease_name = %s")
                                      .format(self._table()), (LEASE_NAME,)).fetchone()
                raise LeaseError(f"run {owner} does not hold the pipeline lease ({holder or 'free'})")

    def verify_free_or_owned(self, owner: str) -> None:
        """For the recovery, which runs before the lease is taken: refuses if another live run holds it
        (recovering its publication while it works would corrupt it)."""
        holder = self.holder()
        if holder is not None and holder != owner:
            raise LeaseError(f"run {holder} holds the pipeline lease: recovery must wait for it")

    def release(self, owner: str) -> bool:
        with self._connect() as conn:
            cursor = conn.execute(sql.SQL("DELETE FROM {} WHERE lease_name = %s AND owner = %s").format(self._table()),
                                  (LEASE_NAME, owner))
            return cursor.rowcount == 1

    def holder(self) -> str | None:
        with self._connect() as conn:
            row = conn.execute(sql.SQL("SELECT owner FROM {} WHERE lease_name = %s AND expires_at >= now()")
                               .format(self._table()), (LEASE_NAME,)).fetchone()
            return None if row is None else row[0]
