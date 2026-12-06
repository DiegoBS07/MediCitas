"""Facade over the Hive Metastore of one execution space (Fachada, decision D03.7; step 7.2).

Callers name tables without a database: warehouse tables live in ``medicitas_dw[_env]`` and the
meta tables (``load_status``, ``pipeline_runs``, ``publication_gate``) in ``medicitas_meta[_env]``.
The statements run on a ``SqlRunner`` (a Spark job or the Thrift Server).

Locations returned by the metastore are URIs (``file:/opt/medicitas/lake/…``); they are normalized
to plain absolute paths, the form the jobs use for ``LOCATION``, so the journal compares like with
like. Every write is idempotent: setting the location a table or partition already has, adding a
partition that exists (``IF NOT EXISTS``) or dropping one that does not (``IF EXISTS``) changes
nothing, which makes publication and recovery re-runnable.
"""

from __future__ import annotations

import re
from urllib.parse import urlparse

from medicitas_analytics.config.spaces import ExecutionSpace
from medicitas_analytics.domain.warehouse import GATE_TABLE, META_SCHEMAS
from medicitas_analytics.infrastructure.catalog.sql import SqlRunner

_PARTITION_SPEC = re.compile(r"^(?P<column>[a-z_]+)=(?P<value>[0-9A-Za-z_\-]+)$")
_TABLE = re.compile(r"[a-z_]+")
_META_TABLES = frozenset({*META_SCHEMAS, GATE_TABLE})


def location_path(uri: str) -> str:
    """``file:/a/b`` or ``file:///a/b`` → ``/a/b``; a plain path is returned unchanged."""
    parsed = urlparse(uri)
    if parsed.scheme in ("", "file"):
        return "/" + parsed.path.lstrip("/")
    raise ValueError(f"unsupported location {uri!r} (the lake is a local volume)")


def _literal(path: str) -> str:
    """A lake path as a SQL string literal (lake paths never contain quotes)."""
    if "'" in path or "\\" in path:
        raise ValueError(f"unsafe location {path!r}")
    return f"'{path}'"


class MetastoreCatalog:
    def __init__(self, runner: SqlRunner, space: ExecutionSpace) -> None:
        self._runner = runner
        self._space = space

    def qualified(self, table: str) -> str:
        if not _TABLE.fullmatch(table):
            raise ValueError(f"invalid table name {table!r}")
        database = self._space.meta_database if table in _META_TABLES else self._space.warehouse_database
        return f"{database}.{table}"

    @staticmethod
    def _partition(partition_spec: str) -> str:
        match = _PARTITION_SPEC.match(partition_spec)
        if match is None:
            raise ValueError(f"invalid partition spec {partition_spec!r}")
        return f"{match['column']} = '{match['value']}'"

    def _location(self, statement: str) -> str:
        for row in self._runner.run(statement):
            if row[0] == "Location":
                return location_path(row[1])
        raise RuntimeError(f"no Location in the output of {statement!r}")

    # -- reads ----------------------------------------------------------------------------------------
    def table_location(self, table: str) -> str:
        return self._location(f"DESCRIBE TABLE EXTENDED {self.qualified(table)}")

    def partitions(self, table: str) -> list[str]:
        """Registered partitions as ``column=value`` specs."""
        return [row[0] for row in self._runner.run(f"SHOW PARTITIONS {self.qualified(table)}")]

    def partition_location(self, table: str, partition_spec: str) -> str | None:
        partition = self._partition(partition_spec)
        if partition_spec not in self.partitions(table):
            return None
        return self._location(f"DESCRIBE TABLE EXTENDED {self.qualified(table)} PARTITION ({partition})")

    def partition_locations(self, table: str) -> dict[str, str]:
        """Location of every registered partition."""
        return {spec: self._location(f"DESCRIBE TABLE EXTENDED {self.qualified(table)} "
                                     f"PARTITION ({self._partition(spec)})")
                for spec in self.partitions(table)}

    # -- writes (step 7.2) ----------------------------------------------------------------------------
    def set_table_location(self, table: str, location: str) -> None:
        self._runner.run(f"ALTER TABLE {self.qualified(table)} SET LOCATION {_literal(location)}")

    def add_partition(self, table: str, partition_spec: str, location: str) -> None:
        """Registers the partition at ``location`` (if it already exists, it is moved there)."""
        partition = self._partition(partition_spec)
        self._runner.run(f"ALTER TABLE {self.qualified(table)} ADD IF NOT EXISTS PARTITION ({partition}) "
                         f"LOCATION {_literal(location)}")
        self.set_partition_location(table, partition_spec, location)

    def set_partition_location(self, table: str, partition_spec: str, location: str) -> None:
        self._runner.run(f"ALTER TABLE {self.qualified(table)} PARTITION ({self._partition(partition_spec)}) "
                         f"SET LOCATION {_literal(location)}")

    def drop_partition(self, table: str, partition_spec: str) -> None:
        """Metadata only: the files of an external table stay where they are."""
        self._runner.run(f"ALTER TABLE {self.qualified(table)} DROP IF EXISTS "
                         f"PARTITION ({self._partition(partition_spec)})")

    def refresh(self, table: str) -> None:
        self._runner.run(f"REFRESH TABLE {self.qualified(table)}")
