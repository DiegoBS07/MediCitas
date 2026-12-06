"""Facade over the Hive Metastore of one warehouse database, through Spark SQL (Fachada, decision
D03.7; ``infrastructure/catalog/`` of step 7.2).

Etapa 6 only reads locations: the journal records, for every table or partition a publication will
swap, the location visible now. The metastore returns URIs (``file:/opt/medicitas/lake/…``); they
are normalized to plain absolute paths, the form the jobs use for ``LOCATION`` (Etapa 5), so the
journal compares like with like. Etapa 7 adds the write side (``SET LOCATION``, partitions, refresh).
"""

from __future__ import annotations

import re
from urllib.parse import urlparse

from pyspark.sql import SparkSession

_PARTITION_SPEC = re.compile(r"^(?P<column>[a-z_]+)=(?P<value>[0-9A-Za-z_\-]+)$")


def location_path(uri: str) -> str:
    """``file:/a/b`` or ``file:///a/b`` → ``/a/b``; a plain path is returned unchanged."""
    parsed = urlparse(uri)
    if parsed.scheme in ("", "file"):
        return "/" + parsed.path.lstrip("/")
    raise ValueError(f"unsupported location {uri!r} (the lake is a local volume)")


class MetastoreCatalog:
    def __init__(self, spark: SparkSession, database: str) -> None:
        self._spark = spark
        self._database = database

    def _qualified(self, table: str) -> str:
        if not re.fullmatch(r"[a-z_]+", table):
            raise ValueError(f"invalid table name {table!r}")
        return f"{self._database}.{table}"

    def _location(self, statement: str) -> str:
        for row in self._spark.sql(statement).collect():
            if row["col_name"] == "Location":
                return location_path(row["data_type"])
        raise RuntimeError(f"no Location in the output of {statement!r}")

    def table_location(self, table: str) -> str:
        return self._location(f"DESCRIBE TABLE EXTENDED {self._qualified(table)}")

    def partitions(self, table: str) -> list[str]:
        """Registered partitions as ``column=value`` specs."""
        return [row[0] for row in self._spark.sql(f"SHOW PARTITIONS {self._qualified(table)}").collect()]

    def partition_location(self, table: str, partition_spec: str) -> str | None:
        match = _PARTITION_SPEC.match(partition_spec)
        if match is None:
            raise ValueError(f"invalid partition spec {partition_spec!r}")
        if partition_spec not in self.partitions(table):
            return None
        return self._location(f"DESCRIBE TABLE EXTENDED {self._qualified(table)} "
                              f"PARTITION ({match['column']} = '{match['value']}')")
