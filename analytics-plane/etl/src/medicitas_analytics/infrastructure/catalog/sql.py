"""Where catalog statements run (decision D03.7: the facade does not care).

- ``SparkSqlRunner``: inside a Spark job (``spark.sql``), e.g. the builds reading locations.
- ``ThriftSqlRunner``: on the Spark Thrift Server through PyHive. The publication jobs use it so
  every swap, gate change and ``REFRESH TABLE`` happens in the server's own session (it runs with
  ``singleSession=true``), invalidating the metadata cache Superset's queries read through (7.3).

Both return the rows of a statement as tuples (an empty list for DDL).
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any, Protocol

from pyspark.sql import SparkSession

from medicitas_analytics.config.settings import ThriftEndpoint


_ROW_STATEMENTS = frozenset({"SELECT", "SHOW", "DESCRIBE", "WITH"})


class SqlRunner(Protocol):
    def run(self, statement: str) -> list[tuple[Any, ...]]: ...


class SparkSqlRunner:
    def __init__(self, spark: SparkSession) -> None:
        self._spark = spark

    def run(self, statement: str) -> list[tuple[Any, ...]]:
        return [tuple(row) for row in self._spark.sql(statement).collect()]


class ThriftSqlRunner:
    """One HiveServer2 connection, opened lazily and kept for the job (use as a context manager)."""

    def __init__(self, endpoint: ThriftEndpoint) -> None:
        self._endpoint = endpoint
        self._connection: Any = None

    def __enter__(self) -> ThriftSqlRunner:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def _cursor(self) -> Any:
        if self._connection is None:
            from pyhive import hive  # only the publication jobs need the HiveServer2 client

            self._connection = hive.connect(host=self._endpoint.host, port=self._endpoint.port,
                                            username=self._endpoint.username)
        return self._connection.cursor()

    def run(self, statement: str) -> list[tuple[Any, ...]]:
        cursor = self._cursor()
        try:
            cursor.execute(statement)  # synchronous: returns once the statement finished
            # Spark answers DDL with an empty result schema that PyHive cannot fetch: rows are only
            # read for statements that produce them.
            returns_rows = statement.lstrip().split(maxsplit=1)[0].upper() in _ROW_STATEMENTS
            rows: Sequence[Any] = cursor.fetchall() if returns_rows else []
            return [tuple(row) for row in rows]
        finally:
            cursor.close()

    def query(self, statement: str) -> tuple[list[str], list[tuple[Any, ...]]]:
        """Column names and rows of a query (indicators, step 9.1)."""
        cursor = self._cursor()
        try:
            cursor.execute(statement)
            columns = [column[0].split(".")[-1] for column in cursor.description or []]
            return columns, [tuple(row) for row in cursor.fetchall()]
        finally:
            cursor.close()

    def close(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None
