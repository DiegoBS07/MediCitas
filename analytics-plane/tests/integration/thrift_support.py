"""Spark Thrift Server access for the integration tests (the endpoint Superset uses, contract C6).

The connection comes from ``AIRFLOW_CONN_SPARK_THRIFT``, the same Airflow connection the pipeline
uses. Every statement must be schema-qualified (``singleSession=true``).
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any

from pyhive import hive


@contextmanager
def thrift_cursor() -> Iterator[Any]:
    settings = json.loads(os.environ["AIRFLOW_CONN_SPARK_THRIFT"])
    connection = hive.connect(host=settings["host"], port=int(settings["port"]),
                              username=settings.get("login") or "analytics-tests")
    try:
        cursor = connection.cursor()
        yield cursor
        cursor.close()
    finally:
        connection.close()


def fetch_all(cursor: Any, statement: str) -> Sequence[tuple[Any, ...]]:
    cursor.execute(statement)
    return cursor.fetchall()


def scalar(cursor: Any, statement: str) -> Any:
    rows = fetch_all(cursor, statement)
    assert len(rows) == 1 and len(rows[0]) == 1, rows
    return rows[0][0]


def drop_all_partitions(cursor: Any, table: str) -> None:
    """Drops every partition of an external table (metadata only; files are removed by the caller)."""
    for (spec,) in fetch_all(cursor, f"SHOW PARTITIONS {table}"):
        column, _, value = spec.partition("=")
        cursor.execute(f"ALTER TABLE {table} DROP IF EXISTS PARTITION ({column} = '{value}')")
    cursor.execute(f"REFRESH TABLE {table}")
