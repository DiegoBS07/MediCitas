"""Emptying of the ``test`` execution space (contract C1), shared by the integration and acceptance
tests: control schema ``control_test`` and the raw zone of ``lake/test``. Never touches ``main`` or
``perf``; the warehouse side is ``warehouse_support.reset_test_warehouse``."""

from __future__ import annotations

import shutil

import psycopg
from psycopg import sql

from medicitas_analytics.config import AnalyticsConfig, ExecutionSpace, PostgresConnection

APPLICATION_NAME = "medicitas-analytics-tests"

# Child tables first (foreign keys of contract C5).
CONTROL_TABLES = ("extraction_checkpoint", "warehouse_apply", "publication_partition", "run_metrics",
                  "publication", "raw_batch", "pipeline_lease")


def connect(settings: PostgresConnection) -> psycopg.Connection:
    return psycopg.connect(**settings.connect_kwargs(autocommit=True, connect_timeout=10,
                                                     application_name=APPLICATION_NAME))


def empty_test_space(config: AnalyticsConfig) -> None:
    """Deletes every control row of the ``test`` space and its raw batches (``_incoming`` kept)."""
    assert config.space is ExecutionSpace.TEST and config.control_schema == "control_test"
    with connect(config.control) as connection, connection.transaction():
        for table in CONTROL_TABLES:
            connection.execute(sql.SQL("DELETE FROM {}").format(sql.Identifier(config.control_schema, table)))

    raw_root = config.lake.raw_root
    assert raw_root.parts[-2:] == ("test", "raw")
    for entry in raw_root.iterdir():
        if entry == config.lake.incoming_root:
            for leftover in entry.iterdir():
                shutil.rmtree(leftover)
        else:
            shutil.rmtree(entry)
