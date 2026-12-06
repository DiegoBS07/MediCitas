"""Fixtures shared by the integration tests of the analytics plane.

OLTP logins come from the same Airflow connections the pipeline uses (``AIRFLOW_CONN_OLTP_*``,
parsed by ``PostgresConnection``), so the tests exercise exactly the extractor's credentials and
session defaults. Every connection is autocommit: a failing statement never leaves the session
aborted, and tests that write open explicit transactions.

Extraction tests run in the ``test`` execution space (contract C1): ``clean_test_space`` empties
its control schema and its raw zone before each test, and refuses to touch any other space.
"""

from __future__ import annotations

import os
import shutil
from collections.abc import Callable, Iterator
from dataclasses import replace

import psycopg
import pytest
from psycopg import sql

from medicitas_analytics.application.extract_batch import ExtractBatch
from medicitas_analytics.application.validate_raw_batch import ValidateRawBatch
from medicitas_analytics.config import AnalyticsConfig, ExecutionSpace, PostgresConnection
from medicitas_analytics.infrastructure.control import ControlRepository
from medicitas_analytics.infrastructure.raw import RawBatchInspector
from medicitas_analytics.jobs.common import LAKE_UMASK
from medicitas_analytics.jobs.extract import build_extract_batch
from medicitas_analytics.jobs.validate_raw import build_validate_raw_batch

APPLICATION_NAME = "medicitas-analytics-tests"

# Child tables first (foreign keys of contract C5).
CONTROL_TABLES = ("extraction_checkpoint", "warehouse_apply", "publication_partition", "run_metrics",
                  "publication", "raw_batch", "pipeline_lease")

# Small cursor pages and parts, so every test also crosses page and part boundaries.
TEST_ITERSIZE = 100
TEST_ROWS_PER_FILE = 1_000


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} must be set for the integration tests")
    return value


def connect(settings: PostgresConnection) -> psycopg.Connection:
    return psycopg.connect(**settings.connect_kwargs(autocommit=True, connect_timeout=10,
                                                     application_name=APPLICATION_NAME))


def _open(settings: PostgresConnection) -> Iterator[psycopg.Connection]:
    with connect(settings) as connection:
        yield connection


@pytest.fixture(scope="session", autouse=True)
def lake_umask() -> None:
    """Same file mode as the job entry points (group-writable lake)."""
    os.umask(LAKE_UMASK)


# -- OLTP connections -----------------------------------------------------------------------------
@pytest.fixture(scope="session")
def scheduler_extractor_settings() -> PostgresConnection:
    return PostgresConnection.from_airflow_json(_required("AIRFLOW_CONN_OLTP_SCHEDULER"))


@pytest.fixture(scope="session")
def catalog_extractor_settings() -> PostgresConnection:
    return PostgresConnection.from_airflow_json(_required("AIRFLOW_CONN_OLTP_CATALOG"))


@pytest.fixture(scope="session")
def scheduler_runtime_settings(scheduler_extractor_settings: PostgresConnection) -> PostgresConnection:
    """The scheduler service login (``sch_app``), which only acts through ``SET ROLE`` to an
    actor role inside a tenant-scoped transaction, exactly as the service does."""
    return replace(scheduler_extractor_settings, user="sch_app", password=_required("SCH_DB_APP_PASSWORD"))


@pytest.fixture
def scheduler_extractor(scheduler_extractor_settings: PostgresConnection) -> Iterator[psycopg.Connection]:
    """``sch_etl_extractor`` on ``medicitas_scheduler``."""
    yield from _open(scheduler_extractor_settings)


@pytest.fixture
def catalog_extractor(catalog_extractor_settings: PostgresConnection) -> Iterator[psycopg.Connection]:
    """``cat_etl_extractor`` on ``medicitas_catalog``."""
    yield from _open(catalog_extractor_settings)


@pytest.fixture
def scheduler_runtime(scheduler_runtime_settings: PostgresConnection) -> Iterator[psycopg.Connection]:
    yield from _open(scheduler_runtime_settings)


@pytest.fixture
def scheduler_runtime_factory(
    scheduler_runtime_settings: PostgresConnection,
) -> Iterator[Callable[[], psycopg.Connection]]:
    """Opens additional ``sch_app`` connections (concurrency tests); all closed at teardown."""
    opened: list[psycopg.Connection] = []

    def factory() -> psycopg.Connection:
        connection = connect(scheduler_runtime_settings)
        opened.append(connection)
        return connection

    yield factory
    for connection in opened:
        connection.close()


# -- test execution space -------------------------------------------------------------------------
@pytest.fixture(scope="session")
def test_config() -> AnalyticsConfig:
    environ = {key: value for key, value in os.environ.items() if key != "MEDICITAS_FAULT_POINT"}
    config = AnalyticsConfig.from_environment(space=ExecutionSpace.TEST.value, environ=environ)
    return replace(config, extract_itersize=TEST_ITERSIZE, extract_rows_per_file=TEST_ROWS_PER_FILE)


@pytest.fixture
def clean_test_space(test_config: AnalyticsConfig) -> AnalyticsConfig:
    """Empties the ``test`` control schema and raw zone. Never touches ``main`` or ``perf``."""
    assert test_config.space is ExecutionSpace.TEST and test_config.control_schema == "control_test"
    with connect(test_config.control) as connection, connection.transaction():
        for table in CONTROL_TABLES:
            connection.execute(sql.SQL("DELETE FROM {}").format(sql.Identifier(test_config.control_schema, table)))

    raw_root = test_config.lake.raw_root
    assert raw_root.parts[-2:] == ("test", "raw")
    for entry in raw_root.iterdir():
        if entry == test_config.lake.incoming_root:
            for leftover in entry.iterdir():
                shutil.rmtree(leftover)
        else:
            shutil.rmtree(entry)
    return test_config


@pytest.fixture
def control(clean_test_space: AnalyticsConfig) -> ControlRepository:
    return ControlRepository(clean_test_space.control, clean_test_space.control_schema)


@pytest.fixture
def extractor(clean_test_space: AnalyticsConfig) -> ExtractBatch:
    return build_extract_batch(clean_test_space)


@pytest.fixture
def validator(clean_test_space: AnalyticsConfig) -> ValidateRawBatch:
    return build_validate_raw_batch(clean_test_space)


@pytest.fixture
def inspector(clean_test_space: AnalyticsConfig) -> RawBatchInspector:
    return RawBatchInspector(clean_test_space.lake)
