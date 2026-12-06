"""Connections to the OLTP shared by the integration tests of the analytics plane.

The extraction logins come from the same Airflow connections the pipeline uses
(``AIRFLOW_CONN_OLTP_SCHEDULER`` / ``AIRFLOW_CONN_OLTP_CATALOG``, JSON form), so the tests exercise
exactly the credentials and session defaults of the extractor. Every connection is autocommit:
a statement that fails never leaves the session in an aborted transaction, and tests that write
open an explicit transaction that is always rolled back.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from dataclasses import dataclass, replace

import psycopg
import pytest

APPLICATION_NAME = "medicitas-analytics-tests"


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Environment variable {name} must be set for the integration tests")
    return value


@dataclass(frozen=True)
class PostgresSettings:
    host: str
    port: int
    dbname: str
    user: str
    password: str

    @classmethod
    def from_airflow_connection(cls, variable: str) -> PostgresSettings:
        """Reads an Airflow connection in JSON form (``schema`` is the database name)."""
        connection = json.loads(_required(variable))
        return cls(
            host=connection["host"],
            port=int(connection["port"]),
            dbname=connection["schema"],
            user=connection["login"],
            password=connection["password"],
        )

    def connect(self) -> psycopg.Connection:
        return psycopg.connect(
            host=self.host,
            port=self.port,
            dbname=self.dbname,
            user=self.user,
            password=self.password,
            autocommit=True,
            connect_timeout=10,
            application_name=APPLICATION_NAME,
        )


def _open(settings: PostgresSettings) -> Iterator[psycopg.Connection]:
    with settings.connect() as connection:
        yield connection


@pytest.fixture(scope="session")
def scheduler_extractor_settings() -> PostgresSettings:
    return PostgresSettings.from_airflow_connection("AIRFLOW_CONN_OLTP_SCHEDULER")


@pytest.fixture(scope="session")
def catalog_extractor_settings() -> PostgresSettings:
    return PostgresSettings.from_airflow_connection("AIRFLOW_CONN_OLTP_CATALOG")


@pytest.fixture
def scheduler_extractor(scheduler_extractor_settings: PostgresSettings) -> Iterator[psycopg.Connection]:
    """``sch_etl_extractor`` on ``medicitas_scheduler``."""
    yield from _open(scheduler_extractor_settings)


@pytest.fixture
def catalog_extractor(catalog_extractor_settings: PostgresSettings) -> Iterator[psycopg.Connection]:
    """``cat_etl_extractor`` on ``medicitas_catalog``."""
    yield from _open(catalog_extractor_settings)


@pytest.fixture
def scheduler_runtime(scheduler_extractor_settings: PostgresSettings) -> Iterator[psycopg.Connection]:
    """The scheduler service login (``sch_app``), which only acts through ``SET ROLE`` to an
    actor role inside a tenant-scoped transaction, exactly as the service does."""
    settings = replace(scheduler_extractor_settings, user="sch_app", password=_required("SCH_DB_APP_PASSWORD"))
    yield from _open(settings)
