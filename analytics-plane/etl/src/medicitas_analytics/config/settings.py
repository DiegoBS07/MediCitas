"""``AnalyticsConfig``: the immutable settings of one pipeline process, read once from the
environment (decision D03.7; secrets only through the environment, D09.5).

Database connections reuse the Airflow connections the compose file defines in JSON form
(``AIRFLOW_CONN_OLTP_SCHEDULER``, ``AIRFLOW_CONN_OLTP_CATALOG``, ``AIRFLOW_CONN_ANALYTICS_CONTROL``),
so the jobs, the DAG and the tests share one source of credentials.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.config.spaces import ExecutionSpace

DEFAULT_LAKE_ROOT = "/opt/medicitas/lake"
DEFAULT_EXTRACT_ITERSIZE = 2_000
DEFAULT_EXTRACT_ROWS_PER_FILE = 100_000

SCHEDULER_CONNECTION_VARIABLE = "AIRFLOW_CONN_OLTP_SCHEDULER"
CATALOG_CONNECTION_VARIABLE = "AIRFLOW_CONN_OLTP_CATALOG"
CONTROL_CONNECTION_VARIABLE = "AIRFLOW_CONN_ANALYTICS_CONTROL"
THRIFT_CONNECTION_VARIABLE = "AIRFLOW_CONN_SPARK_THRIFT"
SPACE_VARIABLE = "ANALYTICS_ENV"
FAULT_POINT_VARIABLE = "MEDICITAS_FAULT_POINT"


class ConfigurationError(RuntimeError):
    """The environment does not describe a valid pipeline configuration."""


def _required(environ: Mapping[str, str], name: str) -> str:
    value = environ.get(name)
    if not value:
        raise ConfigurationError(f"environment variable {name} must be set")
    return value


@dataclass(frozen=True)
class PostgresConnection:
    """A PostgreSQL endpoint and login. ``repr`` never shows the password."""

    host: str
    port: int
    dbname: str
    user: str
    password: str

    @classmethod
    def from_airflow_json(cls, raw: str) -> PostgresConnection:
        """Parses an Airflow connection in JSON form (``schema`` is the database name)."""
        try:
            connection = json.loads(raw)
            return cls(
                host=connection["host"],
                port=int(connection["port"]),
                dbname=connection["schema"],
                user=connection["login"],
                password=connection["password"],
            )
        except (ValueError, KeyError, TypeError) as error:
            raise ConfigurationError(f"invalid Airflow connection JSON: {error}") from None

    def connect_kwargs(self, **options: Any) -> dict[str, Any]:
        """Keyword arguments for ``psycopg.connect``."""
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.dbname,
            "user": self.user,
            "password": self.password,
            **options,
        }

    def __repr__(self) -> str:
        return f"PostgresConnection({self.user}@{self.host}:{self.port}/{self.dbname})"


@dataclass(frozen=True)
class ThriftEndpoint:
    """The Spark Thrift Server (HiveServer2 protocol), from ``AIRFLOW_CONN_SPARK_THRIFT``. The
    publication jobs run their catalog statements there, so its metadata cache is invalidated by
    the same session Superset reads through (step 7.3)."""

    host: str
    port: int
    username: str

    @classmethod
    def from_airflow_json(cls, raw: str) -> ThriftEndpoint:
        try:
            connection = json.loads(raw)
            return cls(host=connection["host"], port=int(connection["port"]),
                       username=connection.get("login") or "medicitas-pipeline")
        except (ValueError, KeyError, TypeError) as error:
            raise ConfigurationError(f"invalid Airflow connection JSON: {error}") from None


@dataclass(frozen=True)
class SparkSettings:
    """Memory profile of the local Spark jobs (decision D07.8)."""

    driver_memory: str
    local_cores: int


@dataclass(frozen=True)
class AnalyticsConfig:
    space: ExecutionSpace
    lake: LakePaths
    scheduler: PostgresConnection
    catalog: PostgresConnection
    control: PostgresConnection
    spark: SparkSettings
    fault_point: str | None = None
    extract_itersize: int = DEFAULT_EXTRACT_ITERSIZE
    extract_rows_per_file: int = DEFAULT_EXTRACT_ROWS_PER_FILE
    thrift: ThriftEndpoint | None = None

    @property
    def control_schema(self) -> str:
        return self.space.control_schema

    def require_thrift(self) -> ThriftEndpoint:
        if self.thrift is None:
            raise ConfigurationError(f"environment variable {THRIFT_CONNECTION_VARIABLE} must be set")
        return self.thrift

    @classmethod
    def from_environment(
        cls,
        space: str | None = None,
        fault_point: str | None = None,
        environ: Mapping[str, str] | None = None,
    ) -> AnalyticsConfig:
        """Builds the configuration. Explicit arguments (the job's ``--env`` / ``--fault-point``)
        win over ``ANALYTICS_ENV`` / ``MEDICITAS_FAULT_POINT``; the space defaults to ``main``."""
        environ = os.environ if environ is None else environ
        try:
            resolved_space = ExecutionSpace.parse(space or environ.get(SPACE_VARIABLE) or ExecutionSpace.MAIN.value)
            local_cores = int(environ.get("SPARK_LOCAL_CORES") or 2)
        except ValueError as error:
            raise ConfigurationError(str(error)) from None
        lake_root = Path(environ.get("ANALYTICS_LAKE_ROOT") or DEFAULT_LAKE_ROOT)
        return cls(
            space=resolved_space,
            lake=LakePaths.for_space(lake_root, resolved_space),
            scheduler=PostgresConnection.from_airflow_json(_required(environ, SCHEDULER_CONNECTION_VARIABLE)),
            catalog=PostgresConnection.from_airflow_json(_required(environ, CATALOG_CONNECTION_VARIABLE)),
            control=PostgresConnection.from_airflow_json(_required(environ, CONTROL_CONNECTION_VARIABLE)),
            spark=SparkSettings(
                driver_memory=environ.get("SPARK_DRIVER_MEMORY") or "1g",
                local_cores=local_cores,
            ),
            fault_point=fault_point or environ.get(FAULT_POINT_VARIABLE) or None,
            thrift=ThriftEndpoint.from_airflow_json(environ[THRIFT_CONNECTION_VARIABLE])
            if environ.get(THRIFT_CONNECTION_VARIABLE) else None,
        )
