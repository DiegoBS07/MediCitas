"""``AnalyticsConfig`` from the environment (step 4.1, contracts C1 and C2)."""

import json
from pathlib import Path

import pytest

from medicitas_analytics.config import AnalyticsConfig, ConfigurationError, ExecutionSpace


def _connection(database: str, login: str, password: str = "secret-pw") -> str:
    return json.dumps({"conn_type": "postgres", "host": "db", "port": 5432, "schema": database,
                       "login": login, "password": password})


ENVIRON = {
    "AIRFLOW_CONN_OLTP_SCHEDULER": _connection("medicitas_scheduler", "sch_etl_extractor"),
    "AIRFLOW_CONN_OLTP_CATALOG": _connection("medicitas_catalog", "cat_etl_extractor"),
    "AIRFLOW_CONN_ANALYTICS_CONTROL": _connection("analytics_control", "analytics_control_app"),
    "ANALYTICS_LAKE_ROOT": "/lake",
    "SPARK_DRIVER_MEMORY": "2g",
    "SPARK_LOCAL_CORES": "4",
}


def test_defaults_to_main_space_and_its_paths() -> None:
    config = AnalyticsConfig.from_environment(environ=ENVIRON)

    assert config.space is ExecutionSpace.MAIN
    assert config.control_schema == "control"
    assert config.lake.raw_root == Path("/lake/main/raw")
    assert config.lake.incoming_batch("b1") == Path("/lake/main/raw/_incoming/b1")
    assert config.lake.raw_batch("clinics", "b1") == Path("/lake/main/raw/clinics/batch_id=b1")
    assert config.scheduler.dbname == "medicitas_scheduler"
    assert config.catalog.user == "cat_etl_extractor"
    assert (config.spark.driver_memory, config.spark.local_cores) == ("2g", 4)
    assert config.fault_point is None


@pytest.mark.parametrize(
    ("space", "schema", "warehouse"),
    [("main", "control", "medicitas_dw"), ("test", "control_test", "medicitas_dw_test"),
     ("perf", "control_perf", "medicitas_dw_perf")],
)
def test_each_space_has_its_own_control_schema_and_databases(space: str, schema: str, warehouse: str) -> None:
    config = AnalyticsConfig.from_environment(space=space, environ=ENVIRON)

    assert config.control_schema == schema
    assert config.space.warehouse_database == warehouse
    assert config.lake.space_root == Path("/lake") / space


def test_arguments_win_over_environment() -> None:
    environ = {**ENVIRON, "ANALYTICS_ENV": "perf", "MEDICITAS_FAULT_POINT": "extract.before_rename"}

    config = AnalyticsConfig.from_environment(space="test", fault_point="extract.after_n_rows:5", environ=environ)

    assert config.space is ExecutionSpace.TEST
    assert config.fault_point == "extract.after_n_rows:5"


def test_environment_selects_space_and_fault_point() -> None:
    environ = {**ENVIRON, "ANALYTICS_ENV": "test", "MEDICITAS_FAULT_POINT": "extract.before_rename"}

    config = AnalyticsConfig.from_environment(environ=environ)

    assert config.space is ExecutionSpace.TEST
    assert config.fault_point == "extract.before_rename"


def test_passwords_never_appear_in_repr() -> None:
    config = AnalyticsConfig.from_environment(environ=ENVIRON)

    assert "secret-pw" not in repr(config)


@pytest.mark.parametrize(
    "environ",
    [
        {k: v for k, v in ENVIRON.items() if k != "AIRFLOW_CONN_OLTP_SCHEDULER"},
        {**ENVIRON, "AIRFLOW_CONN_OLTP_CATALOG": "{not json"},
        {**ENVIRON, "ANALYTICS_ENV": "staging"},
        {**ENVIRON, "SPARK_LOCAL_CORES": "many"},
    ],
    ids=["missing-connection", "malformed-connection", "unknown-space", "invalid-cores"],
)
def test_invalid_environment_is_a_configuration_error(environ: dict[str, str]) -> None:
    with pytest.raises(ConfigurationError):
        AnalyticsConfig.from_environment(environ=environ)
