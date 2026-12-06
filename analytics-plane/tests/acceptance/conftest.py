"""Fixtures of the acceptance tests CA1–CA8 + SCD2 (step 10.4; decisions D10.1–D10.3).

The acceptance tests drive the running stack exactly as an operator would: DAG runs through the
Airflow REST API, queries through the Spark Thrift Server, operations through the API gateway. They
reuse the integration helpers (``tests/integration``), put on the import path here.

The control set (``tests/fixtures/control``) is loaded once per session into the ``test`` space with
three DAG runs ``{"mode": "fixture", "env": "test"}``, one batch each and in order, as
``expected/control-walkthrough.md`` assumes. Tests that need other data in the ``test`` space (CA2)
empty it; the next control-set test notices and loads the set again.
"""

from __future__ import annotations

import os
import shutil
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integration"))

from airflow_support import Airflow  # noqa: E402
from space_support import connect, empty_test_space  # noqa: E402
from warehouse_support import reset_test_warehouse  # noqa: E402

from medicitas_analytics.config import AnalyticsConfig, ExecutionSpace  # noqa: E402
from medicitas_analytics.jobs.common import LAKE_UMASK  # noqa: E402

TESTS_ROOT = Path(__file__).resolve().parents[1]
CONTROL_BATCHES = TESTS_ROOT / "fixtures" / "control" / "batches"
EXPECTED_FILE = TESTS_ROOT / "expected" / "indicators.yaml"
FIXTURE_FOLDER = "fixtures-control"


@pytest.fixture(scope="session", autouse=True)
def lake_umask() -> None:
    """Same file mode as the job entry points (group-writable lake)."""
    os.umask(LAKE_UMASK)


@pytest.fixture(scope="session")
def test_config() -> AnalyticsConfig:
    environ = {key: value for key, value in os.environ.items() if key != "MEDICITAS_FAULT_POINT"}
    return AnalyticsConfig.from_environment(space=ExecutionSpace.TEST.value, environ=environ)


@pytest.fixture(scope="session")
def main_config() -> AnalyticsConfig:
    environ = {key: value for key, value in os.environ.items() if key != "MEDICITAS_FAULT_POINT"}
    return AnalyticsConfig.from_environment(space=ExecutionSpace.MAIN.value, environ=environ)


@pytest.fixture(scope="session")
def expected() -> dict[str, Any]:
    """The hand-derived expectation of the control set (step 10.2)."""
    return yaml.safe_load(EXPECTED_FILE.read_text("utf-8"))


@pytest.fixture(scope="session")
def airflow() -> Iterator[Airflow]:
    """Unpauses the DAG for the session (manual runs only start when it is unpaused) and restores it."""
    client = Airflow()
    was_paused = client.is_paused()
    client.set_paused(False)
    yield client
    client.set_paused(was_paused)


def run_id(label: str) -> str:
    return f"acc_{label}_{datetime.now():%Y%m%dT%H%M%S%f}"


def trigger_and_wait(airflow: Airflow, label: str, conf: dict[str, Any]) -> str:
    """One DAG run that must succeed; returns its run id (also the run_id of run_metrics)."""
    identifier = run_id(label)
    airflow.trigger(identifier, conf)
    run = airflow.wait(identifier)
    failed = {task: item["state"] for task, item in airflow.tasks(identifier).items()
              if item["state"] not in ("success", "skipped")}
    assert run["state"] == "success", (identifier, failed)
    return identifier


@dataclass(frozen=True)
class ControlSetState:
    config: AnalyticsConfig
    runs: dict[str, str]  # batch id → DAG run id that applied it


class ControlSetLoader:
    """Loads the control set into the ``test`` space through the DAG, once, and again only when
    another test replaced the contents of the space."""

    def __init__(self, config: AnalyticsConfig, airflow: Airflow, batch_ids: list[str]) -> None:
        self._config = config
        self._airflow = airflow
        self._batch_ids = batch_ids
        self._state: ControlSetState | None = None

    def ensure(self) -> ControlSetState:
        if self._state is None or not self._still_loaded():
            self._state = self._load()
        return self._state

    def _still_loaded(self) -> bool:
        """The three batches are PUBLISHED and nothing but control-set batches was applied since."""
        with connect(self._config.control) as connection:
            rows = connection.execute(
                f"SELECT b.batch_id, a.status FROM {self._config.control_schema}.raw_batch b "
                f"LEFT JOIN {self._config.control_schema}.warehouse_apply a USING (batch_id)").fetchall()
        applied = {batch_id: status for batch_id, status in rows}
        return all(applied.get(batch_id) == "PUBLISHED" for batch_id in self._batch_ids) \
            and all(batch_id.startswith("fixture-") for batch_id in applied)

    def _load(self) -> ControlSetState:
        empty_test_space(self._config)
        reset_test_warehouse(self._config)
        root = self._config.lake.space_root / FIXTURE_FOLDER
        shutil.rmtree(root, ignore_errors=True)
        runs: dict[str, str] = {}
        for batch_id in self._batch_ids:
            folder = root / batch_id
            shutil.copytree(CONTROL_BATCHES / batch_id, folder / batch_id)
            runs[batch_id] = trigger_and_wait(self._airflow, "control", {
                "mode": "fixture", "env": "test", "fixture_path": str(folder)})
        return ControlSetState(self._config, runs)


@pytest.fixture(scope="session")
def control_set_loader(test_config: AnalyticsConfig, airflow: Airflow,
                       expected: dict[str, Any]) -> ControlSetLoader:
    return ControlSetLoader(test_config, airflow, list(expected["batches"]))


@pytest.fixture
def control_set(control_set_loader: ControlSetLoader) -> ControlSetState:
    """The control set published in the ``test`` space (loaded through the DAG if needed)."""
    return control_set_loader.ensure()
