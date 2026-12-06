"""Orchestration: pipeline lease, fixture batches and real DAG runs through the Airflow REST API
(steps 8.1–8.7; decisions D06.2–D06.7, precision P1; E2-6, E2-4, CA2, CA3, CA4).

The DAG runs use the ``test`` space (``env=test``): the same code and scheduler as ``main``, isolated
data (C1). Each run is triggered with ``POST /api/v2/dags/{dag_id}/dagRuns`` and followed until it
finishes; the evidence is read from Airflow (task states, tries) and from the control database.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
import requests
from oltp_support import extract_and_validate
from psycopg import sql
from psycopg.rows import dict_row
from thrift_support import fetch_all, scalar, thrift_cursor
from warehouse_support import output, reset_test_warehouse, run_python_job

from medicitas_analytics.application.extract_batch import ExtractBatch
from medicitas_analytics.application.validate_raw_batch import ValidateRawBatch
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.domain.batches import BatchStatus, ExtractionMode
from medicitas_analytics.domain.manifest import MANIFEST_FILE_NAME
from medicitas_analytics.domain.sources import ALL_SOURCES
from medicitas_analytics.infrastructure.control import ControlRepository
from medicitas_analytics.infrastructure.control.lease import LeaseError, PipelineLease
from medicitas_analytics.jobs.orchestration import DAG_ID

RUN_TIMEOUT_SECONDS = 1500
FINISHED = {"success", "failed"}


@pytest.fixture
def clean_space(clean_test_space: AnalyticsConfig) -> Iterator[AnalyticsConfig]:
    reset_test_warehouse(clean_test_space)
    yield clean_test_space


# -- lease (D06.4) ----------------------------------------------------------------------------------
@pytest.mark.e2("E2-6")
def test_only_one_run_holds_the_lease_until_it_releases_or_expires(clean_space: AnalyticsConfig) -> None:
    """Preparation: two runs compete for the lease of the test space. Expected: the second is refused
    while the first holds it (and cannot write: verify raises); after release, or after the lease
    expires, the second takes it. The recovery refuses to start while another run holds it."""
    lease = PipelineLease(clean_space.control, clean_space.control_schema)
    assert lease.acquire("run-a") and lease.acquire("run-a")  # re-entrant for its owner
    assert not lease.acquire("run-b")
    lease.verify("run-a")
    with pytest.raises(LeaseError):
        lease.verify("run-b")
    with pytest.raises(LeaseError):
        lease.verify_free_or_owned("run-b")
    assert not lease.release("run-b") and lease.release("run-a")
    assert lease.acquire("run-b") and lease.release("run-b")

    short = PipelineLease(clean_space.control, clean_space.control_schema, ttl=timedelta(seconds=1))
    assert short.acquire("run-dead")
    time.sleep(2)
    assert short.acquire("run-next") and short.holder() == "run-next"


@pytest.mark.e2("E2-6")
def test_a_job_refuses_to_write_without_the_lease_of_its_run(clean_space: AnalyticsConfig) -> None:
    """A job started by the DAG for a run that does not hold the lease exits 3 (not retryable)."""
    environment = {**os.environ, "MEDICITAS_LEASE_OWNER": "run-without-lease"}
    result = subprocess.run([sys.executable, "-m", "medicitas_analytics.jobs.gc_publications", "--env", "test"],
                            env=environment, capture_output=True, text=True, timeout=300)

    assert result.returncode == 3, result.stdout[-2000:] + result.stderr[-2000:]
    assert "does not hold the pipeline lease" in result.stdout + result.stderr


# -- fixture batches (step 8.3) ---------------------------------------------------------------------
def _fixture_from(config: AnalyticsConfig, batch_id: str, target: Path) -> str:
    """Turns an extracted batch into a fixture batch folder (same files, fixture id and mode)."""
    fixture_id = "fixture-20261206T000000Z-1"
    for spec in ALL_SOURCES:
        source = spec.source.value
        destination = target / fixture_id / source
        shutil.copytree(config.lake.raw_batch(source, batch_id), destination)
        manifest_path = destination / MANIFEST_FILE_NAME
        manifest = json.loads(manifest_path.read_text("utf-8"))
        manifest.update({"batch_id": fixture_id, "mode": "fixture"})
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", "utf-8")
    return fixture_id


@pytest.mark.e2("E2-6")
@pytest.mark.ca("CA3")
def test_fixture_batches_are_registered_once_and_validated_like_extracted_ones(
    clean_space: AnalyticsConfig, control: ControlRepository, extractor: ExtractBatch, validator: ValidateRawBatch,
) -> None:
    """Preparation: a prepared batch folder (fixture id, C3 manifest in every source). Expected: the
    registration copies it to the raw zone as COMPLETE and validate_raw makes it VALIDATED; registering
    the folder again skips it; the main space refuses fixtures (exit 2)."""
    batch_id = extract_and_validate(extractor, validator, ExtractionMode.INITIAL)
    folder = clean_space.lake.space_root / "fixtures-it"
    shutil.rmtree(folder, ignore_errors=True)
    fixture_id = _fixture_from(clean_space, batch_id, folder)
    try:
        first = run_python_job("medicitas_analytics.jobs.register_fixtures", "--fixture-path", str(folder))
        assert first.returncode == 0, output(first)[-3000:]
        assert control.get_batch(fixture_id).status is BatchStatus.COMPLETE
        validated = run_python_job("medicitas_analytics.jobs.validate_raw", "--batch-id", fixture_id)
        assert validated.returncode == 0, output(validated)[-3000:]
        assert control.get_batch(fixture_id).status is BatchStatus.VALIDATED

        again = run_python_job("medicitas_analytics.jobs.register_fixtures", "--fixture-path", str(folder))
        assert again.returncode == 0 and f'"skipped": ["{fixture_id}"]' in output(again)
    finally:
        shutil.rmtree(folder, ignore_errors=True)

    refused = subprocess.run([sys.executable, "-m", "medicitas_analytics.jobs.register_fixtures", "--env", "main",
                              "--fixture-path", "/tmp"], capture_output=True, text=True, timeout=120)
    assert refused.returncode == 2 and "not allowed in the main space" in refused.stdout + refused.stderr


# -- DAG runs through the REST API (step 8.7) --------------------------------------------------------
class Airflow:
    def __init__(self) -> None:
        self.base = os.environ["AIRFLOW_API_URL"]
        token = requests.post(f"{self.base}/auth/token", json={
            "username": os.environ["AIRFLOW_ADMIN_USERNAME"], "password": os.environ["AIRFLOW_ADMIN_PASSWORD"]},
            timeout=30)
        token.raise_for_status()
        self.session = requests.Session()
        self.session.headers["Authorization"] = f"Bearer {token.json()['access_token']}"

    def call(self, method: str, path: str, **kwargs: Any) -> Any:
        response = self.session.request(method, f"{self.base}/api/v2{path}", timeout=60, **kwargs)
        assert response.status_code < 300, (response.status_code, response.text[:2000])
        return response.json() if response.content else None

    def is_paused(self) -> bool:
        return self.call("GET", f"/dags/{DAG_ID}")["is_paused"]

    def set_paused(self, paused: bool) -> None:
        self.call("PATCH", f"/dags/{DAG_ID}", json={"is_paused": paused})

    def trigger(self, run_id: str, conf: dict[str, Any]) -> None:
        self.call("POST", f"/dags/{DAG_ID}/dagRuns", json={"dag_run_id": run_id, "logical_date": None, "conf": conf})

    def run(self, run_id: str) -> dict[str, Any]:
        return self.call("GET", f"/dags/{DAG_ID}/dagRuns/{run_id}")

    def wait(self, run_id: str) -> dict[str, Any]:
        deadline = time.monotonic() + RUN_TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            run = self.run(run_id)
            if run["state"] in FINISHED:
                return run
            time.sleep(10)
        raise AssertionError(f"DAG run {run_id} did not finish in {RUN_TIMEOUT_SECONDS} s")

    def tasks(self, run_id: str) -> dict[str, dict[str, Any]]:
        items = self.call("GET", f"/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances", params={"limit": 100})
        return {item["task_id"]: item for item in items["task_instances"]}


@pytest.fixture(scope="module")
def airflow() -> Iterator[Airflow]:
    """Unpauses the DAG for the module (manual runs only start when it is unpaused) and restores it."""
    client = Airflow()
    was_paused = client.is_paused()
    client.set_paused(False)
    yield client
    client.set_paused(was_paused)


def _run_id(label: str) -> str:
    return f"it_{label}_{datetime.now():%Y%m%dT%H%M%S}"


def _metrics(config: AnalyticsConfig, run_id: str) -> dict[str, Any] | None:
    with psycopg.connect(**config.control.connect_kwargs(autocommit=True, connect_timeout=10)) as connection, \
            connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(sql.SQL("SELECT * FROM {} WHERE run_id = %s").format(
            sql.Identifier(config.control_schema, "run_metrics")), (run_id,))
        return cursor.fetchone()


@pytest.mark.slow
@pytest.mark.e2("E2-6")
@pytest.mark.ca("CA4")
def test_a_data_failure_fails_its_task_without_retries_and_is_recorded(
    clean_space: AnalyticsConfig, airflow: Airflow,
) -> None:
    """Preparation: a run with an invalid input (mode=fixture, a folder that does not exist).
    Expected: register_fixture_batches fails on its first try (data error: no retries), every
    dependent phase is upstream_failed, the run is failed, and the teardowns still record the run as
    FAILED in run_metrics and release the lease. Requirement: E2-6 (fallas visibles, dependencias)."""
    run_id = _run_id("data_failure")
    airflow.trigger(run_id, {"mode": "fixture", "env": "test", "fixture_path": "/opt/medicitas/lake/test/missing"})

    run = airflow.wait(run_id)
    tasks = airflow.tasks(run_id)

    assert run["state"] == "failed"
    register = tasks["register_fixture_batches"]
    assert (register["state"], register["try_number"]) == ("failed", 1)
    for task_id in ("validate_fixture_batches", "spark_stage_batch", "spark_publish", "gc_publications"):
        assert tasks[task_id]["state"] == "upstream_failed", task_id
    assert tasks["record_run_metrics"]["state"] == "success"
    assert tasks["release_pipeline_lease"]["state"] == "success"
    metrics = _metrics(clean_space, run_id)
    assert metrics["status"] == "FAILED" and metrics["finished_at"] is not None
    assert PipelineLease(clean_space.control, clean_space.control_schema).holder() is None


@pytest.mark.slow
@pytest.mark.e2("E2-6")
@pytest.mark.e2("E2-4")
@pytest.mark.ca("CA2")
def test_a_manual_run_with_a_transient_failure_retries_and_publishes(
    clean_space: AnalyticsConfig, airflow: Airflow,
) -> None:
    """Preparation: a manual REST trigger with parameters (initial load of the OLTP into the test space)
    and fault_point=stage.after_write, which the DAG passes on the first try only. Expected: the
    staging fails once and its retry succeeds; every later phase succeeds; the view of the test space
    shows every staged appointment; run_metrics is complete (SUCCESS, counters, publication,
    durations). Requirement: E2-6 (parámetros, reintentos), CA2 (carga inicial completa)."""
    run_id = _run_id("initial_retry")
    airflow.trigger(run_id, {"mode": "initial", "env": "test", "fault_point": "stage.after_write"})

    run = airflow.wait(run_id)
    tasks = airflow.tasks(run_id)

    assert run["state"] == "success", {k: v["state"] for k, v in tasks.items()}
    assert (tasks["spark_stage_batch"]["state"], tasks["spark_stage_batch"]["try_number"]) == ("success", 2)
    assert tasks["register_fixture_batches"]["state"] == "skipped"
    metrics = _metrics(clean_space, run_id)
    assert metrics["status"] == "SUCCESS" and metrics["publication_id"] is not None
    assert metrics["rows_inserted"] == metrics["rows_valid"] > 0
    assert {"stage_batch", "build_dimensions", "build_facts"} <= set(metrics["task_durations"])
    with thrift_cursor() as cursor:
        assert scalar(cursor, "SELECT count(*) FROM medicitas_dw_test.v_appointment_analytics") == metrics["rows_valid"]


@pytest.mark.slow
@pytest.mark.e2("E2-6")
@pytest.mark.ca("CA3")
def test_simultaneous_triggers_run_one_after_the_other_and_a_period_is_reprocessed(
    clean_space: AnalyticsConfig, airflow: Airflow,
) -> None:
    """Preparation: an initial and an incremental run are triggered at the same time; then a reprocess
    of every published month. Expected: the second run waits (max_active_runs=1) and starts after the
    first ends, both succeed and the lease is never held twice; the reprocess (no extraction, no code
    change) completes a publication with mode reprocess and leaves the same appointments visible.
    Requirement: E2-6 (concurrencia, reproceso de un periodo sin editar el código), D06.4, P1, CA3."""
    first, second = _run_id("initial"), _run_id("incremental")
    airflow.trigger(first, {"mode": "initial", "env": "test"})
    airflow.trigger(second, {"mode": "incremental", "env": "test"})

    runs = [airflow.wait(first), airflow.wait(second)]

    assert [run["state"] for run in runs] == ["success", "success"]
    assert runs[1]["start_date"] >= runs[0]["end_date"]
    with thrift_cursor() as cursor:
        before = scalar(cursor, "SELECT count(*) FROM medicitas_dw_test.v_appointment_analytics")
        months = [row[0] for row in fetch_all(
            cursor, "SELECT DISTINCT scheduled_month FROM medicitas_dw_test.fact_appointment ORDER BY 1")]

    reprocess = _run_id("reprocess")
    airflow.trigger(reprocess, {"mode": "reprocess", "env": "test", "period_from": months[0], "period_to": months[-1]})
    run = airflow.wait(reprocess)

    assert run["state"] == "success", {k: v["state"] for k, v in airflow.tasks(reprocess).items()}
    assert airflow.tasks(reprocess)["extract_batch"]["state"] == "skipped"
    metrics = _metrics(clean_space, reprocess)
    with psycopg.connect(**clean_space.control.connect_kwargs(autocommit=True)) as connection:
        mode, status = connection.execute(sql.SQL("SELECT mode, status FROM {} WHERE publication_id = %s").format(
            sql.Identifier(clean_space.control_schema, "publication")), (metrics["publication_id"],)).fetchone()
    assert (mode, status) == ("reprocess", "COMPLETED")
    assert metrics["partitions_affected"] == len(months)
    with thrift_cursor() as cursor:
        assert scalar(cursor, "SELECT count(*) FROM medicitas_dw_test.v_appointment_analytics") == before
