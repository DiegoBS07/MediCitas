"""Staging of a real batch through the real adapters (steps 5.3–5.7; decisions D03.1, D03.4,
D03.6, D03.8; E2-5, CA5).

Each test extracts and validates an initial batch of the OLTP into the ``test`` space, runs the
staging job in its own process (as Airflow will: ``spark-submit`` with the Hive catalog), and checks
the result where Superset will read it: through the Spark Thrift Server.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from collections.abc import Iterator, Sequence
from pathlib import Path

import psycopg
import pytest
from oltp_support import extract_and_validate
from psycopg import sql
from psycopg.rows import dict_row
from thrift_support import drop_all_partitions, scalar, thrift_cursor

import medicitas_analytics.jobs.stage_batch as stage_job
from medicitas_analytics.application.extract_batch import ExtractBatch
from medicitas_analytics.application.validate_raw_batch import ValidateRawBatch
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.domain.batches import ApplyStatus, ExtractionMode
from medicitas_analytics.domain.schemas import QUARANTINE_TABLE, STAGING_TABLES
from medicitas_analytics.infrastructure.control import ControlRepository

STAGE_DATABASE = "medicitas_stage_test"
ALL_TABLES = (*STAGING_TABLES.values(), QUARANTINE_TABLE)
JOB_TIMEOUT_SECONDS = 600


@pytest.fixture
def clean_stage_space(clean_test_space: AnalyticsConfig) -> Iterator[AnalyticsConfig]:
    """Besides the control schema and raw zone: every staging partition of the test space
    (catalog entries and directories)."""
    assert clean_test_space.space.staging_database == STAGE_DATABASE
    with thrift_cursor() as cursor:
        for table in ALL_TABLES:
            drop_all_partitions(cursor, f"{STAGE_DATABASE}.{table}")
    lake = clean_test_space.lake
    for directory in [*(lake.staging_table(table) for table in STAGING_TABLES.values()), lake.quarantine_root]:
        assert directory.parts[-3:-1] in (("test", "staging"), ("lake", "test")), directory
        for partition in directory.glob("batch_id=*"):
            shutil.rmtree(partition)
    yield clean_test_space


def _run_stage_job(*args: str) -> subprocess.CompletedProcess[str]:
    """spark-submit of the installed job module, in local mode, exactly as the DAG will run it."""
    environment = {key: value for key, value in os.environ.items() if key != "MEDICITAS_FAULT_POINT"}
    spark_submit = Path(sys.executable).with_name("spark-submit")
    command = [str(spark_submit) if spark_submit.exists() else "spark-submit",
               "--master", f"local[{environment.get('SPARK_LOCAL_CORES', '2')}]",
               "--driver-memory", environment.get("SPARK_DRIVER_MEMORY", "1g"),
               stage_job.__file__, "--env", "test", *args]
    return subprocess.run(command, env=environment, capture_output=True, text=True, timeout=JOB_TIMEOUT_SECONDS)


def _output(result: subprocess.CompletedProcess[str]) -> str:
    """The job logs JSON lines to stdout; Spark writes to stderr."""
    return result.stdout + result.stderr


def _assert_ok(result: subprocess.CompletedProcess[str]) -> None:
    assert result.returncode == 0, _output(result)[-4000:]


def _control_connection(config: AnalyticsConfig) -> psycopg.Connection:
    return psycopg.connect(**config.control.connect_kwargs(autocommit=True, connect_timeout=10))


def _run_metrics(config: AnalyticsConfig, run_id: str) -> dict:
    with _control_connection(config) as connection, connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(sql.SQL("SELECT * FROM {} WHERE run_id = %s").format(
            sql.Identifier(config.control_schema, "run_metrics")), (run_id,))
        row = cursor.fetchone()
    assert row is not None, f"no run_metrics row for {run_id}"
    return row


def _partition_counts(cursor, batch_id: str) -> dict[str, int]:
    counts = {}
    for table in ALL_TABLES:
        cursor.execute(f"REFRESH TABLE {STAGE_DATABASE}.{table}")
        counts[table] = scalar(cursor, f"SELECT count(*) FROM {STAGE_DATABASE}.{table} WHERE batch_id = '{batch_id}'")
    return counts


def _partition_files(config: AnalyticsConfig, batch_id: str) -> dict[str, Sequence[str]]:
    lake = config.lake
    locations = {table: lake.staging_partition(table, batch_id) for table in STAGING_TABLES.values()}
    locations[QUARANTINE_TABLE] = lake.quarantine_partition(batch_id)
    return {table: sorted(path.name for path in location.glob("*.parquet")) for table, location in locations.items()}


@pytest.mark.e2("E2-5")
@pytest.mark.ca("CA5")
def test_initial_batch_is_staged_and_reconciles_through_thrift(
    clean_stage_space: AnalyticsConfig, control: ControlRepository, extractor: ExtractBatch,
    validator: ValidateRawBatch,
) -> None:
    """Preparation: initial batch of the OLTP, VALIDATED; the staging job runs twice with the same
    run id. Expected: STAGED; run_metrics reconciles (read = manifest = valid + rejected + deferred
    + out_of_scope + duplicate); through the Thrift Server stg_appointments holds the valid rows and
    quarantine_records the rejected ones, each dimension one row per source record; the second run
    rewrites the same single file per partition with the same counts and does not double the
    metrics. Requirement: E2-5 (explicit schema, validation, quarantine with reason, explained
    differences), CA5; step 5.6 (idempotent re-staging)."""
    batch_id = extract_and_validate(extractor, validator, ExtractionMode.INITIAL)
    manifest = control.get_batch(batch_id).record_counts

    _assert_ok(_run_stage_job("--run-id", "it-stage"))

    assert control.apply_status(batch_id) is ApplyStatus.STAGED
    metrics = _run_metrics(clean_stage_space, "it-stage")
    assert metrics["batch_ids"] == [batch_id] and metrics["mode"] == "initial" and metrics["status"] == "STAGED"
    assert metrics["rows_read"] == manifest["appointments"]
    assert metrics["rows_read"] == (metrics["rows_valid"] + metrics["rows_rejected"] + metrics["rows_deferred"]
                                    + metrics["rows_out_of_scope"] + metrics["rows_duplicate"])
    assert sum(metrics["rejected_by_reason"].values()) >= metrics["rows_rejected"]
    assert "stage_batch" in metrics["task_durations"]

    with thrift_cursor() as cursor:
        counts = _partition_counts(cursor, batch_id)
        rejected_appointments = scalar(cursor, f"SELECT count(*) FROM {STAGE_DATABASE}.{QUARANTINE_TABLE} "
                                               f"WHERE batch_id = '{batch_id}' AND source = 'appointments'")
        bad_local_dates = scalar(cursor, f"SELECT count(*) FROM {STAGE_DATABASE}.stg_appointments "
                                         f"WHERE batch_id = '{batch_id}' AND (scheduled_date_key IS NULL "
                                         f"OR scheduled_month <> substr(CAST(scheduled_start_local AS STRING), 1, 7))")
    assert counts["stg_appointments"] == metrics["rows_valid"]
    assert rejected_appointments == metrics["rows_rejected"]
    for source in ("clinics", "professionals", "services", "specialties"):
        assert counts[f"stg_{source}"] == manifest[source], source
    assert bad_local_dates == 0
    files = _partition_files(clean_stage_space, batch_id)
    assert all(len(names) == 1 for names in files.values()), files

    _assert_ok(_run_stage_job("--run-id", "it-stage"))

    assert control.apply_status(batch_id) is ApplyStatus.STAGED
    again = _run_metrics(clean_stage_space, "it-stage")
    assert {key: again[key] for key in again if key.startswith("rows_")} \
        == {key: metrics[key] for key in metrics if key.startswith("rows_")}
    with thrift_cursor() as cursor:
        assert _partition_counts(cursor, batch_id) == counts
    assert all(len(names) == 1 for names in _partition_files(clean_stage_space, batch_id).values())


@pytest.mark.e2("E2-5")
def test_fault_after_write_leaves_the_batch_pending_and_the_retry_stages_it(
    clean_stage_space: AnalyticsConfig, control: ControlRepository, extractor: ExtractBatch,
    validator: ValidateRawBatch,
) -> None:
    """Preparation: staging with fault point stage.after_write (contract C12). Expected: exit code 1,
    the batch stays PENDING (its partitions written, not a finished result) and no run_metrics row;
    the retry stages it with the same counts as a clean run. Requirement: step 5.6, D10.5."""
    batch_id = extract_and_validate(extractor, validator, ExtractionMode.INITIAL)

    faulty = _run_stage_job("--run-id", "it-stage-fault", "--fault-point", "stage.after_write")

    assert faulty.returncode == 1, _output(faulty)[-4000:]
    assert "injected fault at stage.after_write:1" in _output(faulty)
    assert control.apply_status(batch_id) is ApplyStatus.PENDING
    with _control_connection(clean_stage_space) as connection:
        assert connection.execute(sql.SQL("SELECT count(*) FROM {}").format(
            sql.Identifier(clean_stage_space.control_schema, "run_metrics"))).fetchone()[0] == 0

    _assert_ok(_run_stage_job("--run-id", "it-stage-retry"))

    assert control.apply_status(batch_id) is ApplyStatus.STAGED
    metrics = _run_metrics(clean_stage_space, "it-stage-retry")
    with thrift_cursor() as cursor:
        assert _partition_counts(cursor, batch_id)["stg_appointments"] == metrics["rows_valid"]


@pytest.mark.e2("E2-5")
def test_fault_injection_is_refused_in_main() -> None:
    """The job refuses a fault point in the main space before starting Spark (exit code 2, C12)."""
    environment = {key: value for key, value in os.environ.items() if key != "MEDICITAS_FAULT_POINT"}
    result = subprocess.run([sys.executable, "-m", "medicitas_analytics.jobs.stage_batch", "--env", "main",
                             "--fault-point", "stage.after_write"], env=environment, capture_output=True, text=True,
                            timeout=120)

    assert result.returncode == 2, _output(result)[-2000:]
    assert "not allowed in the main space" in _output(result)
