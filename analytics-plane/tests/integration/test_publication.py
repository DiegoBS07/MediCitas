"""Publication, gate and recovery through the real metastore and Thrift Server (steps 7.1–7.9;
decisions D05.1–D05.4; E2-8, E2-9, CA1, CA4).

Each test runs the pipeline jobs in their own processes on the ``test`` space, as the DAG will:
extract + validate (in-process use cases), then ``spark-submit`` of staging, dimensions, facts and
validation, and ``python -m`` of publish/recover/gc (Thrift Server). Queries go through new Thrift
sessions, the path Superset uses.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator

import psycopg
import pytest
from oltp_support import act_as_clinic_admin, extract_and_validate
from psycopg import sql
from thrift_support import fetch_all, scalar, thrift_cursor
from warehouse_support import assert_ok, output, reset_test_warehouse, run_python_job, run_spark_job

import medicitas_analytics.jobs.build_dimensions as dimensions_job
import medicitas_analytics.jobs.build_facts as facts_job
import medicitas_analytics.jobs.stage_batch as stage_job
import medicitas_analytics.jobs.validate_publication as validate_job
from medicitas_analytics.application.extract_batch import ExtractBatch
from medicitas_analytics.application.validate_raw_batch import ValidateRawBatch
from medicitas_analytics.config import AnalyticsConfig, ThriftEndpoint
from medicitas_analytics.domain.batches import ApplyStatus, ExtractionMode
from medicitas_analytics.domain.publications import PublicationStatus, SwapStatus
from medicitas_analytics.domain.warehouse import FACT_APPOINTMENT, META_SCHEMAS, REBUILT_DIMENSIONS, STATIC_DIMENSIONS
from medicitas_analytics.infrastructure.catalog import MetastoreCatalog, ThriftSqlRunner
from medicitas_analytics.infrastructure.control import ControlRepository, PublicationJournalRepository

DW = "medicitas_dw_test"
GATE_ERROR = "Capa analítica en publicación o recuperación"
PUBLISH, RECOVER, GC = ("medicitas_analytics.jobs.publish", "medicitas_analytics.jobs.recover",
                        "medicitas_analytics.jobs.gc_publications")
TABLES = (*STATIC_DIMENSIONS, *REBUILT_DIMENSIONS, *META_SCHEMAS)


@pytest.fixture
def clean_warehouse_space(clean_test_space: AnalyticsConfig) -> Iterator[AnalyticsConfig]:
    reset_test_warehouse(clean_test_space)
    yield clean_test_space


@pytest.fixture
def journal(clean_warehouse_space: AnalyticsConfig) -> PublicationJournalRepository:
    return PublicationJournalRepository(clean_warehouse_space.control, clean_warehouse_space.control_schema)


@pytest.fixture
def catalog(clean_warehouse_space: AnalyticsConfig) -> Iterator[MetastoreCatalog]:
    runner = ThriftSqlRunner(ThriftEndpoint.from_airflow_json(os.environ["AIRFLOW_CONN_SPARK_THRIFT"]))
    with runner:
        yield MetastoreCatalog(runner, clean_warehouse_space.space)


def _prepare(run_id: str) -> None:
    """Staging → dimensions → facts → validation of every VALIDATED batch (publication VALIDATED)."""
    for job in (stage_job, dimensions_job, facts_job, validate_job):
        assert_ok(run_spark_job(job.__file__, *(("--run-id", run_id) if job is not validate_job else ())))


def _publish_initial(extractor: ExtractBatch, validator: ValidateRawBatch) -> str:
    batch_id = extract_and_validate(extractor, validator, ExtractionMode.INITIAL)
    _prepare("it-pub-initial")
    assert_ok(run_python_job(PUBLISH))
    return batch_id


def _locations(catalog: MetastoreCatalog) -> dict[str, str]:
    current = {table: catalog.table_location(table) for table in TABLES}
    current.update(catalog.partition_locations(FACT_APPOINTMENT))
    return current


def _appointments() -> dict[str, str]:
    """appointment_id → status_code through a NEW Thrift session (raises the gate error if locked)."""
    with thrift_cursor() as cursor:
        return dict(fetch_all(cursor, f"SELECT appointment_id, status_code FROM {DW}.v_appointment_analytics"))


def _gate_error(view: str) -> str:
    with thrift_cursor() as cursor:
        try:
            cursor.execute(f"SELECT count(*) FROM {DW}.{view}")
            cursor.fetchall()
        except Exception as error:  # noqa: BLE001 - PyHive wraps the server error
            return str(error)
    return ""


def _valid_staged_rows(config: AnalyticsConfig) -> int:
    with psycopg.connect(**config.control.connect_kwargs(autocommit=True, connect_timeout=10)) as connection:
        return connection.execute(sql.SQL("SELECT sum(rows_valid) FROM {}").format(
            sql.Identifier(config.control_schema, "run_metrics"))).fetchone()[0]


@pytest.mark.e2("E2-8")
@pytest.mark.e2("E2-9")
@pytest.mark.ca("CA1")
def test_initial_batch_is_published_and_queried_from_a_new_session(
    clean_warehouse_space: AnalyticsConfig, journal: PublicationJournalRepository, catalog: MetastoreCatalog,
    extractor: ExtractBatch, validator: ValidateRawBatch,
) -> None:
    """Preparation: initial OLTP batch through the whole pipeline. Expected: publication COMPLETED with
    every entry SWAPPED, the batch PUBLISHED, gate OPEN; from a new Thrift session the view has one row
    per staged appointment and v_load_status one row per clinic with this publication. A second
    publish and a recover change nothing; gc (keep 1) never deletes a referenced directory.
    Requirement: E2-8 (publicación por particiones con diario), E2-9 (fecha de actualización), CA1
    (consultable por nombre desde una sesión nueva)."""
    batch_id = _publish_initial(extractor, validator)

    (publication,) = [journal.get(pid) for pid in journal.statuses()]
    assert publication.status is PublicationStatus.COMPLETED
    assert {entry.status for entry in journal.entries(publication.publication_id)} == {SwapStatus.SWAPPED}
    assert ControlRepository(clean_warehouse_space.control, clean_warehouse_space.control_schema) \
        .apply_status(batch_id) is ApplyStatus.PUBLISHED
    appointments = _appointments()
    assert len(appointments) == _valid_staged_rows(clean_warehouse_space)
    with thrift_cursor() as cursor:
        clinics = fetch_all(cursor, f"SELECT DISTINCT publication_id FROM {DW}.v_load_status")
        assert clinics == [(publication.publication_id,)]
        assert scalar(cursor, f"SELECT count(*) FROM {DW}.v_pipeline_operations") == 1
    locations = _locations(catalog)

    again = run_python_job(PUBLISH)
    recovered = run_python_job(RECOVER)

    assert_ok(again)
    assert_ok(recovered)
    assert '"rolled_forward": []' in output(recovered) and '"gate_reopened": false' in output(recovered)
    assert _locations(catalog) == locations
    assert journal.get(publication.publication_id).status is PublicationStatus.COMPLETED

    assert_ok(run_python_job(GC, "--keep", "1"))
    assert all(os.path.isdir(location) for location in _locations(catalog).values())
    assert _appointments() == appointments


@pytest.mark.e2("E2-8")
@pytest.mark.ca("CA4")
def test_failure_after_k_swaps_blocks_queries_until_recovery_completes_it(
    clean_warehouse_space: AnalyticsConfig, journal: PublicationJournalRepository, extractor: ExtractBatch,
    validator: ValidateRawBatch, scheduler_extractor: psycopg.Connection, scheduler_runtime: psycopg.Connection,
) -> None:
    """Preparation: the initial batch is published; then a booked future appointment is really
    cancelled and the incremental batch is prepared; publish fails after
    3 swaps (publish.after_k_swaps:3). Expected: exit 1; every exposed view fails with the gate's
    message (no partial data); the journal is SWAPPING. After recover: COMPLETED, gate open, every
    previously published appointment is still there, the cancelled one is cancelled and no other
    changed. Requirement: CA4 (publicación interrumpida), E2-8 (ninguna cita ajena al lote desaparece)."""
    _publish_initial(extractor, validator)
    before = _appointments()
    row = scheduler_extractor.execute(
        "SELECT id::text, tenant_id::text FROM appointments WHERE status = 'booked' AND starts_at > now() + "
        "interval '1 day' ORDER BY starts_at DESC, id LIMIT 1").fetchone()
    assert row is not None, "the demo seed must contain booked future appointments"
    appointment_id, tenant_id = row
    with scheduler_runtime.transaction():
        act_as_clinic_admin(scheduler_runtime, tenant_id)
        scheduler_runtime.execute(
            "UPDATE appointments SET status = 'cancelled', cancel_reason = 'Analytics CA4 test (synthetic)', "
            "cancelled_by_subject = gen_random_uuid(), cancelled_at = clock_timestamp(), version = version + 1 "
            "WHERE id = %s AND status = 'booked'", (appointment_id,))
    extract_and_validate(extractor, validator, ExtractionMode.INCREMENTAL)
    _prepare("it-pub-incremental")

    failed = run_python_job(PUBLISH, "--fault-point", "publish.after_k_swaps:3")

    assert failed.returncode == 1, output(failed)[-3000:]
    assert "injected fault at publish.after_k_swaps:3" in output(failed)
    for view in ("v_appointment_analytics", "v_load_status", "v_pipeline_operations"):
        assert GATE_ERROR in _gate_error(view), view
    (pending,) = journal.open_publications()
    assert pending.status is PublicationStatus.SWAPPING
    statuses = [entry.status for entry in journal.entries(pending.publication_id)]
    assert statuses.count(SwapStatus.SWAPPED) == 3 and SwapStatus.PENDING in statuses

    assert_ok(run_python_job(RECOVER))

    assert journal.get(pending.publication_id).status is PublicationStatus.COMPLETED
    after = _appointments()
    assert set(after) == set(before)
    assert after[appointment_id] == "cancelled"
    assert {k: v for k, v in after.items() if k != appointment_id} == \
        {k: v for k, v in before.items() if k != appointment_id}


@pytest.mark.e2("E2-8")
@pytest.mark.ca("CA4")
def test_failure_before_unlock_keeps_the_gate_closed_until_recovery(
    clean_warehouse_space: AnalyticsConfig, journal: PublicationJournalRepository, extractor: ExtractBatch,
    validator: ValidateRawBatch,
) -> None:
    """Preparation: the initial publication fails after every swap, before unlocking
    (publish.before_unlock). Expected: the views fail with the gate's message although everything is
    swapped; recover completes it and opens the gate. Requirement: CA4 (roll forward of a publication interrupted before unlocking)."""
    extract_and_validate(extractor, validator, ExtractionMode.INITIAL)
    _prepare("it-pub-unlock")

    failed = run_python_job(PUBLISH, "--fault-point", "publish.before_unlock")

    assert failed.returncode == 1, output(failed)[-3000:]
    assert GATE_ERROR in _gate_error("v_appointment_analytics")
    assert_ok(run_python_job(RECOVER))
    assert len(_appointments()) == _valid_staged_rows(clean_warehouse_space)
    assert all(p.status is PublicationStatus.COMPLETED for p in map(journal.get, journal.statuses()))


@pytest.mark.e2("E2-8")
@pytest.mark.ca("CA4")
def test_a_publication_interrupted_before_validation_is_rolled_back_exactly(
    clean_warehouse_space: AnalyticsConfig, journal: PublicationJournalRepository, catalog: MetastoreCatalog,
    extractor: ExtractBatch, validator: ValidateRawBatch,
) -> None:
    """Preparation: the initial batch is published; an incremental batch is staged and built (its
    publication STAGED), then the run stops before validation. Expected: recover rolls it back: the
    publication is ROLLED_BACK, every catalog location is exactly the published one, the view returns
    the same rows and the batch stays STAGED for the next run. Requirement: CA4 (roll back)."""
    _publish_initial(extractor, validator)
    locations, appointments = _locations(catalog), _appointments()
    batch_id = extract_and_validate(extractor, validator, ExtractionMode.INCREMENTAL)
    for job in (stage_job, dimensions_job, facts_job):
        assert_ok(run_spark_job(job.__file__, "--run-id", "it-pub-rollback"))
    (staged,) = journal.open_publications()
    assert staged.status is PublicationStatus.STAGED

    recovered = run_python_job(RECOVER)

    assert_ok(recovered)
    assert json.loads([line for line in recovered.stdout.splitlines() if '"recover finished"' in line][0])[
        "rolled_back"] == [staged.publication_id]
    assert journal.get(staged.publication_id).status is PublicationStatus.ROLLED_BACK
    assert _locations(catalog) == locations
    assert _appointments() == appointments
    assert ControlRepository(clean_warehouse_space.control, clean_warehouse_space.control_schema) \
        .apply_status(batch_id) is ApplyStatus.STAGED
