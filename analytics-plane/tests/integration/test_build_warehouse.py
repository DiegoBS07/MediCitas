"""Dimensions and facts of a real batch through the real adapters (steps 6.1–6.6; decisions D04.1–D04.8,
D05.1, D05.2; E2-7, E2-8, CA3).

Each test extracts and validates an initial batch of the OLTP into the ``test`` space and runs the
staging, ``build_dimensions`` and ``build_facts`` jobs in their own processes (``spark-submit`` with
the Hive catalog, as Airflow will). The staged publication is read where Superset's engine reads:
through the Spark Thrift Server, directly from the ``pub=<id>`` directories (it is not published
until Etapa 7, so the warehouse tables must still be empty).
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime, timezone

import psycopg
import pytest
from oltp_support import extract_and_validate
from psycopg import sql
from psycopg.rows import dict_row
from pyspark.sql import SparkSession
from thrift_support import fetch_all, scalar, thrift_cursor
from warehouse_support import assert_ok, output, reset_test_warehouse, run_spark_job

import medicitas_analytics.jobs.build_dimensions as dimensions_job
import medicitas_analytics.jobs.build_facts as facts_job
import medicitas_analytics.jobs.stage_batch as stage_job
from medicitas_analytics.application.extract_batch import ExtractBatch
from medicitas_analytics.application.validate_raw_batch import ValidateRawBatch
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.domain.batches import ExtractionMode
from medicitas_analytics.domain.publications import PublicationStatus
from medicitas_analytics.domain.schemas import QUARANTINE_SCHEMA
from medicitas_analytics.domain.warehouse import (
    DIM_PROFESSIONAL,
    FACT_APPOINTMENT,
    REBUILT_DIMENSIONS,
    STATIC_DIMENSIONS,
)
from medicitas_analytics.infrastructure.control import PublicationJournalRepository
from medicitas_analytics.infrastructure.spark import create_spark_session
from medicitas_analytics.infrastructure.warehouse import QuarantineStaleRecords

WAREHOUSE = "medicitas_dw_test"
RUN_ID = "it-build"


@pytest.fixture
def clean_warehouse_space(clean_test_space: AnalyticsConfig) -> Iterator[AnalyticsConfig]:
    reset_test_warehouse(clean_test_space)
    yield clean_test_space


@pytest.fixture
def journal(clean_warehouse_space: AnalyticsConfig) -> PublicationJournalRepository:
    return PublicationJournalRepository(clean_warehouse_space.control, clean_warehouse_space.control_schema)


def _run_metrics(config: AnalyticsConfig, run_id: str) -> dict:
    with psycopg.connect(**config.control.connect_kwargs(autocommit=True, connect_timeout=10)) as connection, \
            connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(sql.SQL("SELECT * FROM {} WHERE run_id = %s").format(
            sql.Identifier(config.control_schema, "run_metrics")), (run_id,))
        row = cursor.fetchone()
    assert row is not None, f"no run_metrics row for {run_id}"
    return row


def _build_all(*extra: str) -> None:
    assert_ok(run_spark_job(stage_job.__file__, "--run-id", RUN_ID, *extra))
    assert_ok(run_spark_job(dimensions_job.__file__, "--run-id", RUN_ID, *extra))
    assert_ok(run_spark_job(facts_job.__file__, "--run-id", RUN_ID, *extra))


def _partition_checksums(cursor, locations: dict[str, str]) -> dict[str, tuple[int, int]]:  # noqa: ANN001
    """Rows and an order-independent checksum of every column, per written directory."""
    return {spec: tuple(fetch_all(cursor, f"SELECT count(*), coalesce(sum(xxhash64(struct(*))), 0) "
                                          f"FROM parquet.`{location}`")[0])
            for spec, location in locations.items()}


@pytest.mark.e2("E2-7")
@pytest.mark.e2("E2-8")
@pytest.mark.ca("CA3")
def test_initial_batch_stages_a_complete_publication(
    clean_warehouse_space: AnalyticsConfig, journal: PublicationJournalRepository, extractor: ExtractBatch,
    validator: ValidateRawBatch,
) -> None:
    """Preparation: initial batch of the OLTP, VALIDATED; stage → build_dimensions → build_facts.
    Expected: one STAGED publication with the batch; one PENDING entry per dimension (from pub=initial)
    and per scheduled month (new partitions: old_location NULL); every appointment staged as valid is
    exactly one fact row (unique key), with known clinic, service and professional versions; every
    professional has one current version; nothing is visible yet in medicitas_dw_test; run_metrics
    reconciles. Repeating build_facts (retried task) rewrites identical partitions. Requirement: E2-7
    (estrella catalogada, claves, validación de unicidad y referencias), E2-8 (zona de preparación,
    registro de pendientes, repetición estable), CA3."""
    batch_id = extract_and_validate(extractor, validator, ExtractionMode.INITIAL)

    _build_all()

    (publication,) = journal.open_publications()
    assert (publication.status, publication.batch_ids) == (PublicationStatus.STAGED, (batch_id,))
    entries = journal.entries(publication.publication_id)
    dimensions = {e.table_name: e for e in entries if e.table_name != FACT_APPOINTMENT}
    facts = {e.partition_spec: e for e in entries if e.table_name == FACT_APPOINTMENT}
    assert set(dimensions) == {*STATIC_DIMENSIONS, *REBUILT_DIMENSIONS}
    assert all(e.old_location.endswith(f"/{name}/pub=initial") and
               e.new_location.endswith(f"/{name}/pub={publication.publication_id}") for name, e in dimensions.items())
    assert facts and all(e.old_location is None for e in facts.values())

    metrics = _run_metrics(clean_warehouse_space, RUN_ID)
    assert metrics["publication_id"] == publication.publication_id
    assert metrics["rows_inserted"] == metrics["rows_valid"] and metrics["rows_updated"] == 0
    assert metrics["partitions_affected"] == len(facts)
    assert {"stage_batch", "build_dimensions", "build_facts"} <= set(metrics["task_durations"])

    fact_glob = facts[next(iter(facts))].new_location.rsplit("/scheduled_month=", 1)[0]
    with thrift_cursor() as cursor:
        rows, distinct = fetch_all(cursor, "SELECT count(*), count(DISTINCT tenant_id, appointment_id) FROM "
                                           f"parquet.`{fact_glob}/scheduled_month=*/pub={publication.publication_id}`")[0]
        assert rows == distinct == metrics["rows_valid"]
        professionals = dimensions[DIM_PROFESSIONAL].new_location
        assert scalar(cursor, f"SELECT count(*) FROM parquet.`{professionals}` WHERE is_current "
                              "AND professional_id IS NOT NULL") == \
            scalar(cursor, f"SELECT count(DISTINCT professional_id) FROM parquet.`{professionals}`")
        unknown_keys = scalar(cursor, f"SELECT count(*) FROM parquet.`{fact_glob}/scheduled_month=*/"
                                      f"pub={publication.publication_id}` WHERE clinic_key = -2 OR service_key = -2 "
                                      "OR professional_key = -2 OR scheduled_date_key < 0")
        assert unknown_keys == 0
        assert scalar(cursor, f"SELECT count(*) FROM {WAREHOUSE}.{FACT_APPOINTMENT}") == 0
        before = _partition_checksums(cursor, {spec: e.new_location for spec, e in facts.items()})

    assert_ok(run_spark_job(facts_job.__file__, "--run-id", RUN_ID))

    assert {e.partition_spec: e.new_location for e in journal.entries(publication.publication_id)
            if e.table_name == FACT_APPOINTMENT} == {spec: e.new_location for spec, e in facts.items()}
    with thrift_cursor() as cursor:
        assert _partition_checksums(cursor, {spec: e.new_location for spec, e in facts.items()}) == before


@pytest.mark.e2("E2-8")
def test_a_retried_dimension_build_reuses_the_staged_publication(
    clean_warehouse_space: AnalyticsConfig, journal: PublicationJournalRepository, extractor: ExtractBatch,
    validator: ValidateRawBatch,
) -> None:
    """Preparation: a STAGED publication; build_dimensions runs again (task retry). Expected: the
    same publication, back to PLANNED with only dimension entries; build_facts stages it again."""
    extract_and_validate(extractor, validator, ExtractionMode.INITIAL)
    _build_all()
    (staged,) = journal.open_publications()

    assert_ok(run_spark_job(dimensions_job.__file__, "--run-id", RUN_ID))

    (again,) = journal.open_publications()
    assert (again.publication_id, again.status) == (staged.publication_id, PublicationStatus.PLANNED)
    assert {e.table_name for e in journal.entries(again.publication_id)} == {*STATIC_DIMENSIONS, *REBUILT_DIMENSIONS}
    assert_ok(run_spark_job(facts_job.__file__, "--run-id", RUN_ID))
    assert journal.get(again.publication_id).status is PublicationStatus.STAGED


def test_build_facts_refuses_an_unknown_publication(clean_warehouse_space: AnalyticsConfig) -> None:
    result = run_spark_job(facts_job.__file__, "--publication-id", "pub-20261206T000000Z-00000000")

    assert result.returncode == 3, output(result)[-2000:]  # a state error: not retryable (Etapa 8)
    assert "does not exist" in output(result)


@pytest.fixture(scope="module")
def hive_spark() -> Iterator[SparkSession]:
    """An in-process Spark application with the Hive catalog (the jobs' own session factory)."""
    config = AnalyticsConfig.from_environment(space="test")
    session = create_spark_session("medicitas-it-stale-records", config.spark)
    yield session
    session.stop()


@pytest.mark.e2("E2-5")
@pytest.mark.ca("CA5")
def test_stale_records_replace_their_quarantine_file_without_duplicates(
    clean_warehouse_space: AnalyticsConfig, extractor: ExtractBatch, validator: ValidateRawBatch,
    hive_spark: SparkSession,
) -> None:
    """Preparation: a staged batch; R11 rows are written for it twice (retry), then once with fewer
    rows, then with none. Expected: through the Thrift Server the batch's quarantine has exactly the
    last set of R11 rows next to the staging rejections, never duplicates. Requirement: C9 R11, CA5."""
    batch_id = extract_and_validate(extractor, validator, ExtractionMode.INITIAL)
    assert_ok(run_spark_job(stage_job.__file__, "--run-id", RUN_ID))
    store = QuarantineStaleRecords(hive_spark, clean_warehouse_space.lake, clean_warehouse_space.space.staging_database)
    now = datetime.now(timezone.utc)

    def stale_rows(count: int):  # noqa: ANN202
        return hive_spark.createDataFrame([("appointments", f"t/{n}", ["R11"], ["STALE_VERSION"],
                                            "R11 STALE_VERSION: version 1 < applied_version 2", "{}", now)
                                           for n in range(count)], QUARANTINE_SCHEMA)

    def quarantined() -> tuple[int, int]:
        with thrift_cursor() as cursor:
            cursor.execute("REFRESH TABLE medicitas_stage_test.quarantine_records")
            return tuple(fetch_all(cursor, "SELECT count_if(array_contains(rule_ids, 'R11')), "
                                           "count_if(NOT array_contains(rule_ids, 'R11')) "
                                           "FROM medicitas_stage_test.quarantine_records "
                                           f"WHERE batch_id = '{batch_id}'")[0])

    staging_rejections = quarantined()[1]
    for count in (3, 3, 1, 0):
        assert store.replace(batch_id, stale_rows(count)) == count
        assert quarantined() == (count, staging_rejections)
