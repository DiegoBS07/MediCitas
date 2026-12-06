"""Checks of a whole publication and the meta tables it publishes (step 7.1; decisions D05.1, D05.2,
D06.6; E2-7, E2-8, CA4)."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.application.dimensions.professional import build_dim_professional
from medicitas_analytics.application.dimensions.scd1 import build_dim_clinic, build_dim_service
from medicitas_analytics.application.dimensions.specialties import specialty_names
from medicitas_analytics.application.dimensions.static import build_dim_appointment_status, build_dim_date
from medicitas_analytics.application.facts.planner import FactPlanner
from medicitas_analytics.application.publication.checks import PartitionCount, check_publication
from medicitas_analytics.application.publication.meta import build_load_status, build_pipeline_runs
from medicitas_analytics.domain.publications import RunSummary
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.domain.warehouse import (
    DIM_APPOINTMENT_STATUS,
    DIM_CLINIC,
    DIM_DATE,
    DIM_PROFESSIONAL,
    DIM_SERVICE,
    FACT_APPOINTMENT,
    PIPELINE_RUNS,
)
from warehouse_samples import (
    BATCH_1,
    BATCH_2,
    CLINIC_CR,
    CLINIC_PA,
    appointment,
    clinic,
    empty,
    professional,
    service,
    staged,
    staged_appointments,
)

pytestmark = [pytest.mark.e2("E2-8"), pytest.mark.ca("CA4")]

PUBLISHED_AT = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
KEY = ("tenant_id", "appointment_id")


@pytest.fixture(scope="module")
def dimensions(spark: SparkSession) -> dict[str, DataFrame]:
    references = spark.createDataFrame([], "tenant_id string, professional_id string")
    names = specialty_names(staged(spark, Source.SPECIALTIES, []), [BATCH_1])
    return {
        DIM_CLINIC: build_dim_clinic(spark, empty(spark, DIM_CLINIC), staged(spark, Source.CLINICS, [clinic()]),
                                     [BATCH_1], spark.createDataFrame([], "tenant_id string")).persist(),
        DIM_SERVICE: build_dim_service(spark, empty(spark, DIM_SERVICE), staged(spark, Source.SERVICES, [service()]),
                                       [BATCH_1], spark.createDataFrame([], "tenant_id string, service_id string"),
                                       names).persist(),
        DIM_PROFESSIONAL: build_dim_professional(spark, empty(spark, DIM_PROFESSIONAL),
                                                 staged(spark, Source.PROFESSIONALS, [professional()]), [BATCH_1],
                                                 references, names).persist(),
        DIM_DATE: build_dim_date(spark).persist(),
        DIM_APPOINTMENT_STATUS: build_dim_appointment_status(spark),
    }


def _publish(plan, published: DataFrame) -> DataFrame:  # noqa: ANN001
    kept = published.where(~F.col("scheduled_month").isin(*plan.months)) if plan.months else published
    return kept.unionByName(plan.rows).localCheckpoint()


class Scenario:
    """A published fact (appointments 1, 3 in October, 2 in November) and a second publication that
    moves 3 to November and inserts 4 in December."""

    def __init__(self, spark: SparkSession, dimensions: dict[str, DataFrame]) -> None:
        professionals = dimensions[DIM_PROFESSIONAL]
        first = staged_appointments(spark, [appointment(1), appointment(2, starts="2026-11-10T15:00:00+00:00"),
                                            appointment(3, starts="2026-10-25T16:00:00+00:00")])
        plan = FactPlanner(PUBLISHED_AT).plan(first, [BATCH_1], empty(spark, FACT_APPOINTMENT), professionals)
        self.published = _publish(plan, empty(spark, FACT_APPOINTMENT))
        plan.release()
        second = staged_appointments(spark, [
            appointment(3, batch_id=BATCH_2, version=2, starts="2026-11-20T16:00:00+00:00"),
            appointment(4, batch_id=BATCH_2, starts="2026-12-02T16:00:00+00:00")])
        self.staged_keys = second.select(*KEY)
        plan = FactPlanner(PUBLISHED_AT).plan(second, [BATCH_2], self.published, professionals)
        self.months = list(plan.months)
        self.rows = plan.rows.localCheckpoint()
        plan.release()
        self.load_status = build_load_status(dimensions[DIM_CLINIC], "pub-x", PUBLISHED_AT, [BATCH_2])

    def check(self, dimensions: dict[str, DataFrame], rows: DataFrame | None = None,
              published: DataFrame | None = None, gate: list[str] | None = None):  # noqa: ANN201
        return check_publication(published if published is not None else self.published,
                                 rows if rows is not None else self.rows, self.months, self.staged_keys, dimensions,
                                 gate if gate is not None else ["OPEN"], self.load_status)


def test_a_correct_publication_passes_and_its_partitions_balance(spark: SparkSession, dimensions) -> None:  # noqa: ANN001
    """Preparation: appointment 3 moves from October to November and 4 is new in December.
    Expected: valid; October 2 - 1 out + 0 in = 1, November 1 - 0 + 1 = 2, December 0 + 1 = 1.
    Requirement: step 7.1 (nuevo = previo − salientes + entrantes)."""
    scenario = Scenario(spark, dimensions)

    result = scenario.check(dimensions)

    assert result.valid, result.violations
    assert result.partitions == (PartitionCount("2026-10", 2, 1, 0, 1), PartitionCount("2026-11", 1, 0, 1, 2),
                                 PartitionCount("2026-12", 0, 0, 1, 1))


def test_an_appointment_lost_by_the_rebuild_is_detected(spark: SparkSession, dimensions) -> None:  # noqa: ANN001
    """A rebuilt October without appointment 1 (an anti-join gone wrong): the publication fails
    before any swap. Requirement: CA4 ("ninguna cita ajena al lote desaparece")."""
    scenario = Scenario(spark, dimensions)
    lost = scenario.rows.where(~F.col("appointment_id").endswith("000000000001"))

    violations = scenario.check(dimensions, rows=lost).violations

    assert any("would disappear" in violation for violation in violations)


def test_duplicates_reverted_versions_and_unexplained_rows_are_detected(spark: SparkSession, dimensions) -> None:  # noqa: ANN001
    scenario = Scenario(spark, dimensions)
    duplicated = scenario.rows.unionByName(scenario.rows.where(F.col("scheduled_month") == "2026-12"))
    reverted = scenario.rows.withColumn("applied_version", F.lit(0).cast("bigint"))
    stranger = scenario.rows.unionByName(scenario.rows.where(F.col("scheduled_month") == "2026-12")
                                         .withColumn("appointment_id", F.lit("30000000-0000-4000-8000-000000000099")))

    assert any("not unique" in v for v in scenario.check(dimensions, rows=duplicated).violations)
    assert any("applied_version would decrease" in v for v in scenario.check(dimensions, rows=reverted).violations)
    assert any("neither from the batches" in v for v in scenario.check(dimensions, rows=stranger).violations)


def test_the_gate_must_have_exactly_one_known_row(spark: SparkSession, dimensions) -> None:  # noqa: ANN001
    scenario = Scenario(spark, dimensions)

    for gate in ([], ["OPEN", "OPEN"], ["BROKEN"]):
        assert any("publication_gate" in v for v in scenario.check(dimensions, gate=gate).violations)
    assert scenario.check(dimensions, gate=["LOCKED"]).valid


@pytest.mark.e2("E2-9")
def test_load_status_has_one_row_per_real_clinic(spark: SparkSession) -> None:
    """Inferred and unknown clinics never appear as "last load" rows (D06.6, D09.2)."""
    clinics = build_dim_clinic(spark, empty(spark, DIM_CLINIC), staged(spark, Source.CLINICS, [clinic()]), [BATCH_1],
                               spark.createDataFrame([(CLINIC_PA,)], "tenant_id string"))

    rows = build_load_status(clinics, "pub-20261206T120000Z-0a1b2c3d", PUBLISHED_AT, [BATCH_1, BATCH_2]).collect()

    assert [(row["tenant_id"], row["publication_id"], row["batch_ids"]) for row in rows] == \
        [(CLINIC_CR, "pub-20261206T120000Z-0a1b2c3d", [BATCH_1, BATCH_2])]
    assert rows[0]["completed_at_utc"] is not None


def test_pipeline_runs_keep_the_history_and_replace_this_publication(spark: SparkSession) -> None:
    previous = build_pipeline_runs(spark, empty(spark, PIPELINE_RUNS), [RunSummary("run-1", 10, 9, 1, 9)],
                                   "pub-a", PUBLISHED_AT)
    runs = [RunSummary("run-2", 5, 5, 0, 4)]

    once = build_pipeline_runs(spark, previous, runs, "pub-b", PUBLISHED_AT)
    twice = build_pipeline_runs(spark, once, runs, "pub-b", PUBLISHED_AT)

    rows = sorted((row["run_id"], row["publication_id"], row["rows_applied"], row["status"], row["tenant_id"])
                  for row in twice.collect())
    assert rows == [("run-1", "pub-a", 9, "COMPLETED", None), ("run-2", "pub-b", 4, "COMPLETED", None)]
