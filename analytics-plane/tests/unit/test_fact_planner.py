"""Application of staged appointments to ``fact_appointment`` (step 6.4; decisions D03.3, D04.7,
D05.1; E2-7, E2-8, CA3, CA5; section 5).

``_publish`` simulates what Etapa 7 makes visible: the published fact with every affected partition
replaced by the planned one. Each test checks the planned partitions and the resulting fact.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.application.dimensions.professional import build_dim_professional
from medicitas_analytics.application.dimensions.specialties import specialty_names
from medicitas_analytics.application.facts.planner import FactPlan, FactPlanner
from medicitas_analytics.application.facts.validation import fact_violations
from medicitas_analytics.application.dimensions.static import build_dim_appointment_status, build_dim_date
from medicitas_analytics.application.dimensions.scd1 import build_dim_clinic, build_dim_service
from medicitas_analytics.domain.facts import FactCounts
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.domain.surrogate_keys import appointment_key, clinic_key, service_key
from medicitas_analytics.domain.warehouse import (
    DIM_APPOINTMENT_STATUS,
    DIM_CLINIC,
    DIM_DATE,
    DIM_PROFESSIONAL,
    DIM_SERVICE,
    FACT_APPOINTMENT,
    FACT_SCHEMA,
    NOT_APPLICABLE_KEY,
    UNKNOWN_KEY,
)
from warehouse_samples import (
    BATCH_1,
    BATCH_2,
    BATCH_3,
    CLINIC_CR,
    PROFESSIONAL,
    PROFESSIONAL_2,
    SERVICE,
    SPECIALTY_2,
    appointment,
    appointment_id,
    empty,
    professional,
    staged,
    staged_appointments,
)

PUBLISHED_AT = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
OCTOBER, NOVEMBER = "2026-10", "2026-11"


@pytest.fixture
def professionals(spark: SparkSession) -> DataFrame:
    """One professional whose specialty changed at 2026-11-01T12:00Z (two SCD2 versions)."""
    rows = staged(spark, Source.PROFESSIONALS, [
        professional(batch_id=BATCH_1, version=1),
        professional(batch_id=BATCH_2, version=2, specialty_id=SPECIALTY_2, replicated_at="2026-11-01T12:00:00+00:00"),
    ])
    names = specialty_names(staged(spark, Source.SPECIALTIES, []), [BATCH_1])
    references = spark.createDataFrame([], "tenant_id string, professional_id string")
    return build_dim_professional(spark, empty(spark, DIM_PROFESSIONAL), rows, [BATCH_1, BATCH_2], references,
                                  names).persist()


def _plan(spark: SparkSession, rows: Sequence[dict[str, Any]], published: DataFrame, professionals: DataFrame,
          batch_ids: Sequence[str] = (BATCH_1,)) -> FactPlan:
    return FactPlanner(PUBLISHED_AT).plan(staged_appointments(spark, rows), list(batch_ids), published, professionals)


def _publish(plan: FactPlan, published: DataFrame) -> DataFrame:
    """The fact after Etapa 7 swaps the planned partitions in."""
    kept = published.where(~F.col("scheduled_month").isin(*plan.months)) if plan.months else published
    result = kept.unionByName(plan.rows).localCheckpoint()
    plan.release()
    return result


def _facts(fact: DataFrame) -> dict[str, dict[str, Any]]:
    """Rows by appointment number (last digits of the id), instants as UTC text."""
    text = [F.col(name).cast("string") if name.endswith("_utc") or name.endswith("_local") else F.col(name)
            for name in FACT_SCHEMA.fieldNames()]
    return {str(int(row["appointment_id"][-12:])): row.asDict() for row in fact.select(*text).collect()}


def _version_key(professionals: DataFrame, specialty_id_is_new: bool) -> int:
    current = professionals.where(F.col("professional_id") == PROFESSIONAL).orderBy("valid_from_utc")
    keys = [row["professional_key"] for row in current.select("professional_key").collect()]
    return keys[1] if specialty_id_is_new else keys[0]


def _insert_two_months(spark: SparkSession, professionals: DataFrame) -> DataFrame:
    """Published fact with appointments 1 and 3 in October and 2 in November."""
    plan = _plan(spark, [appointment(1), appointment(2, starts="2026-11-10T15:00:00+00:00"),
                         appointment(3, starts="2026-10-25T16:00:00+00:00")],
                 empty(spark, FACT_APPOINTMENT), professionals)
    return _publish(plan, empty(spark, FACT_APPOINTMENT))


@pytest.mark.e2("E2-7")
@pytest.mark.e2("E2-8")
def test_initial_load_inserts_one_complete_row_per_appointment(spark: SparkSession, professionals: DataFrame) -> None:
    """Preparation: three new appointments in two months. Expected: three inserted rows in exactly
    the two affected partitions, with hash keys, local date keys (-1 when not applicable), flags,
    lead time, duration and lineage. Requirement: E2-7 (cita de una clínica, claves sustitutas)."""
    plan = _plan(spark, [appointment(1), appointment(2, starts="2026-11-10T15:00:00+00:00"),
                         appointment(3, starts="2026-10-25T16:00:00+00:00")],
                 empty(spark, FACT_APPOINTMENT), professionals)

    assert plan.months == (OCTOBER, NOVEMBER)
    assert plan.counts == FactCounts(staged=3, inserted=3, partitions_affected=2)
    first = _facts(_publish(plan, empty(spark, FACT_APPOINTMENT)))["1"]
    keys = spark.range(1).select(appointment_key(F.lit(CLINIC_CR), F.lit(appointment_id(1))),
                                 clinic_key(F.lit(CLINIC_CR)), service_key(F.lit(CLINIC_CR), F.lit(SERVICE))).first()
    assert (first["appointment_key"], first["clinic_key"], first["service_key"]) == tuple(keys)
    assert first["professional_key"] == _version_key(professionals, specialty_id_is_new=False)
    # 14:45 UTC = 08:45 in Costa Rica; created 2026-10-18 local.
    assert (first["scheduled_date_key"], first["created_date_key"], first["cancelled_date_key"],
            first["outcome_date_key"]) == (20261021, 20261018, NOT_APPLICABLE_KEY, NOT_APPLICABLE_KEY)
    assert first["scheduled_start_local"] == "2026-10-21 08:45:00"
    assert (first["status_code"], first["is_booked"], first["is_cancelled"], first["is_rescheduled"]) == \
        ("booked", 1, 0, 0)
    assert (first["lead_time_hours"], first["duration_minutes"]) == (72.0, 15)
    assert (first["applied_version"], first["source_batch_id"], first["published_at_utc"]) == \
        (1, BATCH_1, "2026-12-06 12:00:00")


@pytest.mark.e2("E2-8")
@pytest.mark.ca("CA3")
def test_cancellation_updates_the_existing_fact_and_keeps_the_rest_of_its_partition(
        spark: SparkSession, professionals: DataFrame) -> None:
    """Preparation: published October (appointments 1 and 3) and November (2); appointment 1 is
    cancelled (version 2). Expected: only October is rebuilt; appointment 1 is updated in place
    (same key, applied_version 2, cancellation date), appointment 3 is kept as it was, no new fact.
    Requirement: E2-8 (una cancelación actualiza el hecho existente; se conservan las no cambiadas)."""
    published = _insert_two_months(spark, professionals)
    before = _facts(published)

    plan = _plan(spark, [appointment(1, batch_id=BATCH_2, version=2, status="cancelled",
                                     cancelled_at="2026-10-19T20:00:00+00:00")], published, professionals,
                 batch_ids=(BATCH_2,))

    assert plan.months == (OCTOBER,)
    assert (plan.counts.updated, plan.counts.inserted) == (1, 0)
    october = _facts(plan.rows)
    assert set(october) == {"1", "3"}
    assert october["3"] == before["3"]
    after = _facts(_publish(plan, published))
    assert len(after) == 3
    cancelled = after["1"]
    assert cancelled["appointment_key"] == before["1"]["appointment_key"]
    assert (cancelled["status_code"], cancelled["is_cancelled"], cancelled["is_booked"]) == ("cancelled", 1, 0)
    assert (cancelled["applied_version"], cancelled["source_batch_id"], cancelled["cancelled_date_key"]) == \
        (2, BATCH_2, 20261019)


@pytest.mark.e2("E2-8")
@pytest.mark.ca("CA5")
def test_an_older_version_never_reverts_the_fact_and_is_quarantined_as_stale(
        spark: SparkSession, professionals: DataFrame) -> None:
    """Preparation: appointment 1 published cancelled at version 2; a later batch brings version 1
    (booked). Expected: no partition rebuilt, the fact keeps version 2; one R11 STALE_VERSION row
    for that batch with the reason. Requirement: CA5, E2-8 (conservar la versión aplicada), C9 R11."""
    published = _publish(_plan(spark, [appointment(1, version=2, status="cancelled",
                                                   cancelled_at="2026-10-19T20:00:00+00:00")],
                               empty(spark, FACT_APPOINTMENT), professionals), empty(spark, FACT_APPOINTMENT))

    plan = _plan(spark, [appointment(1, batch_id=BATCH_3, version=1)], published, professionals,
                 batch_ids=(BATCH_3,))

    assert plan.months == ()
    assert (plan.counts.stale, plan.counts.updated) == (1, 0)
    (stale,) = plan.stale_of(BATCH_3).collect()
    assert (stale["rule_ids"], stale["reason_codes"], stale["record_key"]) == \
        (["R11"], ["STALE_VERSION"], f"{CLINIC_CR}/{appointment_id(1)}")
    assert stale["reason_detail"] == "R11 STALE_VERSION: version 1 < applied_version 2"
    assert '"version":1' in stale["raw_record"]
    assert _facts(_publish(plan, published))["1"]["status_code"] == "cancelled"


@pytest.mark.e2("E2-8")
@pytest.mark.ca("CA3")
def test_the_same_batch_twice_changes_nothing(spark: SparkSession, professionals: DataFrame) -> None:
    """Preparation: the batch that built the published fact is applied again. Expected: every row is
    already applied, no partition is rebuilt, the fact is identical (no second fact per appointment).
    Requirement: CA3, E2-8 (repetir un registro o lote no agrega otra cita)."""
    rows = [appointment(1), appointment(2, starts="2026-11-10T15:00:00+00:00")]
    published = _publish(_plan(spark, rows, empty(spark, FACT_APPOINTMENT), professionals),
                         empty(spark, FACT_APPOINTMENT))

    again = _plan(spark, rows, published, professionals)

    assert again.months == ()
    assert again.counts == FactCounts(staged=2, already_applied=2)
    assert _facts(_publish(again, published)) == _facts(published)


@pytest.mark.ca("CA3")
def test_planning_twice_from_the_same_state_writes_the_same_partitions(
        spark: SparkSession, professionals: DataFrame) -> None:
    """A retried build (same publication, same published state) produces exactly the same rows
    (checksum of every column), so re-running a task never changes what is published."""
    published = _insert_two_months(spark, professionals)
    change = [appointment(3, batch_id=BATCH_2, version=2, status="attended", outcome_at="2026-10-25T17:00:00+00:00")]

    def checksum() -> list[tuple]:
        plan = _plan(spark, change, published, professionals, batch_ids=(BATCH_2,))
        rows = sorted((tuple(row.values()) for row in _facts(plan.rows).values()), key=repr)
        plan.release()
        return rows

    assert checksum() == checksum()


@pytest.mark.e2("E2-8")
def test_an_appointment_that_changes_month_leaves_its_old_partition(
        spark: SparkSession, professionals: DataFrame) -> None:
    """Preparation: appointment 3 (October) is moved to November in version 2. Expected: both
    partitions rebuilt; October no longer has it, November does; still one fact. Requirement: E2-8
    (si un registro cambia de partición se consideran la anterior y la nueva), D05.1."""
    published = _insert_two_months(spark, professionals)

    plan = _plan(spark, [appointment(3, batch_id=BATCH_2, version=2, starts="2026-11-20T16:00:00+00:00")],
                 published, professionals, batch_ids=(BATCH_2,))

    assert plan.months == (OCTOBER, NOVEMBER)
    by_month = {month: {k for k, v in _facts(plan.rows).items() if v["scheduled_month"] == month}
                for month in plan.months}
    assert by_month == {OCTOBER: {"1"}, NOVEMBER: {"2", "3"}}
    assert len(_facts(_publish(plan, published))) == 3


@pytest.mark.e2("E2-8")
def test_reschedule_links_both_appointments_in_both_directions(spark: SparkSession, professionals: DataFrame) -> None:
    """Preparation: appointment 1 is rescheduled (status rescheduled) and the OLTP creates 4 with
    rescheduled_from = 1, in the same batch. Expected: 1 keeps its own identity and state and points
    to 4; 4 points back to 1. Requirement: E2-8 (la reprogramación conserva el estado de la original
    y el vínculo)."""
    published = _insert_two_months(spark, professionals)

    plan = _plan(spark, [appointment(1, batch_id=BATCH_2, version=2, status="rescheduled"),
                         appointment(4, batch_id=BATCH_2, starts="2026-11-15T15:00:00+00:00",
                                     created="2026-10-20T10:00:00+00:00", rescheduled_from=1)],
                 published, professionals, batch_ids=(BATCH_2,))
    facts = _facts(_publish(plan, published))

    assert (facts["1"]["status_code"], facts["1"]["is_rescheduled"]) == ("rescheduled", 1)
    assert facts["1"]["rescheduled_to_appointment_id"] == appointment_id(4)
    assert facts["4"]["rescheduled_from_appointment_id"] == appointment_id(1)
    assert facts["4"]["status_code"] == "booked"


@pytest.mark.e2("E2-8")
def test_a_published_origin_is_relinked_when_its_new_appointment_arrives_later(
        spark: SparkSession, professionals: DataFrame) -> None:
    """Preparation: appointment 3 (October) was published already rescheduled; the appointment created
    from it (5, November) arrives in a later batch without 3. Expected: 3's partition is rebuilt too,
    3 now points to 5 and keeps its applied_version and source batch. Requirement: E2-8, step 6.4.3."""
    published = _publish(_plan(spark, [appointment(3, version=2, status="rescheduled",
                                                   starts="2026-10-25T16:00:00+00:00")],
                               empty(spark, FACT_APPOINTMENT), professionals), empty(spark, FACT_APPOINTMENT))

    plan = _plan(spark, [appointment(5, batch_id=BATCH_2, starts="2026-11-15T15:00:00+00:00",
                                     created="2026-10-26T10:00:00+00:00", rescheduled_from=3)],
                 published, professionals, batch_ids=(BATCH_2,))

    assert plan.months == (OCTOBER, NOVEMBER)
    assert (plan.counts.inserted, plan.counts.relinked) == (1, 1)
    origin = _facts(_publish(plan, published))["3"]
    assert origin["rescheduled_to_appointment_id"] == appointment_id(5)
    assert (origin["applied_version"], origin["source_batch_id"]) == (2, BATCH_1)


@pytest.mark.e2("E2-8")
def test_versions_across_the_batches_of_a_run_keep_only_the_latest(
        spark: SparkSession, professionals: DataFrame) -> None:
    """Preparation: two batches of one run bring versions 1 and 2 of the same new appointment.
    Expected: one inserted fact with version 2; version 1 counted as superseded; the run reconciles.
    Requirement: E2-8 (nunca el mismo identificador como dos hechos), C5 reconciliation."""
    plan = _plan(spark, [appointment(1, batch_id=BATCH_1, version=1),
                         appointment(1, batch_id=BATCH_2, version=2, status="cancelled",
                                     cancelled_at="2026-10-19T20:00:00+00:00")],
                 empty(spark, FACT_APPOINTMENT), professionals, batch_ids=(BATCH_1, BATCH_2))

    assert plan.counts == FactCounts(staged=2, inserted=1, superseded=1, partitions_affected=1)
    assert plan.counts.reconciles and plan.counts.overlap == 1
    (row,) = _facts(plan.rows).values()
    assert (row["applied_version"], row["source_batch_id"], row["status_code"]) == (2, BATCH_2, "cancelled")


@pytest.mark.scd2
@pytest.mark.e2("E2-7")
def test_each_fact_keeps_the_professional_version_valid_at_its_creation(
        spark: SparkSession, professionals: DataFrame) -> None:
    """Preparation: the professional changed specialty at 2026-11-01T12:00Z. Appointment 1 was
    created before the change and 2 after it; then 1 is attended (version 2). Expected: 1 → first
    version, 2 → second version; the status update does not move 1 to the current version.
    Requirement: section 5 (asociación histórica por el instante de negocio; actualizar el estado no
    la mueve), D04.7, R7."""
    published = _publish(_plan(spark, [
        appointment(1, starts="2026-11-20T15:00:00+00:00", created="2026-10-20T10:00:00+00:00"),
        appointment(2, starts="2026-11-21T15:00:00+00:00", created="2026-11-10T10:00:00+00:00"),
    ], empty(spark, FACT_APPOINTMENT), professionals), empty(spark, FACT_APPOINTMENT))
    old_version = _version_key(professionals, specialty_id_is_new=False)
    new_version = _version_key(professionals, specialty_id_is_new=True)
    assert {k: v["professional_key"] for k, v in _facts(published).items()} == {"1": old_version, "2": new_version}

    attended = _publish(_plan(spark, [appointment(1, batch_id=BATCH_2, version=2, status="attended",
                                                  starts="2026-11-20T15:00:00+00:00",
                                                  created="2026-10-20T10:00:00+00:00",
                                                  outcome_at="2026-11-20T16:00:00+00:00")],
                              published, professionals, batch_ids=(BATCH_2,)), published)

    assert _facts(attended)["1"]["professional_key"] == old_version
    assert _facts(attended)["1"]["status_code"] == "attended"


@pytest.mark.e2("E2-7")
def test_unresolvable_references_use_the_unknown_member(spark: SparkSession, professionals: DataFrame) -> None:
    """A professional absent from the dimension and a creation date outside dim_date resolve to -2
    (the build normally infers the professional first; -2 is the last resort, D04.8)."""
    plan = _plan(spark, [appointment(1, professional_id=PROFESSIONAL_2, created="2019-06-01T10:00:00+00:00")],
                 empty(spark, FACT_APPOINTMENT), professionals)

    (row,) = _facts(plan.rows).values()
    assert (row["professional_key"], row["created_date_key"]) == (UNKNOWN_KEY, UNKNOWN_KEY)


@pytest.mark.e2("E2-7")
def test_planned_rows_pass_uniqueness_and_foreign_key_checks(spark: SparkSession, professionals: DataFrame) -> None:
    """The fact rows reference only rows of the dimensions the publication exposes (E2-7: the ETL
    validates uniqueness, required fields and references); a dangling key is reported."""
    plan = _plan(spark, [appointment(1), appointment(2, starts="2026-11-10T15:00:00+00:00", status="attended",
                                                     outcome_at="2026-11-10T16:00:00+00:00")],
                 empty(spark, FACT_APPOINTMENT), professionals)
    references = spark.createDataFrame([(CLINIC_CR,)], "tenant_id string")
    clinics = build_dim_clinic(spark, empty(spark, DIM_CLINIC), staged(spark, Source.CLINICS, []), [BATCH_1], references)
    services = build_dim_service(spark, empty(spark, DIM_SERVICE), staged(spark, Source.SERVICES, []), [BATCH_1],
                                 spark.createDataFrame([(CLINIC_CR, SERVICE)], "tenant_id string, service_id string"),
                                 specialty_names(staged(spark, Source.SPECIALTIES, []), [BATCH_1]))
    dimensions = {DIM_CLINIC: clinics, DIM_SERVICE: services, DIM_PROFESSIONAL: professionals,
                  DIM_DATE: build_dim_date(spark), DIM_APPOINTMENT_STATUS: build_dim_appointment_status(spark)}
    rows = plan.rows.persist()

    assert fact_violations(rows, dimensions) == []
    broken = rows.withColumn("service_key", F.lit(12345).cast("bigint")).unionByName(rows.limit(1))
    checks = {violation.check for violation in fact_violations(broken, dimensions)}
    assert checks == {"(tenant_id, appointment_id) is not unique", "service_key has no row in dim_service"}
    plan.release()


@pytest.mark.e2("E2-6")
@pytest.mark.e2("E2-8")
def test_reprocess_rebuilds_a_period_with_the_latest_global_versions(
        spark: SparkSession, professionals: DataFrame) -> None:
    """Precision P1: mode=reprocess rebuilds whole months from every staged batch, without editing
    code. Preparation: October (1 cancelled at version 2, 3) and November (2) published from two batches.
    Expected for the period 2026-10: only October is rebuilt, every October appointment is rewritten
    (updated) with its latest version (1 stays cancelled: the older version 1 never wins), November is
    untouched and the rebuilt rows equal what was published (same content, new published_at)."""
    rows = [appointment(1), appointment(2, starts="2026-11-10T15:00:00+00:00"),
            appointment(3, starts="2026-10-25T16:00:00+00:00"),
            appointment(1, batch_id=BATCH_2, version=2, status="cancelled", cancelled_at="2026-10-19T20:00:00+00:00")]
    staged_all = staged_appointments(spark, rows)
    first = FactPlanner(PUBLISHED_AT).plan(staged_all, [BATCH_1, BATCH_2], empty(spark, FACT_APPOINTMENT), professionals)
    published = _publish(first, empty(spark, FACT_APPOINTMENT))

    later = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)
    plan = FactPlanner(later).rebuild(staged_appointments(spark, rows), [BATCH_1, BATCH_2], published, professionals,
                                      months=["2026-10"])

    assert plan.months == (OCTOBER,)
    assert (plan.counts.updated, plan.counts.inserted, plan.counts.staged) == (2, 0, 2)
    rebuilt = _facts(plan.rows)
    assert set(rebuilt) == {"1", "3"} and rebuilt["1"]["status_code"] == "cancelled"
    assert rebuilt["1"]["applied_version"] == 2 and rebuilt["1"]["published_at_utc"] == "2026-12-07 12:00:00"
    before = _facts(published)
    for number in ("1", "3"):
        assert {k: v for k, v in rebuilt[number].items() if k != "published_at_utc"} == \
            {k: v for k, v in before[number].items() if k != "published_at_utc"}
    plan.release()


@pytest.mark.e2("E2-6")
def test_reprocess_by_batches_rebuilds_the_months_of_their_appointments(
        spark: SparkSession, professionals: DataFrame) -> None:
    rows = [appointment(1), appointment(2, batch_id=BATCH_2, starts="2026-11-10T15:00:00+00:00")]
    staged_all = staged_appointments(spark, rows)
    published = _publish(FactPlanner(PUBLISHED_AT).plan(staged_all, [BATCH_1, BATCH_2],
                                                        empty(spark, FACT_APPOINTMENT), professionals),
                         empty(spark, FACT_APPOINTMENT))

    plan = FactPlanner(PUBLISHED_AT).rebuild(staged_all, [BATCH_1, BATCH_2], published, professionals,
                                             scope_batches=[BATCH_2])

    assert plan.months == (NOVEMBER,) and set(_facts(plan.rows)) == {"2"}
    plan.release()
    with pytest.raises(ValueError):
        FactPlanner(PUBLISHED_AT).rebuild(staged_all, [BATCH_1], published, professionals)
