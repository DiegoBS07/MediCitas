"""Appointment staging: local dates, scope, in-batch deduplication and reconciliation (step 5.8;
decisions D03.3, D03.5, D03.6; E2-5, CA5)."""

from __future__ import annotations

from typing import Any

import pytest
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.application.staging import AppointmentStaging, clinic_timezones
from medicitas_analytics.domain.appointments import RecordOutcome
from medicitas_analytics.domain.schemas import STAGING_SCHEMAS
from medicitas_analytics.domain.sources import Source
from staging_samples import CLINIC_CR, CLINIC_PA, appointment, appointment_id

pytestmark = [pytest.mark.e2("E2-5"), pytest.mark.ca("CA5")]

ZONES = "tenant_id string, timezone string"
TIME = "yyyy-MM-dd HH:mm:ss"


@pytest.fixture
def staging(spark: SparkSession) -> AppointmentStaging:
    zones = spark.createDataFrame([(CLINIC_CR, "America/Costa_Rica"), (CLINIC_PA, "America/Panama")], ZONES)
    return AppointmentStaging(zones)


def _staged(staging: AppointmentStaging, raw: DataFrame) -> list[Row]:
    staged = staging.staged(staging.classify(raw))
    # Timestamps are compared as text formatted by Spark (UTC session), never as Python datetimes,
    # whose conversion depends on the local time zone of the Python process.
    return staged.select(
        "appointment_id", "version", "scheduled_date_key", "scheduled_month", "created_date_key",
        "cancelled_date_key", "outcome_date_key", "clinic_timezone",
        F.date_format("starts_at_utc", TIME).alias("starts_utc"),
        F.date_format("scheduled_start_local", TIME).alias("starts_local"),
    ).orderBy("appointment_id").collect()


def _outcomes(staging: AppointmentStaging, raw: DataFrame) -> dict[str, str]:
    return {row.appointment_id: row.outcome
            for row in staging.classify(raw).select(F.col("_raw.appointment_id").alias("appointment_id"),
                                                    "outcome").collect()}


# -- local dates (D03.5) ---------------------------------------------------------------------------
def test_evening_appointment_in_costa_rica_falls_on_its_local_day(staging: AppointmentStaging, raw_frame) -> None:
    """Preparation: an appointment at 19:00 in Costa Rica (01:00 UTC of the next day), created at
    22:30 local (04:30 UTC next day). Expected: UTC instants unchanged, local start 19:00, local date
    keys on the Costa Rica day and month. Requirement: E2-5 (dates and time zones normalized),
    D03.5."""
    raw = raw_frame(Source.APPOINTMENTS, [appointment(
        starts_at="2026-10-22T01:00:00+00:00", ends_at="2026-10-22T01:30:00+00:00",
        created_at="2026-10-15T04:30:00+00:00")])

    row = _staged(staging, raw)[0]

    assert row.starts_utc == "2026-10-22 01:00:00"
    assert row.starts_local == "2026-10-21 19:00:00"
    assert (row.scheduled_date_key, row.scheduled_month) == (20261021, "2026-10")
    assert row.created_date_key == 20261014
    assert row.clinic_timezone == "America/Costa_Rica"


def test_local_month_is_the_partition_month_across_a_month_boundary(staging: AppointmentStaging, raw_frame) -> None:
    """Preparation: 2026-11-01 01:30 UTC is still October 31 in Costa Rica. Expected: local month
    2026-10 (the fact partition, D04.4), not the UTC month."""
    raw = raw_frame(Source.APPOINTMENTS, [appointment(
        starts_at="2026-11-01T01:30:00+00:00", ends_at="2026-11-01T02:00:00+00:00")])

    row = _staged(staging, raw)[0]

    assert (row.scheduled_date_key, row.scheduled_month) == (20261031, "2026-10")


def test_offsets_are_normalized_to_utc_and_each_clinic_uses_its_zone(staging: AppointmentStaging, raw_frame) -> None:
    """Preparation: the same instant written with different offsets for clinics in UTC-6 and UTC-5.
    Expected: same UTC instant; local start 19:00 in Costa Rica and 20:00 in Panama."""
    raw = raw_frame(Source.APPOINTMENTS, [
        appointment(1, starts_at="2026-10-21T19:00:00-06:00", ends_at="2026-10-21T19:30:00-06:00"),
        appointment(2, tenant_id=CLINIC_PA, starts_at="2026-10-22T01:00:00Z", ends_at="2026-10-22T01:30:00Z"),
    ])

    first, second = _staged(staging, raw)

    assert first.starts_utc == second.starts_utc == "2026-10-22 01:00:00"
    assert (first.starts_local, second.starts_local) == ("2026-10-21 19:00:00", "2026-10-21 20:00:00")


def test_optional_instants_get_local_keys_only_when_present(staging: AppointmentStaging, raw_frame) -> None:
    raw = raw_frame(Source.APPOINTMENTS, [
        appointment(1),
        appointment(2, status="cancelled", cancelled_at="2026-10-20T03:00:00+00:00"),
        appointment(3, status="attended", outcome_recorded_at="2026-10-21T15:00:00+00:00"),
    ])

    booked, cancelled, attended = _staged(staging, raw)

    assert (booked.cancelled_date_key, booked.outcome_date_key) == (None, None)
    assert cancelled.cancelled_date_key == 20261019  # 21:00 of the 19th in Costa Rica
    assert attended.outcome_date_key == 20261021


# -- clinic resolution (R10) -----------------------------------------------------------------------
def test_clinic_zone_comes_from_the_batch_then_from_the_warehouse(spark: SparkSession, raw_frame) -> None:
    """Preparation: the batch carries the Costa Rica clinic with a new zone; Panama is only in the
    published dim_clinic. Expected: the batch wins for Costa Rica and Panama resolves from the
    warehouse (an appointment of a clinic in neither is R10, see test_quality_rules)."""
    batch = spark.createDataFrame([(CLINIC_CR, "America/Panama")], ZONES)
    published = spark.createDataFrame([(CLINIC_CR, "America/Costa_Rica"), (CLINIC_PA, "America/Panama")], ZONES)

    zones = {row.tenant_id: row.timezone for row in clinic_timezones(batch, published).collect()}

    assert zones == {CLINIC_CR: "America/Panama", CLINIC_PA: "America/Panama"}


# -- scope (D03.6) ---------------------------------------------------------------------------------
def test_held_is_deferred_and_released_is_out_of_scope(staging: AppointmentStaging, raw_frame) -> None:
    """Preparation: valid held, released and booked appointments. Expected: only the booked one is
    staged; held is deferred and released out of scope (counted, not rejected). Requirement: D03.6."""
    raw = raw_frame(Source.APPOINTMENTS, [appointment(1, status="held"), appointment(2, status="released"),
                                          appointment(3)])

    assert _outcomes(staging, raw) == {
        appointment_id(1): RecordOutcome.DEFERRED.value,
        appointment_id(2): RecordOutcome.OUT_OF_SCOPE.value,
        appointment_id(3): RecordOutcome.VALID.value,
    }
    assert [row.appointment_id for row in _staged(staging, raw)] == [appointment_id(3)]


def test_invalid_held_record_is_rejected_not_deferred(staging: AppointmentStaging, raw_frame) -> None:
    raw = raw_frame(Source.APPOINTMENTS, [appointment(1, status="held", version=0)])

    assert _outcomes(staging, raw) == {appointment_id(1): RecordOutcome.REJECTED.value}


# -- in-batch deduplication (D03.3) ----------------------------------------------------------------
def test_highest_version_wins_and_the_rest_are_duplicates(staging: AppointmentStaging, raw_frame) -> None:
    """Preparation: one appointment as version 1, version 2 and an exact copy of version 2 in the
    same batch, in shuffled order. Expected: version 2 staged once; the other two DUPLICATE.
    Requirement: E2-5 (deduplication), D03.3, CA3 precondition."""
    v1 = appointment(1, version=1)
    v2 = appointment(1, version=2, status="cancelled", cancelled_at="2026-10-20T10:00:00+00:00")
    raw = raw_frame(Source.APPOINTMENTS, [v2, v1, dict(v2)])

    classified = staging.classify(raw)
    outcomes = sorted(row.outcome for row in classified.select("outcome").collect())
    staged = _staged(staging, raw)

    assert outcomes == ["duplicate", "duplicate", "valid"]
    assert [(row.appointment_id, row.version) for row in staged] == [(appointment_id(1), 2)]


def test_same_version_tie_is_resolved_deterministically(staging: AppointmentStaging, raw_frame) -> None:
    """Two different records with the same version (an anomaly): the most recent updated_at wins,
    whatever their order in the batch."""
    older = appointment(1, version=3, updated_at="2026-10-19T10:00:00+00:00")
    newer = appointment(1, version=3, updated_at="2026-10-19T11:00:00+00:00", status="rescheduled")

    for order in ([older, newer], [newer, older]):
        rows = staging.staged(staging.classify(raw_frame(Source.APPOINTMENTS, order))).collect()
        assert [row.status for row in rows] == ["rescheduled"]


def test_staged_frame_has_the_stg_appointments_schema(staging: AppointmentStaging, raw_frame) -> None:
    staged = staging.staged(staging.classify(raw_frame(Source.APPOINTMENTS, [appointment()])))

    assert staged.schema == STAGING_SCHEMAS[Source.APPOINTMENTS]


# -- reconciliation (C5) ---------------------------------------------------------------------------
def test_counts_reconcile_read_with_every_outcome(staging: AppointmentStaging, raw_frame) -> None:
    """Preparation: a batch with 4 valid, 2 rejected (one of them with two reasons), 1 held,
    1 released and 2 duplicates. Expected: read = valid + rejected + deferred + out_of_scope +
    duplicate = 10, and rejections counted per reason. Requirement: E2-5 (differences between source
    and destination explained), C5 reconciliation."""
    records: list[dict[str, Any] | str] = [
        appointment(1), appointment(2), appointment(3), appointment(4),
        appointment(5, status="pending", version=0), "not json",
        appointment(6, status="held"), appointment(7, status="released"),
        appointment(1), appointment(2),
    ]
    raw = raw_frame(Source.APPOINTMENTS, records)

    counts = staging.measure(raw, staging.classify(raw))

    assert (counts.read, counts.valid, counts.rejected, counts.deferred, counts.out_of_scope, counts.duplicate) \
        == (10, 4, 2, 1, 1, 2)
    assert counts.reconciles
    assert dict(counts.rejected_by_reason) == {"CORRUPT_RECORD": 1, "INVALID_VERSION": 1, "UNKNOWN_STATUS": 1}
