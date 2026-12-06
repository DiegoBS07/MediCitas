"""Quality rules R01–R10 of contract C9 (step 5.8; decision D03.4; E2-5, CA5).

Each rule has a case that breaks it and a case that is valid on the same field; a record with
several problems keeps every reason. Records go through the real appointment staging (normalize →
clinic time zone → validator), so the rules are tested on the columns they run on in the job.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

import pytest
from pyspark.sql import Row, SparkSession

from medicitas_analytics.application.staging import AppointmentStaging, SourceStaging
from medicitas_analytics.domain.appointments import RecordOutcome
from medicitas_analytics.domain.rules import rules_for
from medicitas_analytics.domain.sources import Source
from staging_samples import CLINIC_CR, CLINIC_UNKNOWN, appointment, clinic, professional, specialty

pytestmark = [pytest.mark.e2("E2-5"), pytest.mark.ca("CA5")]


@pytest.fixture
def classify_appointments(spark: SparkSession, raw_frame):  # noqa: ANN201 - factory fixture
    zones = spark.createDataFrame([(CLINIC_CR, "America/Costa_Rica")], "tenant_id string, timezone string")

    def classify(*records: dict[str, Any] | str) -> list[Row]:
        return AppointmentStaging(zones).classify(raw_frame(Source.APPOINTMENTS, records)).collect()

    return classify


def _one(rows: list[Row]) -> Row:
    assert len(rows) == 1
    return rows[0]


# (rule, reason code, fields that break it)
BROKEN = [
    ("R02", "MISSING_REQUIRED_FIELD", {"status": None}),
    ("R02", "MISSING_REQUIRED_FIELD", {"version": None}),
    ("R03", "INVALID_UUID", {"professional_id": "not-a-uuid"}),
    ("R03", "INVALID_UUID", {"rescheduled_from_id": "42"}),
    ("R04", "INVALID_TIMESTAMP", {"starts_at": "2026-10-21T14:45:00"}),              # no offset
    ("R04", "INVALID_TIMESTAMP", {"created_at": "2026-02-30T10:00:00+00:00"}),       # impossible date
    ("R04", "INVALID_TIMESTAMP", {"updated_at": "yesterday"}),
    ("R05", "INVALID_INTERVAL", {"ends_at": "2026-10-21T14:45:00+00:00"}),           # ends == starts
    ("R05", "INVALID_INTERVAL", {"ends_at": "2026-10-21T08:00:00-06:00"}),           # ends before starts
    ("R06", "UNKNOWN_STATUS", {"status": "pending"}),
    ("R07", "INVALID_VERSION", {"version": 0}),
    ("R07", "INVALID_VERSION", {"version": "abc"}),
    ("R08", "INCONSISTENT_CANCELLATION", {"status": "cancelled"}),
    ("R08", "INCONSISTENT_CANCELLATION", {"cancelled_at": "2026-10-20T10:00:00+00:00"}),
    ("R09", "INCONSISTENT_OUTCOME", {"status": "attended"}),
    ("R09", "INCONSISTENT_OUTCOME", {"outcome_recorded_at": "2026-10-21T15:00:00+00:00"}),
    ("R10", "UNRESOLVABLE_CLINIC", {"tenant_id": CLINIC_UNKNOWN}),
]

# Valid values on the same fields.
VALID = [
    {},
    {"rescheduled_from_id": "30000000-0000-4000-8000-000000000099", "status": "booked"},
    {"starts_at": "2026-10-21T08:45:00-06:00", "ends_at": "2026-10-21T09:00:00-06:00"},  # offset ≠ UTC
    {"starts_at": "2026-10-21T14:45:00Z", "ends_at": "2026-10-21T15:00:00Z"},
    {"status": "cancelled", "cancelled_at": "2026-10-20T10:00:00+00:00"},
    {"status": "attended", "outcome_recorded_at": "2026-10-21T15:00:00+00:00"},
    {"status": "no_show", "outcome_recorded_at": "2026-10-21T15:10:00+00:00"},
    {"status": "rescheduled"},
    {"version": 7},
]


@pytest.mark.parametrize(("rule_id", "reason_code", "overrides"), BROKEN)
def test_each_rule_rejects_its_invalid_case(classify_appointments, rule_id: str, reason_code: str,
                                            overrides: dict[str, Any]) -> None:
    """Preparation: a valid appointment with one field broken. Expected: REJECTED with exactly that
    rule, its reason code and an explanation. Requirement: E2-5 (invalid records quarantined with
    their reason), CA5."""
    row = _one(classify_appointments(appointment(**overrides)))

    assert row.outcome == RecordOutcome.REJECTED.value
    assert row.rule_ids == [rule_id]
    assert row.reason_codes == [reason_code]
    assert row.reason_detail.startswith(f"{rule_id} {reason_code}: ")


@pytest.mark.parametrize("overrides", VALID)
def test_valid_cases_break_no_rule(classify_appointments, overrides: dict[str, Any]) -> None:
    """Preparation: valid values on the fields the rules check. Expected: VALID, no reasons."""
    row = _one(classify_appointments(appointment(**overrides)))

    assert (row.outcome, row.rule_ids, row.reason_codes, row.reason_detail) == (RecordOutcome.VALID.value, [], [], None)


def test_corrupt_line_is_rejected_with_r01_only(classify_appointments) -> None:
    """Preparation: a line that is not JSON. Expected: R01 CORRUPT_RECORD alone (no noise from the
    other rules on its empty fields), raw line kept."""
    row = _one(classify_appointments('{"appointment_id": "30000000-0000-4000-8000-000000000001", '))

    assert row.rule_ids == ["R01"] and row.reason_codes == ["CORRUPT_RECORD"]
    assert row._raw_record.startswith('{"appointment_id"')


def test_record_with_several_problems_keeps_every_reason(classify_appointments) -> None:
    """Preparation: an appointment with a malformed identifier, an unknown status and version 0.
    Expected: the three rules, in rule order, and the detail of each. Requirement: E2-5, D03.4
    (a record with several problems keeps the list of reasons)."""
    row = _one(classify_appointments(appointment(service_id="x", status="pending", version=0)))

    assert row.rule_ids == ["R03", "R06", "R07"]
    assert row.reason_codes == ["INVALID_UUID", "UNKNOWN_STATUS", "INVALID_VERSION"]
    assert row.reason_detail == ("R03 INVALID_UUID: not a UUID: service_id; "
                                 "R06 UNKNOWN_STATUS: unknown status: pending; "
                                 "R07 INVALID_VERSION: version is not an integer >= 1: 0")


def test_missing_required_fields_are_listed(classify_appointments) -> None:
    row = _one(classify_appointments(appointment(starts_at=None, created_at=None)))

    assert row.rule_ids == ["R02"]
    assert row.reason_detail == "R02 MISSING_REQUIRED_FIELD: null: starts_at, created_at"


def test_appointment_rule_catalog_is_c9_without_r11() -> None:
    assert [rule.rule_id for rule in rules_for(Source.APPOINTMENTS)] == [f"R{n:02d}" for n in range(1, 11)]


@pytest.mark.parametrize(("source", "expected"), [
    (Source.CLINICS, ["R01", "R02", "R03", "R04", "R07"]),
    (Source.PROFESSIONALS, ["R01", "R02", "R03", "R04", "R07"]),
    (Source.SERVICES, ["R01", "R02", "R03", "R04", "R07"]),
    (Source.SPECIALTIES, ["R01", "R02", "R03"]),
])
def test_dimensions_get_the_generic_rules(source: Source, expected: list[str]) -> None:
    """Developers' decision (Etapa 5): dimension sources get R01, R02, R03, R04 and R07."""
    assert [rule.rule_id for rule in rules_for(source)] == expected


@pytest.mark.parametrize(("source", "record", "rule_id"), [
    (Source.CLINICS, clinic(timezone=None), "R02"),
    (Source.PROFESSIONALS, professional(specialty_id="bad"), "R03"),
    (Source.PROFESSIONALS, professional(replicated_at="2026-12-01 10:00"), "R04"),
    (Source.PROFESSIONALS, professional(version=-1), "R07"),
    (Source.SPECIALTIES, specialty(tenant_id=None), "R02"),
])
def test_dimension_rules_reject_invalid_records(raw_frame, source: Source, record: dict[str, Any],
                                                rule_id: str) -> None:
    row = _one(SourceStaging(source).classify(raw_frame(source, [record])).collect())

    assert row.outcome == RecordOutcome.REJECTED.value and row.rule_ids == [rule_id]


def test_quarantine_row_keeps_key_reasons_and_raw_record(spark: SparkSession, raw_frame) -> None:
    """Expected: the quarantine row (contract C6) names the source and the business key and keeps
    the record as read, nulls included."""
    zones = spark.createDataFrame([(CLINIC_CR, "America/Costa_Rica")], "tenant_id string, timezone string")
    staging = AppointmentStaging(zones)
    record = appointment(status="pending")
    classified = staging.classify(raw_frame(Source.APPOINTMENTS, [record]))

    row = _one(staging.quarantined(classified, datetime(2026, 12, 5, tzinfo=timezone.utc)).collect())

    assert row.source == "appointments"
    assert row.record_key == f"{CLINIC_CR}/{record['appointment_id']}"
    assert row.rule_ids == ["R06"] and row.reason_codes == ["UNKNOWN_STATUS"]
    raw = json.loads(row.raw_record)
    assert raw["status"] == "pending" and raw["version"] == "1" and raw["cancelled_at"] is None
