"""Dimension sources in staging: typed and deduplicated by maximum version (step 5.4; D03.3)."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from medicitas_analytics.application.staging import SourceStaging
from medicitas_analytics.domain.appointments import RecordOutcome
from medicitas_analytics.domain.schemas import STAGING_SCHEMAS
from medicitas_analytics.domain.sources import Source
from staging_samples import clinic, professional, service, specialty

pytestmark = pytest.mark.e2("E2-5")


def test_professional_keeps_its_highest_version(raw_frame) -> None:
    """Preparation: the same professional as versions 1 and 3 (a specialty change) and a copy of 3.
    Expected: version 3 staged once, typed; the other records are duplicates."""
    staging = SourceStaging(Source.PROFESSIONALS)
    v3 = professional(version=3, specialty_id="40000000-0000-4000-8000-000000000002")
    classified = staging.classify(raw_frame(Source.PROFESSIONALS, [professional(version=1), v3, dict(v3)]))

    rows = staging.staged(classified).collect()

    assert staging.outcome_counts(classified) == {RecordOutcome.VALID.value: 1, RecordOutcome.DUPLICATE.value: 2}
    assert [(row.version, row.specialty_id) for row in rows] == [(3, "40000000-0000-4000-8000-000000000002")]


@pytest.mark.parametrize(("source", "record"), [
    (Source.CLINICS, clinic()),
    (Source.PROFESSIONALS, professional()),
    (Source.SERVICES, service()),
    (Source.SPECIALTIES, specialty()),
])
def test_dimension_is_staged_with_its_typed_schema(raw_frame, source: Source, record: dict) -> None:
    staging = SourceStaging(source)

    staged = staging.staged(staging.classify(raw_frame(source, [record])))

    assert staged.schema == STAGING_SCHEMAS[source]
    assert staged.count() == 1


def test_service_duration_is_an_integer(raw_frame) -> None:
    staging = SourceStaging(Source.SERVICES)

    row = staging.staged(staging.classify(raw_frame(Source.SERVICES, [service(duration_minutes=45)]))).first()

    assert row.duration_minutes == 45


def test_specialty_exact_duplicates_collapse(raw_frame) -> None:
    """Specialties carry no version: exact copies collapse to one record."""
    staging = SourceStaging(Source.SPECIALTIES)
    classified = staging.classify(raw_frame(Source.SPECIALTIES, [specialty(), specialty()]))

    assert staging.outcome_counts(classified) == {RecordOutcome.VALID.value: 1, RecordOutcome.DUPLICATE.value: 1}


def test_rejected_dimension_record_goes_to_quarantine_with_its_source(raw_frame) -> None:
    staging = SourceStaging(Source.CLINICS)
    classified = staging.classify(raw_frame(Source.CLINICS, [clinic(timezone=None), clinic(
        tenant_id="10000000-0000-4000-8000-000000000002")]))

    rows = staging.quarantined(classified, datetime(2026, 12, 5, tzinfo=timezone.utc)).collect()

    assert [(row.source, row.record_key, row.rule_ids) for row in rows] == [
        ("clinics", "10000000-0000-4000-8000-000000000001", ["R02"])]
    assert staging.staged(classified).count() == 1
