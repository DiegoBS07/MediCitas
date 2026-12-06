"""Batch identifier of contract C2: ``<mode>-<yyyymmddThhmmssZ>-<xmax>``."""

from datetime import datetime, timedelta, timezone

import pytest

from medicitas_analytics.domain.batches import BatchId, ExtractionMode, Snapshot


def test_format_uses_utc_timestamp_and_snapshot_xmax() -> None:
    created = datetime(2026, 12, 5, 9, 0, 0, tzinfo=timezone(timedelta(hours=-6)))

    assert str(BatchId(ExtractionMode.INCREMENTAL, created, 48213)) == "incremental-20261205T150000Z-48213"


def test_parse_round_trip() -> None:
    batch_id = BatchId.parse("initial-20261205T150000Z-731")

    assert batch_id.mode is ExtractionMode.INITIAL
    assert batch_id.created_at == datetime(2026, 12, 5, 15, 0, tzinfo=timezone.utc)
    assert batch_id.sequence == 731
    assert str(batch_id) == "initial-20261205T150000Z-731"


@pytest.mark.parametrize(
    "value",
    ["initial-20261205T150000-1", "bulk-20261205T150000Z-1", "initial-20261205T150000Z-", "initial-x-1", ""],
)
def test_parse_rejects_malformed_ids(value: str) -> None:
    with pytest.raises(ValueError):
        BatchId.parse(value)


def test_naive_creation_time_is_rejected() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        BatchId(ExtractionMode.INITIAL, datetime(2026, 12, 5), 1)


def test_ids_of_one_mode_sort_by_creation_time() -> None:
    earlier = BatchId(ExtractionMode.INCREMENTAL, datetime(2026, 12, 5, 15, tzinfo=timezone.utc), 900)
    later = BatchId(ExtractionMode.INCREMENTAL, datetime(2026, 12, 5, 16, tzinfo=timezone.utc), 10)

    assert str(earlier) < str(later)


def test_snapshot_exposes_numeric_bounds() -> None:
    snapshot = Snapshot(text="48190:48213:48201", xmin="48190", xmax="48213")

    assert (snapshot.xmin_value, snapshot.xmax_value) == (48190, 48213)
