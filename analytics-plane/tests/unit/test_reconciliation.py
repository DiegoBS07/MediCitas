"""StageCounts: the reconciliation counters of run_metrics (contract C5)."""

from __future__ import annotations

import pytest

from medicitas_analytics.domain.reconciliation import StageCounts

pytestmark = pytest.mark.e2("E2-5")


def test_counts_from_outcomes_and_reconciliation() -> None:
    counts = StageCounts.from_outcomes(10, {"valid": 6, "rejected": 2, "deferred": 1, "duplicate": 1},
                                       {"UNKNOWN_STATUS": 2})

    assert (counts.valid, counts.out_of_scope, counts.classified) == (6, 0, 10)
    assert counts.reconciles


def test_a_lost_record_does_not_reconcile() -> None:
    assert not StageCounts.from_outcomes(10, {"valid": 9}, {}).reconciles


def test_unknown_outcome_is_refused() -> None:
    with pytest.raises(ValueError, match="unknown record outcomes"):
        StageCounts.from_outcomes(1, {"lost": 1}, {})


def test_counts_of_several_batches_add_up() -> None:
    first = StageCounts(read=3, valid=2, rejected=1, rejected_by_reason={"INVALID_UUID": 1})
    second = StageCounts(read=2, valid=1, duplicate=1, rejected_by_reason={})
    third = StageCounts(read=1, rejected=1, rejected_by_reason={"INVALID_UUID": 1, "CORRUPT_RECORD": 1})

    total = first + second + third

    assert (total.read, total.valid, total.rejected, total.duplicate) == (6, 3, 2, 1)
    assert dict(total.rejected_by_reason) == {"CORRUPT_RECORD": 1, "INVALID_UUID": 2}
    assert total.reconciles
