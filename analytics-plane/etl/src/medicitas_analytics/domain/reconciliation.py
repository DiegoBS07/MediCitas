"""Reconciliation counters of the staged appointments of one or more batches (contract C5
``run_metrics``; decisions D03.3, D03.6).

``read`` is measured on the raw records, independently of the classification, so ``reconciles``
detects a record lost or multiplied on the way (e.g. by a join), not just an arithmetic identity:

    read = valid + rejected + deferred + out_of_scope + duplicate
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field

from medicitas_analytics.domain.appointments import RecordOutcome


@dataclass(frozen=True)
class StageCounts:
    read: int = 0
    valid: int = 0
    rejected: int = 0
    deferred: int = 0
    out_of_scope: int = 0
    duplicate: int = 0
    # A record with several reasons counts once under each of them.
    rejected_by_reason: Mapping[str, int] = field(default_factory=dict)

    @classmethod
    def from_outcomes(cls, read: int, outcomes: Mapping[str, int],
                      rejected_by_reason: Mapping[str, int]) -> StageCounts:
        unknown = set(outcomes) - {outcome.value for outcome in RecordOutcome}
        if unknown:
            raise ValueError(f"unknown record outcomes: {sorted(unknown)}")
        return cls(
            read=read,
            valid=outcomes.get(RecordOutcome.VALID.value, 0),
            rejected=outcomes.get(RecordOutcome.REJECTED.value, 0),
            deferred=outcomes.get(RecordOutcome.DEFERRED.value, 0),
            out_of_scope=outcomes.get(RecordOutcome.OUT_OF_SCOPE.value, 0),
            duplicate=outcomes.get(RecordOutcome.DUPLICATE.value, 0),
            rejected_by_reason=dict(sorted(rejected_by_reason.items())),
        )

    @property
    def classified(self) -> int:
        return self.valid + self.rejected + self.deferred + self.out_of_scope + self.duplicate

    @property
    def reconciles(self) -> bool:
        return self.read == self.classified

    def __add__(self, other: StageCounts) -> StageCounts:
        reasons = Counter(self.rejected_by_reason)
        reasons.update(other.rejected_by_reason)
        return StageCounts(
            read=self.read + other.read,
            valid=self.valid + other.valid,
            rejected=self.rejected + other.rejected,
            deferred=self.deferred + other.deferred,
            out_of_scope=self.out_of_scope + other.out_of_scope,
            duplicate=self.duplicate + other.duplicate,
            rejected_by_reason=dict(sorted(reasons.items())),
        )
