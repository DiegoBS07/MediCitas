"""How each staged appointment of a publication is applied to the fact (decisions D03.3, D05.1).

Every in-scope staged appointment of the publication's batches ends in exactly one ``FactChange``,
so the application reconciles like the staging does (contract C5):

    staged = inserted + updated + already_applied + stale + superseded
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum

# Quality rule evaluated against the published fact (contract C9): not invalid, but it leaves a trace.
STALE_VERSION_RULE_ID = "R11"
STALE_VERSION_REASON = "STALE_VERSION"


class FactChange(str, Enum):
    INSERTED = "inserted"                # no published fact yet: a new row
    UPDATED = "updated"                  # version > applied_version: the row is rewritten
    ALREADY_APPLIED = "already_applied"  # version = applied_version: idempotent no-op (overlap re-read)
    STALE = "stale"                      # version < applied_version: R11, never reverts the fact
    SUPERSEDED = "superseded"            # a later version of the same appointment in another batch of the run


@dataclass(frozen=True)
class FactCounts:
    staged: int = 0
    inserted: int = 0
    updated: int = 0
    already_applied: int = 0
    stale: int = 0
    superseded: int = 0
    # Published rows rewritten only to point at the appointment that rescheduled them (E2-8).
    relinked: int = 0
    partitions_affected: int = 0

    @classmethod
    def from_changes(cls, staged: int, changes: Mapping[str, int], relinked: int,
                     partitions_affected: int) -> FactCounts:
        unknown = set(changes) - {change.value for change in FactChange}
        if unknown:
            raise ValueError(f"unknown fact changes: {sorted(unknown)}")
        return cls(
            staged=staged,
            inserted=changes.get(FactChange.INSERTED.value, 0),
            updated=changes.get(FactChange.UPDATED.value, 0),
            already_applied=changes.get(FactChange.ALREADY_APPLIED.value, 0),
            stale=changes.get(FactChange.STALE.value, 0),
            superseded=changes.get(FactChange.SUPERSEDED.value, 0),
            relinked=relinked,
            partitions_affected=partitions_affected,
        )

    @property
    def classified(self) -> int:
        return self.inserted + self.updated + self.already_applied + self.stale + self.superseded

    @property
    def reconciles(self) -> bool:
        return self.staged == self.classified

    @property
    def overlap(self) -> int:
        """Re-read rows that did not change the fact (``run_metrics.overlap_rows``)."""
        return self.already_applied + self.superseded
