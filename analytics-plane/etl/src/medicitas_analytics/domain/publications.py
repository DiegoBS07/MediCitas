"""Publications of the warehouse: identity, journal states and swap entries (decisions D05.1, D05.2;
contracts C2 and C5).

A publication writes immutable directories (``…/pub=<publication_id>/``) and records, per table or
fact partition, the location visible now (``old_location``) and the one it will swap in
(``new_location``). Etapa 6 leaves the publication ``STAGED`` with every entry ``PENDING``; Etapa 7
validates, locks the gate and swaps.
"""

from __future__ import annotations

import re
import secrets
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum

from medicitas_analytics.domain.warehouse import FACT_PARTITION_COLUMN


class PublicationStatus(str, Enum):
    """``publication.status`` (contract C5)."""

    PLANNED = "PLANNED"
    STAGED = "STAGED"
    VALIDATED = "VALIDATED"
    LOCKED = "LOCKED"
    SWAPPING = "SWAPPING"
    COMPLETED = "COMPLETED"
    ROLLED_BACK = "ROLLED_BACK"
    FAILED = "FAILED"

    @property
    def is_terminal(self) -> bool:
        return self in _TERMINAL

    @property
    def is_buildable(self) -> bool:
        """Nothing of it is visible yet: its directories can be (re)written by the build jobs."""
        return self in _BUILDABLE


_TERMINAL = frozenset({PublicationStatus.COMPLETED, PublicationStatus.ROLLED_BACK, PublicationStatus.FAILED})
_BUILDABLE = frozenset({PublicationStatus.PLANNED, PublicationStatus.STAGED})


class SwapStatus(str, Enum):
    """``publication_partition.status`` (contract C5)."""

    PENDING = "PENDING"
    SWAPPED = "SWAPPED"
    ROLLED_BACK = "ROLLED_BACK"


_TIMESTAMP_FORMAT = "%Y%m%dT%H%M%SZ"
_PUBLICATION_ID_PATTERN = re.compile(r"^pub-(?P<stamp>\d{8}T\d{6}Z)-(?P<suffix>[0-9a-f]{8})$")
_MONTH_PATTERN = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


@dataclass(frozen=True, order=True)
class PublicationId:
    """``pub-<yyyymmddThhmmssZ>-<8 hex>`` (contract C2). Parsing it before it reaches a path or a
    SQL literal keeps both safe."""

    created_at: datetime
    suffix: str

    def __post_init__(self) -> None:
        if self.created_at.tzinfo is None:
            raise ValueError("PublicationId.created_at must be timezone-aware")
        if not re.fullmatch(r"[0-9a-f]{8}", self.suffix):
            raise ValueError(f"invalid publication id suffix {self.suffix!r}")

    def __str__(self) -> str:
        return f"pub-{self.created_at.astimezone(timezone.utc).strftime(_TIMESTAMP_FORMAT)}-{self.suffix}"

    @classmethod
    def parse(cls, value: str) -> PublicationId:
        match = _PUBLICATION_ID_PATTERN.match(value)
        if match is None:
            raise ValueError(f"invalid publication id {value!r}")
        created_at = datetime.strptime(match["stamp"], _TIMESTAMP_FORMAT).replace(tzinfo=timezone.utc)
        return cls(created_at, match["suffix"])

    @classmethod
    def new(cls, now: datetime, token: Callable[[], str] = lambda: secrets.token_hex(4)) -> PublicationId:
        return cls(now.astimezone(timezone.utc).replace(microsecond=0), token())


def fact_partition_spec(month: str) -> str:
    """``scheduled_month=YYYY-MM``: the ``partition_spec`` of a fact partition in the journal."""
    if not _MONTH_PATTERN.match(month):
        raise ValueError(f"invalid scheduled month {month!r}")
    return f"{FACT_PARTITION_COLUMN}={month}"


@dataclass(frozen=True)
class Publication:
    """A ``publication`` row of the journal (contract C5)."""

    publication_id: str
    dag_run_id: str | None
    mode: str
    batch_ids: tuple[str, ...]
    status: PublicationStatus
    created_at: datetime
    error: str | None = None


@dataclass(frozen=True)
class SwapEntry:
    """One journal row: what Etapa 7 swaps for a table (``partition_spec = ''``) or a partition.
    ``old_location`` None = the partition does not exist yet (its rollback is ``DROP PARTITION``)."""

    table_name: str
    partition_spec: str
    old_location: str | None
    new_location: str
    status: SwapStatus = SwapStatus.PENDING


@dataclass(frozen=True)
class RunSummary:
    """The ``run_metrics`` counters of one run that built a publication (``meta.pipeline_runs``)."""

    run_id: str
    rows_read: int
    rows_valid: int
    rows_rejected: int
    rows_applied: int
