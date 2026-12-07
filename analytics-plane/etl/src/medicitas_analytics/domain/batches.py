"""Raw batch identity, lifecycle and extraction snapshot (decisions D02.1 and D02.5, contract C2)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum


class ExtractionMode(str, Enum):
    INITIAL = "initial"
    INCREMENTAL = "incremental"
    FIXTURE = "fixture"
    PERF = "perf"


class BatchStatus(str, Enum):
    """``raw_batch.status`` (contract C5). Only COMPLETE and VALIDATED batches are ready."""

    WRITING = "WRITING"
    COMPLETE = "COMPLETE"
    VALIDATED = "VALIDATED"
    ABANDONED = "ABANDONED"
    FAILED = "FAILED"


class ApplyStatus(str, Enum):
    """``warehouse_apply.status`` (contract C5): application of a VALIDATED batch to the warehouse.
    PENDING while its staging partitions are being written, STAGED once they are complete
    (Etapa 5), PUBLISHED or FAILED after the publication (Etapa 7)."""

    PENDING = "PENDING"
    STAGED = "STAGED"
    PUBLISHED = "PUBLISHED"
    FAILED = "FAILED"


_TIMESTAMP_FORMAT = "%Y%m%dT%H%M%SZ"
_BATCH_ID_PATTERN = re.compile(
    r"^(?P<mode>initial|incremental|fixture|perf)-(?P<stamp>\d{8}T\d{6}Z)-(?P<sequence>\d+)$"
)


@dataclass(frozen=True, order=True)
class BatchId:
    """``<mode>-<yyyymmddThhmmssZ>-<xmax of the snapshot>`` (fixtures/perf: ``-<n>``).

    Unique per snapshot and sortable by creation time within a mode.
    """

    mode: ExtractionMode
    created_at: datetime
    sequence: int

    def __post_init__(self) -> None:
        if self.created_at.tzinfo is None:
            raise ValueError("BatchId.created_at must be timezone-aware")
        if self.sequence < 0:
            raise ValueError("BatchId.sequence must be >= 0")

    def __str__(self) -> str:
        stamp = self.created_at.astimezone(timezone.utc).strftime(_TIMESTAMP_FORMAT)
        return f"{self.mode.value}-{stamp}-{self.sequence}"

    @classmethod
    def parse(cls, value: str) -> BatchId:
        match = _BATCH_ID_PATTERN.match(value)
        if match is None:
            raise ValueError(f"invalid batch id {value!r}")
        created_at = datetime.strptime(match["stamp"], _TIMESTAMP_FORMAT).replace(tzinfo=timezone.utc)
        return cls(ExtractionMode(match["mode"]), created_at, int(match["sequence"]))


@dataclass(frozen=True)
class Snapshot:
    """``pg_current_snapshot()`` of the extraction transaction, with its xmin and xmax as text
    (xid8 values are 64-bit; text keeps them exact end to end)."""

    text: str
    xmin: str
    xmax: str

    @property
    def xmin_value(self) -> int:
        return int(self.xmin)

    @property
    def xmax_value(self) -> int:
        return int(self.xmax)
