"""Use case: extract one raw batch from the OLTP (step 4.4; decisions D02.1–D02.5, D03.2).

1. Recover: interrupted batches (WRITING) and orphan ``_incoming`` directories are marked ABANDONED
   and their files removed; nothing they wrote is ever read as a batch.
2. Starting point: ``initial`` reads everything and is refused once a checkpoint exists;
   ``incremental`` reads appointments with ``change_xid >= xmin`` of the last validated snapshot.
3. One REPEATABLE READ READ ONLY snapshot for appointments and the scheduler dimensions;
   specialties from the catalog in a second read-only connection.
4. Parts in ``_incoming`` → manifest → atomic rename → COMPLETE in control.

The checkpoint is NOT advanced here: only ``ValidateRawBatch`` does, after re-reading the files.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from medicitas_analytics.domain.errors import DataError
from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.domain.batches import BatchId, BatchStatus, ExtractionMode, Snapshot
from medicitas_analytics.domain.manifest import SCHEMA_VERSION, BatchManifest, SourceManifest
from medicitas_analytics.domain.sources import ALL_SOURCES, APPOINTMENTS, CATALOG_SOURCES, SCHEDULER_SOURCES, SourceSpec
from medicitas_analytics.infrastructure.control import ControlRepository
from medicitas_analytics.infrastructure.faults import FaultInjector, FaultPoint
from medicitas_analytics.infrastructure.oltp import OltpReader
from medicitas_analytics.infrastructure.raw import RawBatchSink, RawBatchWriter

logger = logging.getLogger(__name__)

SOURCE_NAMES: tuple[str, ...] = tuple(spec.source.value for spec in ALL_SOURCES)
EXTRACTION_MODES = (ExtractionMode.INITIAL, ExtractionMode.INCREMENTAL)
_ID_RETRY_SECONDS = 0.25


class ExtractionError(DataError):
    """The extraction cannot start (wrong mode for the current checkpoint state)."""


@dataclass(frozen=True)
class ExtractionResult:
    batch_id: str
    mode: ExtractionMode
    snapshot: Snapshot
    xmin_from: str | None
    record_counts: dict[str, int]


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class ExtractBatch:
    def __init__(
        self,
        control: ControlRepository,
        scheduler: OltpReader,
        catalog: OltpReader,
        writer: RawBatchWriter,
        lake: LakePaths,
        faults: FaultInjector,
        clock: Callable[[], datetime] = utc_now,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._control = control
        self._scheduler = scheduler
        self._catalog = catalog
        self._writer = writer
        self._lake = lake
        self._faults = faults
        self._clock = clock
        self._sleep = sleep

    def run(self, mode: ExtractionMode) -> ExtractionResult:
        if mode not in EXTRACTION_MODES:
            raise ExtractionError(f"mode {mode.value} is not extracted from the OLTP")
        self.recover_interrupted()
        xmin_from = self._starting_point(mode)

        with self._scheduler.snapshot_session() as session:
            snapshot = session.snapshot
            new_id = self._unused_batch_id(mode, snapshot)
            batch_id, created_at = str(new_id), new_id.created_at
            self._control.register_writing(batch_id, mode, snapshot, xmin_from, SCHEMA_VERSION,
                                           str(self._lake.incoming_batch(batch_id)))
            logger.info("batch registered", extra={"fields": {
                "batch_id": batch_id, "mode": mode.value, "snapshot": snapshot.text, "xmin_from": xmin_from}})

            with self._writer.open(batch_id, SOURCE_NAMES) as sink:
                for spec in SCHEDULER_SOURCES:
                    since = xmin_from if spec.change_column is not None else None
                    self._copy(session.stream(spec, since), spec, sink)
                with self._catalog.snapshot_session() as catalog_session:
                    for spec in CATALOG_SOURCES:
                        self._copy(catalog_session.stream(spec), spec, sink)
                sources = sink.finish()

        manifest = BatchManifest(
            batch_id=batch_id,
            mode=mode,
            created_at_utc=created_at.isoformat(),
            completed_at_utc=self._clock().isoformat(),
            snapshot=snapshot.text,
            xmin_from=xmin_from,
            xmin_to=snapshot.xmin,
            sources=sources,
        )
        self._writer.write_manifest(manifest)
        self._faults.reached(FaultPoint.EXTRACT_BEFORE_RENAME)
        self._writer.promote(batch_id, SOURCE_NAMES)
        self._control.mark_complete(batch_id, manifest.record_counts, self._file_entries(batch_id, sources),
                                    str(self._lake.raw_root))
        logger.info("batch complete", extra={"fields": {"batch_id": batch_id, "records": manifest.record_counts}})
        return ExtractionResult(batch_id, mode, snapshot, xmin_from, manifest.record_counts)

    # -- recovery ---------------------------------------------------------------------------------
    def recover_interrupted(self) -> list[str]:
        """Marks interrupted attempts ABANDONED and removes their files. Returns their ids."""
        abandoned = []
        for record in self._control.batches_with_status(BatchStatus.WRITING):
            removed = self._writer.discard(record.batch_id, SOURCE_NAMES)
            self._control.mark_abandoned(record.batch_id, self._abandon_reason(removed))
            abandoned.append(record.batch_id)
            logger.warning("interrupted batch abandoned", extra={"fields": {
                "batch_id": record.batch_id, "removed": [str(path) for path in removed]}})

        for batch_id in self._writer.incoming_batch_ids():
            record = self._control.get_batch(batch_id)
            if record is not None and record.status in (BatchStatus.COMPLETE, BatchStatus.VALIDATED):
                # Promoted batch: only a stray (empty) incoming directory can remain.
                self._writer.discard(batch_id, SOURCE_NAMES, include_promoted=False)
                continue
            removed = self._writer.discard(batch_id, SOURCE_NAMES)
            if record is None:
                self._register_orphan(batch_id, removed)
                abandoned.append(batch_id)
            logger.warning("orphan incoming directory removed", extra={"fields": {
                "batch_id": batch_id, "removed": [str(path) for path in removed]}})
        return abandoned

    def _register_orphan(self, batch_id: str, removed: Iterable[object]) -> None:
        try:
            mode = BatchId.parse(batch_id).mode
        except ValueError:
            logger.warning("orphan incoming directory with a foreign name", extra={"fields": {"name": batch_id}})
            return
        self._control.register_abandoned(batch_id, mode, SCHEMA_VERSION, str(self._lake.incoming_batch(batch_id)),
                                         self._abandon_reason(removed))

    @staticmethod
    def _abandon_reason(removed: Iterable[object]) -> str:
        paths = ", ".join(str(path) for path in removed) or "nothing on disk"
        return f"interrupted attempt discarded by the next extraction; removed: {paths}"

    # -- extraction -------------------------------------------------------------------------------
    def _unused_batch_id(self, mode: ExtractionMode, snapshot: Snapshot) -> BatchId:
        """``<mode>-<UTC second>-<xmax>`` is unique unless a retry starts within the same second
        and no OLTP transaction got an xid in between (same xmax), e.g. right after an abandoned
        attempt. Then the extraction waits for the next second instead of reusing the id."""
        while True:
            candidate = BatchId(mode, self._clock(), snapshot.xmax_value)
            if self._control.get_batch(str(candidate)) is None:
                return candidate
            self._sleep(_ID_RETRY_SECONDS)

    def _starting_point(self, mode: ExtractionMode) -> str | None:
        if mode is ExtractionMode.INITIAL:
            if self._control.has_any_checkpoint():
                raise ExtractionError("initial load refused: an extraction checkpoint already exists "
                                      "(use --mode incremental)")
            return None
        checkpoint = self._control.checkpoint(APPOINTMENTS.source.value)
        if checkpoint is None:
            raise ExtractionError("incremental load refused: no validated checkpoint yet (run --mode initial)")
        return checkpoint.snapshot_xmin

    def _copy(self, rows: Iterable[Mapping[str, Any]], spec: SourceSpec, sink: RawBatchSink) -> None:
        for row in rows:
            written = sink.write(spec.source.value, row)
            self._faults.reached(FaultPoint.EXTRACT_AFTER_N_ROWS, written)

    @staticmethod
    def _file_entries(batch_id: str, sources: Mapping[str, SourceManifest]) -> list[dict[str, Any]]:
        return [
            {"source": source, "path": f"{source}/batch_id={batch_id}/{part.name}", **part.to_dict()}
            for source, entry in sources.items()
            for part in entry.files
        ]
