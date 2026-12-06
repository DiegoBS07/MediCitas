"""Use case: validate COMPLETE raw batches and advance the checkpoint (step 4.5, decision D02.5).

Every file is re-read from disk: record counts and SHA-256 must match the manifest, every source's
manifest copy must be identical and agree with the control record. A consistent batch becomes
VALIDATED and the checkpoint advances in the same control transaction; an inconsistent one becomes
FAILED and the checkpoint stays where it was. Batches are validated in extraction order; validating
one that is already VALIDATED is a no-op (safe task retries).
"""

from __future__ import annotations

import gzip
import logging
import zlib
from collections.abc import Collection
from dataclasses import dataclass

from medicitas_analytics.domain.errors import DataError
from medicitas_analytics.domain.batches import BatchStatus, ExtractionMode
from medicitas_analytics.domain.manifest import BatchManifest, ManifestError
from medicitas_analytics.domain.sources import ALL_SOURCES
from medicitas_analytics.infrastructure.control import ControlRepository, RawBatchRecord
from medicitas_analytics.infrastructure.raw import RawBatchInspector

logger = logging.getLogger(__name__)

EXPECTED_SOURCES = frozenset(spec.source.value for spec in ALL_SOURCES)


class ValidationError(DataError):
    """The requested batch cannot be validated (unknown id or wrong state)."""


@dataclass(frozen=True)
class ValidationOutcome:
    batch_id: str
    valid: bool
    problems: tuple[str, ...] = ()
    checkpoint_advanced: bool = False


class ValidateRawBatch:
    def __init__(self, control: ControlRepository, inspector: RawBatchInspector) -> None:
        self._control = control
        self._inspector = inspector

    def run(self, batch_id: str | None = None,
            modes: Collection[ExtractionMode] | None = None) -> list[ValidationOutcome]:
        if batch_id is not None:
            record = self._control.get_batch(batch_id)
            if record is None:
                raise ValidationError(f"unknown batch {batch_id}")
            if record.status is BatchStatus.VALIDATED:
                return [ValidationOutcome(batch_id, valid=True)]
            if record.status is not BatchStatus.COMPLETE:
                raise ValidationError(f"batch {batch_id} is {record.status.value}, not COMPLETE")
            pending = [record]
        else:
            pending = [record for record in self._control.batches_with_status(BatchStatus.COMPLETE)
                       if modes is None or record.mode in modes]

        return [self._validate(record) for record in pending]

    def _validate(self, record: RawBatchRecord) -> ValidationOutcome:
        problems = tuple(self._problems(record))
        if problems:
            self._control.mark_failed(record.batch_id, "; ".join(problems))
            logger.error("batch failed validation", extra={"fields": {
                "batch_id": record.batch_id, "problems": list(problems)}})
            return ValidationOutcome(record.batch_id, valid=False, problems=problems)

        advanced = self._control.mark_validated_and_advance(record.batch_id, sorted(EXPECTED_SOURCES))
        logger.info("batch validated", extra={"fields": {
            "batch_id": record.batch_id, "checkpoint_advanced": advanced, "xmin_to": record.xmin_to}})
        return ValidationOutcome(record.batch_id, valid=True, checkpoint_advanced=advanced)

    def _problems(self, record: RawBatchRecord) -> list[str]:
        if set(record.record_counts) != EXPECTED_SOURCES:
            return [f"control lists sources {sorted(record.record_counts)}, expected {sorted(EXPECTED_SOURCES)}"]

        manifests: dict[str, BatchManifest] = {}
        problems: list[str] = []
        for source in sorted(EXPECTED_SOURCES):
            try:
                manifests[source] = self._inspector.read_manifest(source, record.batch_id)
            except (OSError, ManifestError) as error:
                problems.append(f"{source}: manifest unreadable ({error})")
        if problems:
            return problems

        reference = next(iter(manifests.values()))
        problems += [f"{source}: manifest copy differs from the others"
                     for source, manifest in manifests.items() if manifest != reference]
        problems += self._compare_with_control(reference, record)
        problems += self._measure_files(reference, record)
        return problems

    @staticmethod
    def _compare_with_control(manifest: BatchManifest, record: RawBatchRecord) -> list[str]:
        expected = {
            "batch_id": record.batch_id,
            "mode": record.mode,
            "status": BatchStatus.COMPLETE,
            "schema_version": record.schema_version,
            "snapshot": record.snapshot,
            "xmin_from": record.xmin_from,
            "xmin_to": record.xmin_to,
            "record_counts": record.record_counts,
        }
        return [f"manifest {name} = {getattr(manifest, name)!r}, control has {value!r}"
                for name, value in expected.items() if getattr(manifest, name) != value]

    def _measure_files(self, manifest: BatchManifest, record: RawBatchRecord) -> list[str]:
        control_digests = {(entry["source"], entry["name"]): entry["sha256"] for entry in record.files}
        problems = []
        for source, entry in sorted(manifest.sources.items()):
            for part in entry.files:
                label = f"{source}/{part.name}"
                if control_digests.get((source, part.name)) != part.sha256:
                    problems.append(f"{label}: checksum differs between manifest and control")
                try:
                    measured = self._inspector.measure(source, record.batch_id, part.name)
                except (OSError, EOFError, gzip.BadGzipFile, zlib.error) as error:
                    problems.append(f"{label}: unreadable ({error})")
                    continue
                if measured.sha256 != part.sha256:
                    problems.append(f"{label}: SHA-256 on disk differs from the manifest")
                if measured.records != part.records:
                    problems.append(f"{label}: {measured.records} records on disk, manifest says {part.records}")
        return problems
