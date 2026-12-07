"""Use case: register raw batches already written with their manifest (``mode=fixture``, step 8.3;
decisions D10.3, D06.2).

The control set (Etapa 10) and other prepared batches are not extracted from the OLTP: they arrive as
directories laid out like the extractor's ``raw/_incoming`` (``<fixture_path>/<batch_id>/<source>/``
with ``part-*.jsonl.gz`` and a copy of the C3 manifest in every source). Registering one follows the
normal protocol from the point where the extractor would rename it:

1. copy every source directory to ``raw/<source>/batch_id=<batch_id>/`` (replacing a partial copy);
2. control: WRITING (window and schema version from the manifest) → COMPLETE (counts and files with
   their SHA-256 from the manifest);
3. ``validate_raw`` then validates it exactly like an extracted batch (manifest copies identical,
   checksums and line counts measured from disk) before anything can stage it.

Batches are registered in ``batch_id`` order (``fixture-<UTC>-<n>`` sorts by creation); a batch already
known to the control database is skipped, so registering the same folder again is harmless. Refused in
the ``main`` space: fixtures never mix with the real OLTP data (C1). The manifest must carry the batch
window (``snapshot``, ``xmin_to``), like an extracted batch.

Ids: ``fixture-<UTC>-<n>`` (control set, any test/perf space) or ``perf-<UTC>-<n>`` (the performance
generator of step 10.3, only in the ``perf`` space); the manifest's mode must match the id.
"""

from __future__ import annotations

import logging
import shutil
from dataclasses import dataclass
from pathlib import Path

from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.config.settings import ConfigurationError
from medicitas_analytics.config.spaces import ExecutionSpace
from medicitas_analytics.domain.batches import BatchId, ExtractionMode, Snapshot
from medicitas_analytics.domain.errors import DataError
from medicitas_analytics.domain.manifest import MANIFEST_FILE_NAME, BatchManifest, ManifestError
from medicitas_analytics.domain.sources import ALL_SOURCES
from medicitas_analytics.infrastructure.control import ControlRepository

logger = logging.getLogger(__name__)

SOURCE_NAMES: tuple[str, ...] = tuple(spec.source.value for spec in ALL_SOURCES)
# Modes of prepared batches each space accepts (perf batches never reach the test space).
PREPARED_MODES: dict[ExecutionSpace, frozenset[ExtractionMode]] = {
    ExecutionSpace.TEST: frozenset({ExtractionMode.FIXTURE}),
    ExecutionSpace.PERF: frozenset({ExtractionMode.FIXTURE, ExtractionMode.PERF}),
}


class FixtureError(DataError):
    """A fixture batch is malformed (layout, id or manifest)."""


@dataclass(frozen=True)
class FixtureRegistration:
    registered: tuple[str, ...]
    skipped: tuple[str, ...]


class RegisterFixtureBatches:
    def __init__(self, control: ControlRepository, lake: LakePaths, space: ExecutionSpace) -> None:
        if space is ExecutionSpace.MAIN:
            raise ConfigurationError("fixture batches are not allowed in the main space")
        self._control = control
        self._lake = lake
        self._modes = PREPARED_MODES[space]

    def run(self, fixture_path: Path) -> FixtureRegistration:
        if not fixture_path.is_dir():
            raise FixtureError(f"fixture path {fixture_path} is not a directory")
        registered: list[str] = []
        skipped: list[str] = []
        for directory in sorted(path for path in fixture_path.iterdir() if path.is_dir()):
            batch_id = directory.name
            if self._control.get_batch(batch_id) is not None:
                skipped.append(batch_id)
                continue
            self._register(directory, self._manifest(directory, self._modes))
            registered.append(batch_id)
        logger.info("fixture batches registered", extra={"fields": {
            "fixture_path": str(fixture_path), "registered": registered, "skipped": skipped}})
        return FixtureRegistration(tuple(registered), tuple(skipped))

    @staticmethod
    def _manifest(directory: Path, modes: frozenset[ExtractionMode]) -> BatchManifest:
        batch_id = directory.name
        try:
            parsed = BatchId.parse(batch_id)
        except ValueError as error:
            raise FixtureError(str(error)) from None
        if parsed.mode not in modes:
            allowed = " or ".join(sorted(f"{mode.value}-<UTC>-<n>" for mode in modes))
            raise FixtureError(f"{batch_id}: prepared batches of this space must use the {allowed} id")
        missing = [source for source in SOURCE_NAMES if not (directory / source / MANIFEST_FILE_NAME).is_file()]
        if missing:
            raise FixtureError(f"{batch_id}: sources without {MANIFEST_FILE_NAME}: {missing}")
        try:
            manifest = BatchManifest.from_json((directory / SOURCE_NAMES[0] / MANIFEST_FILE_NAME).read_text("utf-8"))
        except ManifestError as error:
            raise FixtureError(f"{batch_id}: {error}") from None
        if manifest.batch_id != batch_id or manifest.mode is not parsed.mode:
            raise FixtureError(f"{batch_id}: the manifest describes {manifest.batch_id} ({manifest.mode.value})")
        if manifest.snapshot is None or manifest.xmin_to is None:
            raise FixtureError(f"{batch_id}: the manifest must carry snapshot and xmin_to")
        return manifest

    def _register(self, directory: Path, manifest: BatchManifest) -> None:
        batch_id = manifest.batch_id
        for source in SOURCE_NAMES:
            target = self._lake.raw_batch(source, batch_id)
            if target.exists():
                shutil.rmtree(target)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(directory / source, target)
        snapshot = Snapshot(text=manifest.snapshot, xmin=manifest.xmin_to, xmax=manifest.xmin_to)
        self._control.register_writing(batch_id, manifest.mode, snapshot, manifest.xmin_from,
                                       manifest.schema_version, str(self._lake.raw_root))
        files = [{"source": source, "path": f"{source}/batch_id={batch_id}/{part.name}", **part.to_dict()}
                 for source, entry in manifest.sources.items() for part in entry.files]
        self._control.mark_complete(batch_id, manifest.record_counts, files, str(self._lake.raw_root))
