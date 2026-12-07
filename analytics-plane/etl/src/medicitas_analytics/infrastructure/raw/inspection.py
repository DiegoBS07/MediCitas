"""Read-side of the raw zone: manifests, re-measured files and records of promoted batches.

Used by the validation of step 4.5 (counts and checksums re-read from disk, never trusted from the
writer's memory) and by the tests.
"""

from __future__ import annotations

import gzip
import hashlib
import json
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.domain.manifest import MANIFEST_FILE_NAME, BatchManifest

_CHUNK = 1 << 20


@dataclass(frozen=True)
class MeasuredFile:
    records: int
    sha256: str


def measure_file(path: Path) -> MeasuredFile:
    """SHA-256 of the compressed bytes and number of JSON Lines records of one raw file, streamed in
    chunks. Raises OSError or gzip errors (``BadGzipFile``/``EOFError``) for missing or truncated files."""
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(_CHUNK), b""):
            digest.update(chunk)
    records = 0
    with gzip.open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(_CHUNK), b""):
            records += chunk.count(b"\n")
    return MeasuredFile(records=records, sha256=digest.hexdigest())


class RawBatchInspector:
    def __init__(self, lake: LakePaths) -> None:
        self._lake = lake

    def batch_directory(self, source: str, batch_id: str) -> Path:
        return self._lake.raw_batch(source, batch_id)

    def read_manifest(self, source: str, batch_id: str) -> BatchManifest:
        """Raises FileNotFoundError or ManifestError."""
        path = self.batch_directory(source, batch_id) / MANIFEST_FILE_NAME
        return BatchManifest.from_json(path.read_text(encoding="utf-8"))

    def measure(self, source: str, batch_id: str, file_name: str) -> MeasuredFile:
        """SHA-256 of the compressed bytes and number of JSON Lines records. Raises OSError or
        gzip errors (``BadGzipFile``/``EOFError``) for missing or truncated files."""
        return measure_file(self.batch_directory(source, batch_id) / file_name)

    def iter_records(self, source: str, batch_id: str) -> Iterator[dict[str, Any]]:
        manifest = self.read_manifest(source, batch_id)
        for part in manifest.sources[source].files:
            with gzip.open(self.batch_directory(source, batch_id) / part.name, "rt", encoding="utf-8") as stream:
                for line in stream:
                    yield json.loads(line)
