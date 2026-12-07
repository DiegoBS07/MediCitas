"""Batch manifest ``_manifest.json`` (contract C3).

The manifest is the batch's own record of its window (snapshot, ``xmin_from``, ``xmin_to``), schema
version, record counts and SHA-256 per file. A copy of the full manifest is written in the
directory of every source, so each source directory can be audited on its own.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from medicitas_analytics.domain.batches import BatchStatus, ExtractionMode

MANIFEST_FILE_NAME = "_manifest.json"
SCHEMA_VERSION = 1


class ManifestError(ValueError):
    """A manifest is missing fields or is internally inconsistent."""


@dataclass(frozen=True)
class ManifestFile:
    name: str
    records: int
    sha256: str

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "records": self.records, "sha256": self.sha256}


@dataclass(frozen=True)
class SourceManifest:
    files: tuple[ManifestFile, ...]

    @property
    def records(self) -> int:
        return sum(part.records for part in self.files)

    def to_dict(self) -> dict[str, Any]:
        return {"files": [part.to_dict() for part in self.files], "records": self.records}


@dataclass(frozen=True)
class BatchManifest:
    batch_id: str
    mode: ExtractionMode
    created_at_utc: str
    completed_at_utc: str
    snapshot: str | None
    xmin_from: str | None
    xmin_to: str | None
    sources: dict[str, SourceManifest] = field(default_factory=dict)
    schema_version: int = SCHEMA_VERSION
    status: BatchStatus = BatchStatus.COMPLETE

    @property
    def record_counts(self) -> dict[str, int]:
        return {source: entry.records for source, entry in self.sources.items()}

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "mode": self.mode.value,
            "schema_version": self.schema_version,
            "created_at_utc": self.created_at_utc,
            "completed_at_utc": self.completed_at_utc,
            "snapshot": self.snapshot,
            "xmin_from": self.xmin_from,
            "xmin_to": self.xmin_to,
            "sources": {source: entry.to_dict() for source, entry in sorted(self.sources.items())},
            "status": self.status.value,
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2, sort_keys=False) + "\n"

    @classmethod
    def from_json(cls, text: str) -> BatchManifest:
        try:
            data = json.loads(text)
            sources = {
                source: SourceManifest(
                    files=tuple(
                        ManifestFile(name=part["name"], records=int(part["records"]), sha256=part["sha256"])
                        for part in entry["files"]
                    )
                )
                for source, entry in data["sources"].items()
            }
            manifest = cls(
                batch_id=data["batch_id"],
                mode=ExtractionMode(data["mode"]),
                created_at_utc=data["created_at_utc"],
                completed_at_utc=data["completed_at_utc"],
                snapshot=data["snapshot"],
                xmin_from=data["xmin_from"],
                xmin_to=data["xmin_to"],
                sources=sources,
                schema_version=int(data["schema_version"]),
                status=BatchStatus(data["status"]),
            )
        except (ValueError, KeyError, TypeError) as error:
            raise ManifestError(f"malformed manifest: {error}") from None

        for source, entry in data["sources"].items():
            if int(entry["records"]) != manifest.sources[source].records:
                raise ManifestError(f"source {source}: declared records do not match the sum of its files")
        return manifest
