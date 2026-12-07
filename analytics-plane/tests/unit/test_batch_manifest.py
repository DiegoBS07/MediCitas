"""Batch manifest of contract C3."""

import json

import pytest

from medicitas_analytics.domain.batches import BatchStatus, ExtractionMode
from medicitas_analytics.domain.manifest import BatchManifest, ManifestError, ManifestFile, SourceManifest


def _manifest() -> BatchManifest:
    return BatchManifest(
        batch_id="incremental-20261205T150000Z-48213",
        mode=ExtractionMode.INCREMENTAL,
        created_at_utc="2026-12-05T15:00:00+00:00",
        completed_at_utc="2026-12-05T15:00:02+00:00",
        snapshot="48190:48213:48201",
        xmin_from="48100",
        xmin_to="48190",
        sources={
            "appointments": SourceManifest(files=(
                ManifestFile("part-00000.jsonl.gz", 100, "a" * 64),
                ManifestFile("part-00001.jsonl.gz", 20, "b" * 64),
            )),
            "clinics": SourceManifest(files=(ManifestFile("part-00000.jsonl.gz", 3, "c" * 64),)),
        },
    )


def test_serialized_form_follows_contract_c3() -> None:
    data = json.loads(_manifest().to_json())

    assert data == {
        "batch_id": "incremental-20261205T150000Z-48213",
        "mode": "incremental",
        "schema_version": 1,
        "created_at_utc": "2026-12-05T15:00:00+00:00",
        "completed_at_utc": "2026-12-05T15:00:02+00:00",
        "snapshot": "48190:48213:48201",
        "xmin_from": "48100",
        "xmin_to": "48190",
        "sources": {
            "appointments": {
                "files": [
                    {"name": "part-00000.jsonl.gz", "records": 100, "sha256": "a" * 64},
                    {"name": "part-00001.jsonl.gz", "records": 20, "sha256": "b" * 64},
                ],
                "records": 120,
            },
            "clinics": {"files": [{"name": "part-00000.jsonl.gz", "records": 3, "sha256": "c" * 64}], "records": 3},
        },
        "status": "COMPLETE",
    }


def test_round_trip_and_record_counts() -> None:
    manifest = _manifest()

    parsed = BatchManifest.from_json(manifest.to_json())

    assert parsed == manifest
    assert parsed.status is BatchStatus.COMPLETE
    assert parsed.record_counts == {"appointments": 120, "clinics": 3}


def test_initial_batch_has_no_lower_bound() -> None:
    manifest = BatchManifest("initial-20261205T150000Z-1", ExtractionMode.INITIAL, "t0", "t1", "1:5:", None, "1")

    assert BatchManifest.from_json(manifest.to_json()).xmin_from is None


def test_declared_total_must_match_its_files() -> None:
    data = json.loads(_manifest().to_json())
    data["sources"]["appointments"]["records"] = 121

    with pytest.raises(ManifestError, match="appointments"):
        BatchManifest.from_json(json.dumps(data))


@pytest.mark.parametrize("missing", ["batch_id", "snapshot", "sources", "status"])
def test_missing_fields_are_rejected(missing: str) -> None:
    data = json.loads(_manifest().to_json())
    del data[missing]

    with pytest.raises(ManifestError):
        BatchManifest.from_json(json.dumps(data))


def test_unknown_status_is_rejected() -> None:
    data = json.loads(_manifest().to_json())
    data["status"] = "PARTIAL"

    with pytest.raises(ManifestError):
        BatchManifest.from_json(json.dumps(data))
