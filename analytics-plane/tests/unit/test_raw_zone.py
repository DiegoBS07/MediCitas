"""Raw zone writer and inspector on a temporary lake (steps 4.4.6 and 4.5, decision D02.5)."""

import gzip
import hashlib
from pathlib import Path

import pytest

from medicitas_analytics.config import ExecutionSpace, LakePaths
from medicitas_analytics.domain.batches import ExtractionMode
from medicitas_analytics.domain.manifest import BatchManifest
from medicitas_analytics.infrastructure.oltp import JsonRecordSerializer
from medicitas_analytics.infrastructure.raw import RawBatchInspector, RawBatchWriter

BATCH_ID = "initial-20261205T150000Z-42"
SOURCES = ("appointments", "clinics")


@pytest.fixture
def lake(tmp_path: Path) -> LakePaths:
    paths = LakePaths.for_space(tmp_path, ExecutionSpace.TEST)
    paths.incoming_root.mkdir(parents=True)
    return paths


def _write_batch(lake: LakePaths, appointments: int, rows_per_file: int) -> BatchManifest:
    writer = RawBatchWriter(lake, JsonRecordSerializer(), rows_per_file)
    with writer.open(BATCH_ID, SOURCES) as sink:
        for index in range(appointments):
            sink.write("appointments", {"appointment_id": f"a{index}", "version": 1})
        sources = sink.finish()
    manifest = BatchManifest(BATCH_ID, ExtractionMode.INITIAL, "t0", "t1", "10:12:", None, "10", sources)
    writer.write_manifest(manifest)
    return manifest


def test_parts_roll_over_and_empty_sources_get_one_empty_part(lake: LakePaths) -> None:
    manifest = _write_batch(lake, appointments=5, rows_per_file=2)

    assert [(f.name, f.records) for f in manifest.sources["appointments"].files] == [
        ("part-00000.jsonl.gz", 2), ("part-00001.jsonl.gz", 2), ("part-00002.jsonl.gz", 1)]
    assert [(f.name, f.records) for f in manifest.sources["clinics"].files] == [("part-00000.jsonl.gz", 0)]


def test_checksum_is_of_the_compressed_bytes_on_disk(lake: LakePaths) -> None:
    manifest = _write_batch(lake, appointments=3, rows_per_file=10)
    part = manifest.sources["appointments"].files[0]
    path = lake.incoming_source(BATCH_ID, "appointments") / part.name

    assert hashlib.sha256(path.read_bytes()).hexdigest() == part.sha256
    assert gzip.decompress(path.read_bytes()).decode().splitlines()[0] == '{"appointment_id":"a0","version":1}'


def test_nothing_is_final_until_promote(lake: LakePaths) -> None:
    _write_batch(lake, appointments=1, rows_per_file=10)

    assert not lake.raw_batch("appointments", BATCH_ID).exists()
    assert (lake.incoming_source(BATCH_ID, "clinics") / "_manifest.json").exists()


def test_promote_renames_every_source_and_inspector_remeasures(lake: LakePaths) -> None:
    manifest = _write_batch(lake, appointments=3, rows_per_file=2)
    RawBatchWriter(lake, JsonRecordSerializer(), 2).promote(BATCH_ID, SOURCES)
    inspector = RawBatchInspector(lake)

    assert not lake.incoming_batch(BATCH_ID).exists()
    for source in SOURCES:
        assert inspector.read_manifest(source, BATCH_ID) == manifest
        for part in manifest.sources[source].files:
            measured = inspector.measure(source, BATCH_ID, part.name)
            assert (measured.records, measured.sha256) == (part.records, part.sha256)
    assert [r["appointment_id"] for r in inspector.iter_records("appointments", BATCH_ID)] == ["a0", "a1", "a2"]


def test_discard_removes_incoming_and_partially_promoted_directories(lake: LakePaths) -> None:
    writer = RawBatchWriter(lake, JsonRecordSerializer(), 10)
    _write_batch(lake, appointments=1, rows_per_file=10)
    # Simulates a crash after promoting only the first source.
    lake.raw_source_root("appointments").mkdir()
    lake.incoming_source(BATCH_ID, "appointments").rename(lake.raw_batch("appointments", BATCH_ID))

    removed = writer.discard(BATCH_ID, SOURCES)

    assert set(removed) == {lake.incoming_batch(BATCH_ID), lake.raw_batch("appointments", BATCH_ID)}
    assert writer.incoming_batch_ids() == []
    assert not lake.raw_batch("appointments", BATCH_ID).exists()


def test_open_refuses_an_existing_incoming_batch(lake: LakePaths) -> None:
    writer = RawBatchWriter(lake, JsonRecordSerializer(), 10)
    writer.open(BATCH_ID, SOURCES).finish()

    with pytest.raises(FileExistsError):
        writer.open(BATCH_ID, SOURCES)
