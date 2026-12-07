"""Packages the hand-written control set into raw batches with their C3 manifest (step 10.1; D10.3).

The records are written by hand in ``source/<batch_id>/<source>.jsonl`` (readable, reviewed line by
line; ``expected/control-walkthrough.md`` derives every expected value from them). This script only
packages them, changing no record: each file becomes ``batches/<batch_id>/<source>/part-00000.jsonl.gz``
(gzip with ``mtime=0``, so the bytes and their SHA-256 are reproducible) plus a copy of the C3 manifest
in every source — the layout ``register_fixtures`` expects (``mode=fixture``).

    python tests/fixtures/control/build_control_batches.py            # rewrite batches/
    python tests/fixtures/control/build_control_batches.py --check    # fail if batches/ is stale

Batch ``fixture-<UTC>-<n>`` gets the window ``snapshot = "<n>:<n>:"``, ``xmin_from = n-1`` (none for the
first) and ``xmin_to = n``: fixtures have no OLTP snapshot, but the protocol needs a window.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import shutil
import sys
import tempfile
from datetime import timezone
from pathlib import Path

from medicitas_analytics.domain.batches import BatchId, ExtractionMode
from medicitas_analytics.domain.manifest import MANIFEST_FILE_NAME, BatchManifest, ManifestFile, SourceManifest
from medicitas_analytics.domain.sources import ALL_SOURCES

HERE = Path(__file__).resolve().parent
SOURCE = HERE / "source"
BATCHES = HERE / "batches"
PART = "part-00000.jsonl.gz"


def build(target: Path) -> list[str]:
    built = []
    for directory in sorted(path for path in SOURCE.iterdir() if path.is_dir()):
        batch = BatchId.parse(directory.name)
        number = batch.sequence
        sources: dict[str, SourceManifest] = {}
        for spec in ALL_SOURCES:
            raw = (directory / f"{spec.source.value}.jsonl").read_bytes()
            lines = raw.count(b"\n")
            content = gzip.compress(raw, mtime=0)
            out = target / directory.name / spec.source.value
            out.mkdir(parents=True, exist_ok=True)
            (out / PART).write_bytes(content)
            sources[spec.source.value] = SourceManifest(
                files=(ManifestFile(PART, lines, hashlib.sha256(content).hexdigest()),))
        stamp = batch.created_at.astimezone(timezone.utc).isoformat()
        manifest = BatchManifest(
            batch_id=directory.name, mode=ExtractionMode.FIXTURE, created_at_utc=stamp, completed_at_utc=stamp,
            snapshot=f"{number}:{number}:", xmin_from=None if number == 1 else str(number - 1),
            xmin_to=str(number), sources=sources,
        )
        for spec in ALL_SOURCES:
            (target / directory.name / spec.source.value / MANIFEST_FILE_NAME).write_text(manifest.to_json(), "utf-8")
        built.append(directory.name)
    return built


def same_tree(left: Path, right: Path) -> bool:
    files = sorted(path.relative_to(left) for path in left.rglob("*") if path.is_file())
    return files == sorted(path.relative_to(right) for path in right.rglob("*") if path.is_file()) and all(
        (left / name).read_bytes() == (right / name).read_bytes() for name in files)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="only verify that batches/ matches source/")
    args = parser.parse_args()
    if args.check:
        with tempfile.TemporaryDirectory() as scratch:
            build(Path(scratch))
            if not same_tree(Path(scratch), BATCHES):
                print("batches/ is stale: run build_control_batches.py", file=sys.stderr)
                return 1
        print("batches/ matches source/")
        return 0
    if BATCHES.exists():
        shutil.rmtree(BATCHES)
    print("built", build(BATCHES))
    return 0


if __name__ == "__main__":
    sys.exit(main())
