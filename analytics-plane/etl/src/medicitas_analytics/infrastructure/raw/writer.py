"""Raw zone writer: the file-system half of the batch protocol (decision D02.5, contract C2).

Layout (developers' decision, Etapa 4): a batch is written under ``raw/_incoming/<batch_id>/<source>/``
as gzip-compressed JSON Lines parts plus a copy of the full manifest, then each source directory is
promoted with an atomic ``rename`` to ``raw/<source>/batch_id=<batch_id>/`` (same volume). Files and
directories are fsynced before the rename, and parents after it, so a promoted batch survives a
crash. A batch is ready only when the control database says COMPLETE; anything left by an
interrupted attempt is removed by ``discard``.
"""

from __future__ import annotations

import gzip
import hashlib
import os
import shutil
from collections.abc import Iterable, Mapping
from pathlib import Path
from types import TracebackType
from typing import Any, BinaryIO

from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.domain.manifest import MANIFEST_FILE_NAME, BatchManifest, ManifestFile, SourceManifest
from medicitas_analytics.infrastructure.oltp.serialization import JsonRecordSerializer

PART_NAME_FORMAT = "part-{index:05d}.jsonl.gz"


def fsync_directory(path: Path) -> None:
    """Persists a directory entry (new files, renames) on POSIX file systems."""
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def write_durably(path: Path, content: bytes) -> None:
    with open(path, "xb") as handle:
        handle.write(content)
        handle.flush()
        os.fsync(handle.fileno())


class _HashingWriter:
    """Binary sink that hashes exactly the bytes written to disk (the compressed stream)."""

    def __init__(self, target: BinaryIO) -> None:
        self._target = target
        self._digest = hashlib.sha256()

    def write(self, data: bytes) -> int:
        self._digest.update(data)
        return self._target.write(data)

    def flush(self) -> None:
        self._target.flush()

    def hexdigest(self) -> str:
        return self._digest.hexdigest()


class _Part:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.records = 0
        self._file = open(path, "xb")
        self._hashing = _HashingWriter(self._file)
        # mtime=0 and no file name: the bytes depend only on the content.
        self._gzip = gzip.GzipFile(filename="", mode="wb", fileobj=self._hashing, mtime=0)

    def write_line(self, line: str) -> None:
        self._gzip.write((line + "\n").encode("utf-8"))
        self.records += 1

    def finish(self) -> ManifestFile:
        self._gzip.close()
        self._file.flush()
        os.fsync(self._file.fileno())
        self._file.close()
        return ManifestFile(name=self.path.name, records=self.records, sha256=self._hashing.hexdigest())

    def abort(self) -> None:
        """Releases the handles without making the part durable (interrupted batch)."""
        try:
            self._gzip.close()
        finally:
            self._file.close()


class _SourceParts:
    """Rolls a source's records over parts of at most ``rows_per_file`` records."""

    def __init__(self, directory: Path, rows_per_file: int) -> None:
        self._directory = directory
        self._rows_per_file = rows_per_file
        self._finished: list[ManifestFile] = []
        self._current: _Part | None = None

    def write_line(self, line: str) -> None:
        if self._current is not None and self._current.records >= self._rows_per_file:
            self._finished.append(self._current.finish())
            self._current = None
        if self._current is None:
            self._current = _Part(self._directory / PART_NAME_FORMAT.format(index=len(self._finished)))
        self._current.write_line(line)

    def finish(self) -> SourceManifest:
        # A source with no records still gets one (empty) part, so every source directory of a
        # batch has the same shape for the staging reader.
        if self._current is None and not self._finished:
            self._current = _Part(self._directory / PART_NAME_FORMAT.format(index=0))
        if self._current is not None:
            self._finished.append(self._current.finish())
            self._current = None
        fsync_directory(self._directory)
        return SourceManifest(files=tuple(self._finished))

    def abort(self) -> None:
        if self._current is not None:
            self._current.abort()
            self._current = None


class RawBatchSink:
    """Open writing session of one batch in ``_incoming``. Use as a context manager; ``finish()``
    makes every part durable and returns the per-source manifest entries."""

    def __init__(self, directories: Mapping[str, Path], serializer: JsonRecordSerializer, rows_per_file: int) -> None:
        self._serializer = serializer
        self._parts = {source: _SourceParts(path, rows_per_file) for source, path in directories.items()}
        self.rows_written = 0

    def write(self, source: str, record: Mapping[str, Any]) -> int:
        """Writes one record and returns the batch's running row count."""
        self._parts[source].write_line(self._serializer.serialize(record))
        self.rows_written += 1
        return self.rows_written

    def finish(self) -> dict[str, SourceManifest]:
        return {source: parts.finish() for source, parts in self._parts.items()}

    def __enter__(self) -> RawBatchSink:
        return self

    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None,
                 traceback: TracebackType | None) -> None:
        if exc_type is not None:
            for parts in self._parts.values():
                parts.abort()


class RawBatchWriter:
    def __init__(self, lake: LakePaths, serializer: JsonRecordSerializer, rows_per_file: int) -> None:
        if rows_per_file < 1:
            raise ValueError("rows_per_file must be >= 1")
        self._lake = lake
        self._serializer = serializer
        self._rows_per_file = rows_per_file

    def open(self, batch_id: str, sources: Iterable[str]) -> RawBatchSink:
        """Creates ``_incoming/<batch_id>/<source>/`` for every source of the batch."""
        batch_directory = self._lake.incoming_batch(batch_id)
        batch_directory.mkdir()
        directories = {}
        for source in sources:
            directory = self._lake.incoming_source(batch_id, source)
            directory.mkdir()
            directories[source] = directory
        fsync_directory(batch_directory)
        fsync_directory(self._lake.incoming_root)
        return RawBatchSink(directories, self._serializer, self._rows_per_file)

    def write_manifest(self, manifest: BatchManifest) -> None:
        """A copy of the full manifest in every source directory of the batch."""
        content = manifest.to_json().encode("utf-8")
        for source in manifest.sources:
            directory = self._lake.incoming_source(manifest.batch_id, source)
            write_durably(directory / MANIFEST_FILE_NAME, content)
            fsync_directory(directory)

    def promote(self, batch_id: str, sources: Iterable[str]) -> None:
        """Atomic rename of each source directory to its final location, then removal of the
        (now empty) incoming directory."""
        for source in sources:
            final_parent = self._lake.raw_source_root(source)
            final_parent.mkdir(exist_ok=True)
            os.rename(self._lake.incoming_source(batch_id, source), self._lake.raw_batch(source, batch_id))
            fsync_directory(final_parent)
        self._lake.incoming_batch(batch_id).rmdir()
        fsync_directory(self._lake.incoming_root)

    def discard(self, batch_id: str, sources: Iterable[str], include_promoted: bool = True) -> list[Path]:
        """Removes what an interrupted attempt left: its ``_incoming`` directory and, unless
        ``include_promoted`` is False, the final directories it had already renamed."""
        candidates = [self._lake.incoming_batch(batch_id)]
        if include_promoted:
            candidates += [self._lake.raw_batch(source, batch_id) for source in sources]
        removed = [path for path in candidates if path.exists()]
        for path in removed:
            shutil.rmtree(path)
        return removed

    def incoming_batch_ids(self) -> list[str]:
        root = self._lake.incoming_root
        if not root.exists():
            return []
        return sorted(entry.name for entry in root.iterdir() if entry.is_dir())
