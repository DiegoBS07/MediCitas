"""Use case: collect directories of old publications (step 7.6; decision D05.4).

Every publication leaves its directories behind when the next one swaps new ones in. Per table
(dimensions and meta tables) and per fact partition, a ``pub=<publication_id>`` directory is kept
when **any** of these holds, and deleted otherwise:

- the metastore points at it now (current table or partition location);
- an unfinished publication may still need it (old or new location of one of its entries, or its
  publication id is not finished: a build in progress writes before it records its entries);
- it belongs to one of the last ``keep`` (K = 3) COMPLETED publications of that table or partition,
  which keeps a recent history for audit and manual inspection.

``pub=initial`` (the empty first location created by ``warehouse-ddl``) is never deleted.
Directories of rolled-back or failed publications and orphans of interrupted builds are deleted.
"""

from __future__ import annotations

import logging
import shutil
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

from medicitas_analytics.application.publication.ports import CatalogWriter, PublicationJournal
from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.domain.publications import PublicationStatus
from medicitas_analytics.domain.warehouse import (
    FACT_APPOINTMENT,
    FACT_PARTITION_COLUMN,
    META_SCHEMAS,
    REBUILT_DIMENSIONS,
    STATIC_DIMENSIONS,
)

logger = logging.getLogger(__name__)

DEFAULT_KEEP = 3
INITIAL_DIRECTORY = "pub=initial"
_PREFIX = "pub="


@dataclass(frozen=True)
class GcResult:
    deleted: tuple[str, ...]
    kept: tuple[str, ...]


class CollectPublications:
    def __init__(self, lake: LakePaths, catalog: CatalogWriter, journal: PublicationJournal,
                 keep: int = DEFAULT_KEEP) -> None:
        if keep < 1:
            raise ValueError("at least the current publication must be kept")
        self._lake = lake
        self._catalog = catalog
        self._journal = journal
        self._keep = keep

    def _referenced(self) -> set[str]:
        tables = (*STATIC_DIMENSIONS, *REBUILT_DIMENSIONS, *META_SCHEMAS)
        current = {self._catalog.table_location(table) for table in tables}
        current |= set(self._catalog.partition_locations(FACT_APPOINTMENT).values())
        return current | self._journal.referenced_locations()

    def _groups(self) -> Iterable[Path]:
        """Directories whose children are ``pub=<id>`` directories."""
        for table in (*STATIC_DIMENSIONS, *REBUILT_DIMENSIONS):
            yield self._lake.warehouse_table(table)
        for table in META_SCHEMAS:
            yield self._lake.meta_root / table
        yield from sorted(self._lake.warehouse_table(FACT_APPOINTMENT).glob(f"{FACT_PARTITION_COLUMN}=*"))

    def run(self, dry_run: bool = False) -> GcResult:
        statuses = self._journal.statuses()
        referenced = self._referenced()
        deleted: list[str] = []
        kept: list[str] = []
        for group in self._groups():
            directories = sorted(path for path in group.glob(f"{_PREFIX}*")
                                 if path.is_dir() and path.name != INITIAL_DIRECTORY)
            completed = [path for path in directories
                         if statuses.get(path.name[len(_PREFIX):]) is PublicationStatus.COMPLETED]
            recent = set(completed[-self._keep:])  # publication ids sort by their UTC timestamp
            for path in directories:
                status = statuses.get(path.name[len(_PREFIX):])
                unfinished = status is not None and not status.is_terminal
                if str(path) in referenced or path in recent or unfinished:
                    kept.append(str(path))
                    continue
                if not dry_run:
                    shutil.rmtree(path)
                deleted.append(str(path))
        logger.info("publication directories collected", extra={"fields": {
            "deleted": deleted, "kept": len(kept), "dry_run": dry_run}})
        return GcResult(tuple(deleted), tuple(kept))
