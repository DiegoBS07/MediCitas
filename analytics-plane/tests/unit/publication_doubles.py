"""In-memory doubles of the metastore and the journal for the Etapa 7 unit tests."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.config.spaces import ExecutionSpace
from medicitas_analytics.domain.publications import Publication, PublicationStatus, SwapEntry, SwapStatus
from medicitas_analytics.domain.warehouse import GATE_TABLE
from medicitas_analytics.infrastructure.control import PublicationStateError

NOW = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)


class FakeCatalog:
    """Table and partition locations, as the metastore keeps them."""

    def __init__(self, lake: LakePaths) -> None:
        self.tables: dict[str, str] = {GATE_TABLE: str(lake.gate_location("OPEN"))}
        self.partitions: dict[str, dict[str, str]] = {}
        self.refreshed: list[str] = []
        self.operations: list[str] = []

    def table_location(self, table: str) -> str:
        return self.tables[table]

    def partition_locations(self, table: str) -> dict[str, str]:
        return dict(self.partitions.get(table, {}))

    def set_table_location(self, table: str, location: str) -> None:
        self.operations.append(f"set {table} {location}")
        self.tables[table] = location

    def add_partition(self, table: str, partition_spec: str, location: str) -> None:
        self.operations.append(f"add {table} {partition_spec}")
        self.partitions.setdefault(table, {})[partition_spec] = location

    def set_partition_location(self, table: str, partition_spec: str, location: str) -> None:
        assert partition_spec in self.partitions.get(table, {}), "SET LOCATION on a missing partition"
        self.operations.append(f"set {table} {partition_spec}")
        self.partitions[table][partition_spec] = location

    def drop_partition(self, table: str, partition_spec: str) -> None:
        self.operations.append(f"drop {table} {partition_spec}")
        self.partitions.get(table, {}).pop(partition_spec, None)

    def refresh(self, table: str) -> None:
        self.refreshed.append(table)


class FakeJournal:
    def __init__(self) -> None:
        self.publications: dict[str, Publication] = {}
        self.swap_entries: dict[str, list[SwapEntry]] = {}
        self.completed: list[str] = []

    def add(self, publication_id: str, status: PublicationStatus, entries: Sequence[SwapEntry],
            batch_ids: Sequence[str] = ("incremental-20261206T100000Z-1",)) -> Publication:
        publication = Publication(publication_id, None, "incremental", tuple(batch_ids), status, NOW)
        self.publications[publication_id] = publication
        self.swap_entries[publication_id] = list(entries)
        return publication

    def get(self, publication_id: str) -> Publication | None:
        return self.publications.get(publication_id)

    def open_publications(self) -> list[Publication]:
        return sorted((p for p in self.publications.values() if not p.status.is_terminal),
                      key=lambda p: p.publication_id)

    def entries(self, publication_id: str) -> list[SwapEntry]:
        return list(self.swap_entries[publication_id])

    def replace_entries(self, publication_id, table_names, entries) -> None:  # noqa: ANN001
        kept = [e for e in self.swap_entries[publication_id] if e.table_name not in table_names]
        self.swap_entries[publication_id] = kept + list(entries)

    def advance(self, publication_id, expected, target, error=None) -> None:  # noqa: ANN001
        current = self.publications[publication_id]
        if current.status is not target and current.status not in expected:
            raise PublicationStateError(f"{publication_id} is {current.status.value}")
        self.publications[publication_id] = replace(current, status=target, error=error or current.error)

    def mark_entry(self, publication_id: str, entry: SwapEntry, status: SwapStatus) -> None:
        self.swap_entries[publication_id] = [
            replace(e, status=status) if (e.table_name, e.partition_spec) == (entry.table_name, entry.partition_spec)
            else e for e in self.swap_entries[publication_id]]

    def complete(self, publication_id: str) -> None:
        self.advance(publication_id, [PublicationStatus.VALIDATED, PublicationStatus.LOCKED,
                                      PublicationStatus.SWAPPING], PublicationStatus.COMPLETED)
        self.completed.append(publication_id)

    def statuses(self) -> dict[str, PublicationStatus]:
        return {pid: p.status for pid, p in self.publications.items()}

    def referenced_locations(self) -> set[str]:
        return {location for pid, p in self.publications.items() if not p.status.is_terminal
                for e in self.swap_entries[pid] for location in (e.old_location, e.new_location) if location}


def lake_for(root: Path) -> LakePaths:
    return LakePaths.for_space(root, ExecutionSpace.TEST)
