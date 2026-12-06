"""Ports of the warehouse build (Etapa 6): what the use cases need from the lake, the catalog and the
control database, as protocols (dependency inversion; the adapters live in ``infrastructure/``
and the unit tests replace them with in-memory doubles).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Protocol

from pyspark.sql import DataFrame

from medicitas_analytics.domain.publications import Publication, SwapEntry
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.infrastructure.control import DimensionRunMetrics, FactRunMetrics, RawBatchRecord


class ReadyBatches(Protocol):
    def batches_ready_to_publish(self) -> list[RawBatchRecord]:
        """STAGED (not yet PUBLISHED) batches, in extraction order."""

    def applied_batches(self, batch_ids: Sequence[str] | None = None) -> list[RawBatchRecord]:
        """STAGED or PUBLISHED batches (all, or the given ones), in extraction order (reprocess)."""


class StagedTables(Protocol):
    def read(self, source: Source, batch_ids: Sequence[str]) -> DataFrame:
        """``stg_<source>`` rows of the given batches, with their ``batch_id``."""


class PublishedWarehouse(Protocol):
    def table(self, name: str) -> DataFrame:
        """The table as published now (what the catalog points at)."""

    def is_empty(self, name: str) -> bool: ...


class PublicationStore(Protocol):
    def write_table(self, table: str, publication_id: str, rows: DataFrame) -> str:
        """Writes ``warehouse/<table>/pub=<id>/`` and returns its location."""

    def read_table(self, table: str, publication_id: str) -> DataFrame: ...

    def write_fact_partitions(self, publication_id: str, rows: DataFrame,
                              months: Sequence[str]) -> Mapping[str, str]:
        """Writes ``…/scheduled_month=M/pub=<id>/`` for every month; returns month → location."""

    def read_fact_partitions(self, publication_id: str, months: Sequence[str]) -> DataFrame: ...


class WarehouseCatalog(Protocol):
    def table_location(self, table: str) -> str: ...

    def partition_location(self, table: str, partition_spec: str) -> str | None:
        """Location of a registered partition, None if the partition does not exist."""


class PublicationJournal(Protocol):
    def get(self, publication_id: str) -> Publication | None: ...

    def open_publications(self) -> list[Publication]:
        """Publications that are not COMPLETED, ROLLED_BACK or FAILED, oldest first."""

    def create(self, publication_id: str, dag_run_id: str | None, mode: str,
               batch_ids: Sequence[str]) -> Publication: ...

    def restart(self, publication_id: str, dag_run_id: str | None, mode: str,
                batch_ids: Sequence[str]) -> Publication:
        """PLANNED/STAGED → PLANNED with the given batches and no entries."""

    def reopen(self, publication_id: str) -> None:
        """STAGED → PLANNED (a stage of it is built again)."""

    def entries(self, publication_id: str) -> list[SwapEntry]: ...

    def replace_entries(self, publication_id: str, table_names: Sequence[str], entries: Sequence[SwapEntry]) -> None:
        """Replaces the entries of ``table_names`` of a PLANNED publication."""

    def mark_staged(self, publication_id: str) -> None:
        """PLANNED → STAGED."""


class StaleRecordStore(Protocol):
    def replace(self, batch_id: str, rows: DataFrame) -> int:
        """Replaces the R11 quarantine rows of a batch; returns how many were written."""


class BuildMetrics(Protocol):
    def record_dimensions(self, metrics: DimensionRunMetrics) -> None: ...

    def record_facts(self, metrics: FactRunMetrics) -> None: ...
