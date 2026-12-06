"""Paths of the shared lake for one execution space (contract C2).

Every path is derived here so no other module builds lake paths by hand. ``raw/_incoming`` lives in
the same volume as ``raw``, which keeps the promotion of a batch an atomic ``rename`` (D02.5).
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from medicitas_analytics.config.spaces import ExecutionSpace


@dataclass(frozen=True)
class LakePaths:
    space_root: Path

    @classmethod
    def for_space(cls, lake_root: Path, space: ExecutionSpace) -> LakePaths:
        return cls(space_root=lake_root / space.value)

    # -- raw zone --------------------------------------------------------------------------------
    @property
    def raw_root(self) -> Path:
        return self.space_root / "raw"

    @property
    def incoming_root(self) -> Path:
        return self.raw_root / "_incoming"

    def incoming_batch(self, batch_id: str) -> Path:
        return self.incoming_root / batch_id

    def incoming_source(self, batch_id: str, source: str) -> Path:
        return self.incoming_batch(batch_id) / source

    def raw_source_root(self, source: str) -> Path:
        return self.raw_root / source

    def raw_batch(self, source: str, batch_id: str) -> Path:
        return self.raw_source_root(source) / f"batch_id={batch_id}"

    # -- staging and quarantine (Etapa 5) ---------------------------------------------------------
    @property
    def staging_root(self) -> Path:
        return self.space_root / "staging"

    def staging_table(self, table: str) -> Path:
        """``staging/<table>/``: location of one ``medicitas_stage`` table (developers' decision,
        Etapa 5: the directory carries the catalog table name, e.g. ``stg_appointments``)."""
        return self.staging_root / table

    def staging_partition(self, table: str, batch_id: str) -> Path:
        return self.staging_table(table) / f"batch_id={batch_id}"

    @property
    def quarantine_root(self) -> Path:
        return self.space_root / "quarantine"

    def quarantine_partition(self, batch_id: str) -> Path:
        return self.quarantine_root / f"batch_id={batch_id}"

    # -- later layers (Etapas 6–7) ----------------------------------------------------------------

    @property
    def warehouse_root(self) -> Path:
        return self.space_root / "warehouse"

    @property
    def meta_root(self) -> Path:
        return self.space_root / "meta"
