"""The publication gate (step 7.3; decision D05.3).

``medicitas_meta[_env].publication_gate`` is a one-row table whose ``LOCATION`` alternates between two
immutable directories, ``meta/gate/open`` (``state = 'OPEN'``) and ``meta/gate/locked``
(``state = 'LOCKED'``). Locking or unlocking is ONE atomic ``SET LOCATION`` plus ``REFRESH TABLE``,
run on the Thrift Server so its cached listing changes at once. Every exposed view joins the gate
and raises an error unless it reads ``OPEN``, so while the gate is locked no query path (charts,
datasets, any Thrift session) can return a partial publication.

The state is read from the catalog location, not from the data: the location is what the swap
changes, and reading it never depends on a cached file listing.
"""

from __future__ import annotations

from medicitas_analytics.application.publication.ports import CatalogWriter
from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.domain.warehouse import GATE_LOCKED, GATE_OPEN, GATE_TABLE


class PublicationGate:
    def __init__(self, catalog: CatalogWriter, lake: LakePaths) -> None:
        self._catalog = catalog
        self._locations = {state: str(lake.gate_location(state)) for state in (GATE_OPEN, GATE_LOCKED)}

    def state(self) -> str:
        location = self._catalog.table_location(GATE_TABLE)
        for state, state_location in self._locations.items():
            if location == state_location:
                return state
        raise RuntimeError(f"the publication gate points at an unknown location {location!r}")

    def is_locked(self) -> bool:
        return self.state() == GATE_LOCKED

    def lock(self) -> None:
        self._move(GATE_LOCKED)

    def unlock(self) -> None:
        self._move(GATE_OPEN)

    def _move(self, state: str) -> None:
        self._catalog.set_table_location(GATE_TABLE, self._locations[state])
        self._catalog.refresh(GATE_TABLE)
