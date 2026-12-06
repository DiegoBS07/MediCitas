"""Publication, recovery and gate with in-memory doubles (steps 7.3–7.5; decisions D05.2, D05.3;
E2-8, CA4). The real metastore is exercised by tests/integration/test_publication.py."""

from __future__ import annotations

from pathlib import Path

import pytest

from medicitas_analytics.application.publication import (
    PublicationGate,
    PublicationProtocol,
    PublishPublication,
    RecoverPublications,
)
from medicitas_analytics.config.spaces import ExecutionSpace
from medicitas_analytics.domain.publications import PublicationStatus, SwapEntry, SwapStatus
from medicitas_analytics.domain.warehouse import DIM_CLINIC, FACT_APPOINTMENT, LOAD_STATUS
from medicitas_analytics.infrastructure.control import PublicationStateError
from medicitas_analytics.infrastructure.faults import ConfiguredFaultInjector, FaultSetting, InjectedFault
from publication_doubles import FakeCatalog, FakeJournal, lake_for

pytestmark = [pytest.mark.e2("E2-8"), pytest.mark.ca("CA4")]

PID = "pub-20261206T120000Z-0a1b2c3d"
OLD = "pub-20261205T120000Z-00000000"
ROOT = "/lake/test"


def _entries() -> list[SwapEntry]:
    return [
        SwapEntry(DIM_CLINIC, "", f"{ROOT}/warehouse/dim_clinic/pub={OLD}", f"{ROOT}/warehouse/dim_clinic/pub={PID}"),
        SwapEntry(FACT_APPOINTMENT, "scheduled_month=2026-10", f"{ROOT}/warehouse/fact_appointment/scheduled_month=2026-10/pub={OLD}",
                  f"{ROOT}/warehouse/fact_appointment/scheduled_month=2026-10/pub={PID}"),
        SwapEntry(FACT_APPOINTMENT, "scheduled_month=2026-11", None,
                  f"{ROOT}/warehouse/fact_appointment/scheduled_month=2026-11/pub={PID}"),
        SwapEntry(LOAD_STATUS, "", f"{ROOT}/meta/load_status/pub=initial", f"{ROOT}/meta/load_status/pub={PID}"),
    ]


class World:
    """A published state (``OLD``) and a publication ``PID`` in the given status."""

    def __init__(self, tmp_path: Path, status: PublicationStatus, fault: str | None = None) -> None:
        self.lake = lake_for(tmp_path)
        self.catalog = FakeCatalog(self.lake)
        self.catalog.tables[DIM_CLINIC] = f"{ROOT}/warehouse/dim_clinic/pub={OLD}"
        self.catalog.tables[LOAD_STATUS] = f"{ROOT}/meta/load_status/pub=initial"
        self.catalog.partitions[FACT_APPOINTMENT] = {
            "scheduled_month=2026-10": f"{ROOT}/warehouse/fact_appointment/scheduled_month=2026-10/pub={OLD}"}
        self.before = (dict(self.catalog.tables), {k: dict(v) for k, v in self.catalog.partitions.items()})
        self.journal = FakeJournal()
        self.journal.add(PID, status, _entries())
        self.gate = PublicationGate(self.catalog, self.lake)
        faults = ConfiguredFaultInjector(FaultSetting.parse(fault), ExecutionSpace.TEST) if fault else None
        self.protocol = PublicationProtocol(self.journal, self.catalog, self.gate, faults)
        self.recovery = PublicationProtocol(self.journal, self.catalog, self.gate)

    def publish(self):  # noqa: ANN201
        return PublishPublication(self.journal, self.protocol).run()

    def recover(self):  # noqa: ANN201
        return RecoverPublications(self.journal, self.recovery, self.gate, self.catalog).run()

    def status(self) -> PublicationStatus:
        return self.journal.get(PID).status

    def entry_statuses(self) -> list[SwapStatus]:
        return [entry.status for entry in self.journal.entries(PID)]

    def points_at_new(self) -> bool:
        return (self.catalog.tables[DIM_CLINIC].endswith(PID) and self.catalog.tables[LOAD_STATUS].endswith(PID)
                and all(v.endswith(PID) for v in self.catalog.partitions[FACT_APPOINTMENT].values())
                and set(self.catalog.partitions[FACT_APPOINTMENT]) == {"scheduled_month=2026-10",
                                                                       "scheduled_month=2026-11"})


def test_publish_swaps_every_entry_with_the_gate_closed_and_completes(tmp_path: Path) -> None:
    """Preparation: a VALIDATED publication with a dimension, an existing and a new partition and a
    meta table. Expected: the gate is locked before the first swap and opened after the journal is
    COMPLETED; the existing partition moves (SET LOCATION), the new one is added; touched tables are
    refreshed. Requirement: E2-8 (registro de particiones pendientes y completadas), D05.2."""
    world = World(tmp_path, PublicationStatus.VALIDATED)

    result = world.publish()

    assert (result.swapped, world.status()) == (4, PublicationStatus.COMPLETED)
    assert world.entry_statuses() == [SwapStatus.SWAPPED] * 4
    assert world.points_at_new() and world.gate.state() == "OPEN"
    operations = world.catalog.operations
    assert operations[0].startswith("set publication_gate") and operations[0].endswith("locked")
    assert operations[-1].startswith("set publication_gate") and operations[-1].endswith("open")
    assert "add fact_appointment scheduled_month=2026-11" in operations
    assert {DIM_CLINIC, FACT_APPOINTMENT, LOAD_STATUS} <= set(world.catalog.refreshed)


def test_publishing_twice_has_no_further_effect(tmp_path: Path) -> None:
    world = World(tmp_path, PublicationStatus.VALIDATED)
    world.publish()
    operations = list(world.catalog.operations)

    assert world.publish() is None  # no open publication left
    assert PublishPublication(world.journal, world.protocol).run(PID).already_completed
    assert world.catalog.operations == operations


def test_a_publication_that_was_not_validated_is_refused(tmp_path: Path) -> None:
    world = World(tmp_path, PublicationStatus.STAGED)

    with pytest.raises(PublicationStateError, match="only a VALIDATED"):
        world.publish()
    assert world.catalog.operations == []


def test_failure_after_k_swaps_keeps_the_gate_closed_until_recovery_rolls_forward(tmp_path: Path) -> None:
    """Preparation: publish fails after 2 of 4 swaps (publish.after_k_swaps:2). Expected: the gate stays
    LOCKED, the journal is SWAPPING with 2 SWAPPED and 2 PENDING entries; recover finishes the PENDING
    swaps (never redoes the others), completes and opens the gate; a second recover does nothing.
    Requirement: CA4 (publicación interrumpida, sin resultados parciales), D05.2 (roll forward)."""
    world = World(tmp_path, PublicationStatus.VALIDATED, fault="publish.after_k_swaps:2")

    with pytest.raises(InjectedFault):
        world.publish()

    assert world.gate.state() == "LOCKED"
    assert world.status() is PublicationStatus.SWAPPING
    assert world.entry_statuses() == [SwapStatus.SWAPPED] * 2 + [SwapStatus.PENDING] * 2
    swaps_before = len([op for op in world.catalog.operations if "publication_gate" not in op])

    result = world.recover()

    assert result.rolled_forward == (PID,) and result.actions == {PID: 2}
    assert world.status() is PublicationStatus.COMPLETED and world.journal.completed == [PID]
    assert world.points_at_new() and world.gate.state() == "OPEN"
    assert len([op for op in world.catalog.operations if "publication_gate" not in op]) == swaps_before + 2
    assert world.recover().nothing_to_do


def test_failure_before_unlock_is_finished_by_recovery(tmp_path: Path) -> None:
    world = World(tmp_path, PublicationStatus.VALIDATED, fault="publish.before_unlock")

    with pytest.raises(InjectedFault):
        world.publish()
    assert (world.gate.state(), world.status()) == ("LOCKED", PublicationStatus.SWAPPING)
    assert world.points_at_new()

    world.recover()

    assert (world.gate.state(), world.status()) == ("OPEN", PublicationStatus.COMPLETED)


def test_a_publication_that_never_validated_is_rolled_back_exactly(tmp_path: Path) -> None:
    """Preparation: a STAGED publication with two entries already swapped (a dimension and a new
    partition). Expected: recover puts the dimension back at its old location, drops the partition it
    had added, marks every entry and the publication ROLLED_BACK and opens the gate; the catalog is
    exactly as before. Requirement: D05.2 (roll back when it did not reach VALIDATED), CA4."""
    world = World(tmp_path, PublicationStatus.STAGED)
    entries = world.journal.entries(PID)
    for entry in (entries[0], entries[2]):
        world.protocol._forward(entry)  # simulate swaps done before an (impossible) crash
        world.journal.mark_entry(PID, entry, SwapStatus.SWAPPED)
    world.gate.lock()

    result = world.recover()

    assert result.rolled_back == (PID,) and result.actions == {PID: 2} and result.gate_reopened
    assert world.status() is PublicationStatus.ROLLED_BACK
    assert world.entry_statuses() == [SwapStatus.ROLLED_BACK] * 4
    assert (world.catalog.tables, world.catalog.partitions) == world.before
    assert world.gate.state() == "OPEN"


def test_a_staged_publication_left_by_a_failed_run_is_rolled_back_without_swaps(tmp_path: Path) -> None:
    world = World(tmp_path, PublicationStatus.STAGED)

    result = world.recover()

    assert result.rolled_back == (PID,) and result.actions == {PID: 0} and not result.gate_reopened
    assert (world.catalog.tables, world.catalog.partitions) == world.before


def test_recovery_opens_a_gate_left_locked_without_pending_publication(tmp_path: Path) -> None:
    """A crash between COMPLETED and unlock: nothing to swap, but the gate must not stay closed."""
    world = World(tmp_path, PublicationStatus.COMPLETED)
    world.gate.lock()

    result = world.recover()

    assert result.gate_reopened and world.gate.state() == "OPEN"


def test_gate_refuses_an_unknown_location(tmp_path: Path) -> None:
    world = World(tmp_path, PublicationStatus.VALIDATED)
    world.catalog.tables["publication_gate"] = "/somewhere/else"

    with pytest.raises(RuntimeError, match="unknown location"):
        world.gate.state()


def test_the_dag_steps_publish_the_same_way_as_a_single_run(tmp_path: Path) -> None:
    """Steps lock → swap → refresh → unlock (the DAG's lock_gate, spark_publish,
    refresh_thrift_metadata, unlock_gate) end in the same state as one publish; each step checks the
    previous one happened: swapping with the gate open or unlocking before every swap is refused."""
    world = World(tmp_path, PublicationStatus.VALIDATED)
    publish = PublishPublication(world.journal, world.protocol)

    with pytest.raises(PublicationStateError, match="gate must be locked"):
        publish.run(step="swap")
    publish.run(step="lock")
    assert (world.gate.state(), world.status()) == ("LOCKED", PublicationStatus.LOCKED)
    with pytest.raises(PublicationStateError, match="not swapped yet"):
        publish.run(step="unlock")
    assert publish.run(step="swap").swapped == 4
    publish.run(step="refresh")
    publish.run(step="unlock")

    assert (world.gate.state(), world.status()) == ("OPEN", PublicationStatus.COMPLETED)
    assert world.points_at_new()
    assert publish.run(step="lock") is None  # nothing open any more
