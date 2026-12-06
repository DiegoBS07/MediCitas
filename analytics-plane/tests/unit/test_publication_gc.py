"""Garbage collection of publication directories (step 7.6; decision D05.4)."""

from __future__ import annotations

from pathlib import Path

import pytest

from medicitas_analytics.application.publication import CollectPublications
from medicitas_analytics.domain.publications import PublicationStatus, SwapEntry
from medicitas_analytics.domain.warehouse import (
    DIM_APPOINTMENT_STATUS,
    DIM_CLINIC,
    DIM_DATE,
    DIM_PROFESSIONAL,
    DIM_SERVICE,
    FACT_APPOINTMENT,
    LOAD_STATUS,
    PIPELINE_RUNS,
)
from publication_doubles import FakeCatalog, FakeJournal, lake_for

pytestmark = pytest.mark.e2("E2-8")


def _pid(day: int) -> str:
    return f"pub-202612{day:02d}T100000Z-0000000{day % 10}"


def _setup(tmp_path: Path):  # noqa: ANN202
    """dim_clinic has directories of publications 1–6; the catalog points at 5; 6 is in progress
    (STAGED); 4 was rolled back; an orphan directory has no journal row. The October partition has
    publications 1 and 5."""
    lake = lake_for(tmp_path)
    catalog = FakeCatalog(lake)
    journal = FakeJournal()
    for table in (DIM_DATE, DIM_SERVICE, DIM_PROFESSIONAL, DIM_APPOINTMENT_STATUS):
        (lake.warehouse_table(table) / "pub=initial").mkdir(parents=True)
        catalog.tables[table] = str(lake.warehouse_table(table) / "pub=initial")
    for table in (LOAD_STATUS, PIPELINE_RUNS):
        (lake.meta_root / table / "pub=initial").mkdir(parents=True)
        catalog.tables[table] = str(lake.meta_root / table / "pub=initial")
    clinic = lake.warehouse_table(DIM_CLINIC)
    (clinic / "pub=initial").mkdir(parents=True)
    statuses = {1: PublicationStatus.COMPLETED, 2: PublicationStatus.COMPLETED, 3: PublicationStatus.COMPLETED,
                4: PublicationStatus.ROLLED_BACK, 5: PublicationStatus.COMPLETED, 6: PublicationStatus.STAGED}
    for day, status in statuses.items():
        (clinic / f"pub={_pid(day)}").mkdir()
        journal.add(_pid(day), status, [SwapEntry(DIM_CLINIC, "", str(clinic / f"pub={_pid(day - 1)}"),
                                                  str(clinic / f"pub={_pid(day)}"))])
    (clinic / "pub=pub-20261201T000000Z-deadbeef").mkdir()
    catalog.tables[DIM_CLINIC] = str(clinic / f"pub={_pid(5)}")
    october = lake.warehouse_table(FACT_APPOINTMENT) / "scheduled_month=2026-10"
    for day in (1, 5):
        (october / f"pub={_pid(day)}").mkdir(parents=True)
    catalog.partitions[FACT_APPOINTMENT] = {"scheduled_month=2026-10": str(october / f"pub={_pid(5)}")}
    return lake, catalog, journal, clinic, october


def _names(directory: Path) -> set[str]:
    return {path.name for path in directory.iterdir()}


def test_gc_keeps_referenced_unfinished_and_recent_completed_directories(tmp_path: Path) -> None:
    """Expected for dim_clinic with keep=3: kept the current (5), the in-progress publication (6) and
    the old location its entry may restore (5), the last three completed (2, 3, 5) and pub=initial;
    deleted the oldest completed (1), the rolled-back one (4) and the orphan. The October partition
    keeps both of its directories (only two completed). Requirement: D05.4 (nunca borra directorios
    referenciados)."""
    lake, catalog, journal, clinic, october = _setup(tmp_path)

    result = CollectPublications(lake, catalog, journal, keep=3).run()

    assert _names(clinic) == {"pub=initial", *(f"pub={_pid(day)}" for day in (2, 3, 5, 6))}
    assert sorted(Path(path).name for path in result.deleted) == sorted(
        [f"pub={_pid(1)}", f"pub={_pid(4)}", "pub=pub-20261201T000000Z-deadbeef"])
    assert _names(october) == {f"pub={_pid(1)}", f"pub={_pid(5)}"}


def test_gc_with_keep_one_still_never_deletes_what_is_referenced(tmp_path: Path) -> None:
    lake, catalog, journal, clinic, october = _setup(tmp_path)

    CollectPublications(lake, catalog, journal, keep=1).run()

    assert Path(catalog.tables[DIM_CLINIC]).exists()
    assert Path(catalog.partitions[FACT_APPOINTMENT]["scheduled_month=2026-10"]).exists()
    assert _names(clinic) == {"pub=initial", f"pub={_pid(5)}", f"pub={_pid(6)}"}
    assert _names(october) == {f"pub={_pid(5)}"}


def test_gc_dry_run_deletes_nothing(tmp_path: Path) -> None:
    lake, catalog, journal, clinic, _ = _setup(tmp_path)
    before = _names(clinic)

    result = CollectPublications(lake, catalog, journal).run(dry_run=True)

    assert result.deleted and _names(clinic) == before


def test_gc_refuses_to_keep_nothing(tmp_path: Path) -> None:
    lake, catalog, journal, *_ = _setup(tmp_path)

    with pytest.raises(ValueError):
        CollectPublications(lake, catalog, journal, keep=0)
