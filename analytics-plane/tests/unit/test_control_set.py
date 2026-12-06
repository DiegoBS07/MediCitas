"""The control set and its hand-derived expectation stay consistent (steps 10.1 and 10.2; D10.3).

These checks do not recompute the indicators (that is the job of the acceptance tests against the
warehouse): they guard that the packaged batches are exactly the reviewed source records and that
the expectation file is internally coherent, so a later edit of one cannot silently drift from the other.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest
import yaml

from medicitas_analytics.domain.manifest import MANIFEST_FILE_NAME, BatchManifest
from medicitas_analytics.domain.sources import ALL_SOURCES

pytestmark = pytest.mark.e2("E2-4")

RULES = [f"R{number:02d}" for number in range(1, 12)]


@pytest.fixture(scope="module")
def control_root(analytics_plane_root: Path) -> Path:
    return analytics_plane_root / "tests" / "fixtures" / "control"


@pytest.fixture(scope="module")
def builder(control_root: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location("build_control_batches", control_root / "build_control_batches.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def expected(analytics_plane_root: Path) -> dict:
    return yaml.safe_load((analytics_plane_root / "tests" / "expected" / "indicators.yaml").read_text("utf-8"))


def test_packaged_batches_are_exactly_the_reviewed_source(builder: ModuleType, control_root: Path,
                                                          tmp_path: Path) -> None:
    builder.build(tmp_path)
    assert builder.same_tree(tmp_path, control_root / "batches"), "run build_control_batches.py"


def test_every_batch_has_a_complete_manifest_with_a_window(control_root: Path, expected: dict) -> None:
    batches = sorted(path.name for path in (control_root / "batches").iterdir())
    assert batches == expected["batches"]
    for number, batch in enumerate(batches, start=1):
        for spec in ALL_SOURCES:
            manifest = BatchManifest.from_json(
                (control_root / "batches" / batch / spec.source.value / MANIFEST_FILE_NAME).read_text("utf-8"))
            assert manifest.batch_id == batch and manifest.xmin_to == str(number)
            assert manifest.sources.keys() == {s.source.value for s in ALL_SOURCES}


def test_the_expectation_is_internally_coherent(expected: dict) -> None:
    for counts in expected["staging"].values():
        assert counts["read"] == sum(counts[key] for key in ("valid", "rejected", "duplicate", "deferred",
                                                              "out_of_scope"))
    for batch, outcome in expected["facts"].items():
        assert outcome["inserted"] + outcome["updated"] + outcome["already_applied"] + outcome["stale"] \
            == expected["staging"][batch]["valid"]
    inserted = sum(outcome["inserted"] for outcome in expected["facts"].values())
    assert inserted == expected["total_facts"] == len(expected["final_status"])
    assert sum(clinic["facts"] for clinic in expected["clinics"].values()) == expected["total_facts"]
    for clinic in expected["clinics"].values():
        assert sum(row[3] for row in clinic["a"]["none"]) == clinic["facts"]
        for breakdown in ("professional", "service"):
            assert sum(row[3] for row in clinic["a"][breakdown]) == clinic["facts"]


def test_the_control_set_covers_every_quality_rule_and_the_null_denominator(expected: dict) -> None:
    rules = sorted(rule for batch in expected["quarantine"].values() for rule, _ in batch.values())
    assert rules == RULES
    assert any(values[2] is None for clinic in expected["clinics"].values() for values in clinic["b"]["none"].values())
    months = {row[0] for clinic in expected["clinics"].values() for row in clinic["a"]["none"]}
    assert expected["empty_period"]["from"][:7] not in months
