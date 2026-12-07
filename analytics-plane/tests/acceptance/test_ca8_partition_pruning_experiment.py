"""CA8: the measured optimization of Etapa 11 is reproduced by its documented command (E2-12).

The test runs ``python -m benchmarks.partition_pruning`` exactly as documented (decision D11.2),
with the declared seed and volume and the minimum of three warm runs per variant, and checks the
raw results it writes: equivalent results across variants, the plan evidence of partition pruning
and every field the performance report relies on. The output goes to a temporary file, so the
committed ``metrics/results/olap-partition-pruning.json`` is not replaced.

The experiment measures with the DAG paused (D11.2); the acceptance session keeps it unpaused for
its own runs, so the test pauses it for the measurement and restores the previous state.
"""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from benchmarks.airflow_api import AirflowClient
from benchmarks.config import Variant

pytestmark = [pytest.mark.slow, pytest.mark.ca("CA8"), pytest.mark.e2("E2-12")]

ANALYTICS_PLANE = Path(__file__).resolve().parents[2]
SEED, APPOINTMENTS, WARM_RUNS = 20261206, 500000, 3
# A clean stack generates and loads the data set first (about 3 minutes measured; generous bound).
EXPERIMENT_TIMEOUT_SECONDS = 3 * 3600


@pytest.fixture(scope="module")
def paused_dag() -> Iterator[None]:
    client = AirflowClient.from_environment()
    was_paused = client.is_paused()
    client.set_paused(True)
    yield
    client.set_paused(was_paused)


@pytest.fixture(scope="module")
def experiment(paused_dag: None, tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    output = tmp_path_factory.mktemp("ca8") / "olap-partition-pruning.json"
    command = [sys.executable, "-m", "benchmarks.partition_pruning", "--seed", str(SEED),
               "--appointments", str(APPOINTMENTS), "--runs", str(WARM_RUNS), "--output", str(output)]
    result = subprocess.run(command, cwd=ANALYTICS_PLANE, capture_output=True, text=True,
                            timeout=EXPERIMENT_TIMEOUT_SECONDS)
    assert result.returncode == 0, (result.stdout + result.stderr)[-3000:]
    return json.loads(output.read_text("utf-8"))


def test_the_documented_command_gives_equivalent_results(experiment: dict[str, Any]) -> None:
    """Preparation: the perf data set of the declared seed and volume (generated and loaded by the DAG
    if the space is empty) and the DAG paused. Expected: the documented command exits 0, both tables
    hold the same rows (count and xxhash64 fingerprint) and every run of the three variants returns
    the same checksum, so the comparison is valid. Requirement: E2-12, CA8."""
    volume = experiment["dataset"]["volume"]
    assert volume["same_rows"] and volume["partitioned"]["rows"] == volume["unpartitioned"]["rows"] > 0
    assert experiment["dataset"]["profile"]["seed"] == SEED
    assert experiment["dataset"]["profile"]["appointments"] == APPOINTMENTS

    checksums = experiment["equivalence"]["checksums"]
    assert experiment["equivalence"]["all_equal"]
    assert set(checksums) == {variant.value for variant in Variant}
    assert len({value for values in checksums.values() for value in values}) == 1


def test_each_variant_is_measured_cold_and_at_least_three_times_warm(experiment: dict[str, Any]) -> None:
    """Preparation: the experiment run above. Expected: one cold run and three warm runs per variant,
    each in a new SparkSession, with the variant order rotating between warm rounds; the median,
    standard deviation and min–max of the warm runs, the JVM warm-up, the hardware and the Spark
    configuration are recorded. Requirement: E2-12, CA8."""
    runs = experiment["runs"]
    for variant in Variant:
        own = [run for run in runs if run["variant"] == variant.value]
        assert sum(run["cold"] for run in own) == 1
        assert sum(not run["cold"] for run in own) == WARM_RUNS
        warm = experiment["summary"][variant.value]["warm_s"]
        assert warm["n"] == WARM_RUNS and warm["min"] <= warm["median"] <= warm["max"]
        assert warm["stdev"] >= 0
    warm_rounds = [[run["variant"] for run in runs if run["run"] == number] for number in range(1, WARM_RUNS + 1)]
    assert len({tuple(order) for order in warm_rounds}) == WARM_RUNS  # each round in another order

    assert experiment["jvm_warmup"]["elapsed_s"] > 0
    assert experiment["environment"]["cpu_model"] and experiment["environment"]["memory_total_visible"]
    assert experiment["environment"]["spark"]["version"].startswith("3.5")


def test_the_plans_show_the_partition_pruning(experiment: dict[str, Any]) -> None:
    """Preparation: the experiment run above, filtered by one month. Expected: the optimized variant
    has PartitionFilters on scheduled_month and reads one partition and one file; the initial copy
    has no PartitionFilters and reads every file; the optimized variant reads fewer input bytes.
    Requirement: E2-12, CA8."""
    summary = experiment["summary"]
    initial, optimized = summary[Variant.INITIAL.value], summary[Variant.OPTIMIZED.value]

    assert optimized["prunes_partitions"] and optimized["partition_filters"]
    assert optimized["partitions_read"] == 1 and optimized["files_read"] == 1
    assert "PartitionFilters" in experiment["plans"][Variant.OPTIMIZED.value]["scan"]

    assert not initial["prunes_partitions"] and not initial["partition_filters"]
    assert initial["files_read"] == experiment["dataset"]["volume"]["unpartitioned"]["files"]
    assert optimized["input_bytes"] < initial["input_bytes"]
