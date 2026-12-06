"""Partition pruning experiment (Etapa 11; requirement E2-12; decisions D11.1 and D11.2).

    docker compose run --rm analytics-tests python -m benchmarks.partition_pruning \\
        --seed 20261206 --appointments 500000 [--runs 5] [--period-from 2025-07 --period-to 2025-07]

1. Data (11.1): the seeded performance data set, generated and loaded through the DAG into the
   ``perf`` space the first time, reused afterwards (``benchmarks.dataset``).
2. Variants (11.2): the published fact partitioned by ``scheduled_month`` and a non-partitioned copy
   with the same rows and number of files, rebuilt now (``benchmarks.copy_table``).
3. Runs (11.3): in one measuring process, a JVM warm-up session, then one cold run per variant and
   ``--runs`` warm rounds with the variant order rotating, each in a new SparkSession
   (``benchmarks.worker``). A third, diagnostic variant reads the partitioned fact with the date-key
   filter of the versioned indicator queries.
4. Output (11.4): raw results in ``metrics/results/olap-partition-pruning.json``. The run fails if the
   variants' results differ (a faster variant with another result is not an optimization).
"""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
import sys
from collections.abc import Sequence
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from benchmarks import environment
from benchmarks.airflow_api import AirflowClient
from benchmarks.analysis import speedup, summarize
from benchmarks.config import (
    DEFAULT_OUTPUT,
    DEFAULT_RUNS,
    QUERY_FILE,
    SPACE,
    ExperimentSettings,
    Period,
    Variant,
    render_query,
)
from benchmarks.dataset import IDLE_TIMEOUT_SECONDS, PerfDataset
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.config.settings import ConfigurationError
from medicitas_analytics.generators.performance import PerformanceProfile
from medicitas_analytics.jobs.common import EXIT_FAILED, EXIT_OK, run_job

logger = logging.getLogger("benchmarks.partition_pruning")

WORKER_TIMEOUT_SECONDS = 1800
EXPERIMENT = "olap-partition-pruning"
PHASES = ("analysis", "planning", "execution")


def _invoke_worker(*args: str) -> dict[str, Any]:
    """Runs this module in worker mode in a new process and returns the result it printed."""
    from benchmarks.worker import RESULT_PREFIX

    command = [sys.executable, "-m", "benchmarks.partition_pruning", *args]
    result = subprocess.run(command, capture_output=True, text=True, timeout=WORKER_TIMEOUT_SECONDS)
    lines = [line for line in result.stdout.splitlines() if line.startswith(RESULT_PREFIX)]
    if result.returncode != 0 or not lines:
        raise RuntimeError(f"worker {' '.join(args)} failed (exit {result.returncode}): "
                           f"{(result.stdout + result.stderr)[-3000:]}")
    return json.loads(lines[-1][len(RESULT_PREFIX):])


def _require_quiet_pipeline() -> None:
    """D11.2: measure with the DAG paused and no task executing (other Spark work would add noise)."""
    airflow = AirflowClient.from_environment()
    if not airflow.is_paused():
        raise ConfigurationError("pause the DAG medicitas_olap_pipeline before measuring (D11.2)")
    airflow.wait_until_no_working_tasks(IDLE_TIMEOUT_SECONDS)


def _variant_summary(own: list[dict[str, Any]]) -> dict[str, Any]:
    warm = [run for run in own if not run["cold"]]
    cold = next(run for run in own if run["cold"])
    scan = cold["metrics"]["scan"]
    return {
        "cold_s": cold["elapsed_s"],
        "cold_phases_s": cold["phases_s"],
        "warm_s": summarize([run["elapsed_s"] for run in warm]),
        "warm_phases_s": {phase: summarize([run["phases_s"][phase] for run in warm]) for phase in PHASES},
        "warm_executor_run_time_ms": summarize([run["metrics"]["stage_totals"]["executor_run_time_ms"] for run in warm]),
        "warm_scan_time_ms": summarize([run["metrics"]["scan"].get("scan_time_ms", 0) for run in warm]),
        "input_bytes": cold["metrics"]["stage_totals"]["input_bytes"],
        "input_records": cold["metrics"]["stage_totals"]["input_records"],
        "tasks": cold["metrics"]["stage_totals"]["tasks"],
        "files_read": scan.get("files_read"), "partitions_read": scan.get("partitions_read"),
        "file_bytes_read": scan.get("bytes_read"), "prunes_partitions": cold["prunes_partitions"],
        "partition_filters": cold["plan_scan"].get("PartitionFilters", []),
        "pushed_filters": cold["plan_scan"].get("PushedFilters", []),
    }


def _summary(runs: list[dict[str, Any]], variants: Sequence[Variant]) -> dict[str, Any]:
    summary: dict[str, Any] = {variant.value: _variant_summary([run for run in runs if run["variant"] == variant.value])
                               for variant in variants}
    initial, optimized = summary.get(Variant.INITIAL.value), summary.get(Variant.OPTIMIZED.value)
    if initial and optimized:
        summary["speedup"] = {
            "warm_total_median": speedup(initial["warm_s"]["median"], optimized["warm_s"]["median"]),
            "warm_execution_median": speedup(initial["warm_phases_s"]["execution"]["median"],
                                             optimized["warm_phases_s"]["execution"]["median"]),
            "warm_executor_time_median": speedup(initial["warm_executor_run_time_ms"]["median"],
                                                 optimized["warm_executor_run_time_ms"]["median"]),
            "cold_total": speedup(initial["cold_s"], optimized["cold_s"]),
            "input_bytes": speedup(initial["input_bytes"], optimized["input_bytes"]),
        }
    return summary


def run_experiment(settings: ExperimentSettings, argv: Sequence[str]) -> int:
    config = AnalyticsConfig.from_environment(space=SPACE.value)
    dataset = PerfDataset(config).ensure(settings.profile)
    _require_quiet_pipeline()

    logger.info("building the non-partitioned copy of the fact")
    volume = _invoke_worker("--build-copy")
    if not volume["same_rows"]:
        raise RuntimeError(f"the copy does not hold the same rows as the fact: {volume}")

    logger.info("measuring %d warm runs per variant after one cold run", settings.runs)
    measured = _invoke_worker("--measure", "--runs", str(settings.runs),
                              "--period-from", settings.period.first, "--period-to", settings.period.last)
    runs = measured["runs"]
    for run in runs:
        logger.info("run %s %s: %.3f s", run["variant"], run["label"], run["elapsed_s"])

    checksums = {variant.value: sorted({run["checksum"] for run in runs if run["variant"] == variant.value})
                 for variant in settings.variants}
    equivalent = len({value for values in checksums.values() for value in values}) == 1
    first = {variant.value: next(run for run in runs if run["variant"] == variant.value)
             for variant in settings.variants}
    document = {
        "experiment": EXPERIMENT, "requirement": "E2-12", "decisions": ["D11.1", "D11.2"],
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "command": "python -m benchmarks.partition_pruning " + " ".join(argv),
        "query": {
            "file": f"benchmarks/sql/{QUERY_FILE.name}",
            "period": {"from": settings.period.first, "to": settings.period.last},
            "variants": {variant.value: {"table": variant.table, "description": variant.description,
                                         "sql": render_query(variant, settings.period)}
                         for variant in settings.variants},
        },
        "dataset": {**dataset, "volume": volume},
        "environment": {**environment.describe(), "spark": measured["jvm_warmup"]["spark"]},
        "procedure": {
            "cold_runs_per_variant": 1, "warm_runs_per_variant": settings.runs,
            "isolation": ("one measuring process (one JVM); a JVM warm-up session first, reported apart; a new "
                          "SparkSession and SparkContext per run; the page cache of the OS is not dropped"),
            "timer": ("wall time of the query in three phases: analysis (spark.sql), planning (executedPlan: "
                      "optimization, partition pruning, file listing) and execution (collect)"),
            "schedule": [f"{run['variant']}:{run['label']}" for run in runs],
            "dag": "paused during the measurement; no task executing (checked before measuring)",
        },
        "jvm_warmup": {key: value for key, value in measured["jvm_warmup"].items() if key != "spark"},
        "equivalence": {"checksums": checksums, "all_equal": equivalent,
                        "result": first[settings.variants[0].value]["result"]},
        "summary": _summary(runs, settings.variants),
        "plans": {variant: {"plan": run["plan"], "scan": run["plan_scan"]} for variant, run in first.items()},
        "runs": [{key: value for key, value in run.items() if key not in ("plan", "result")} for run in runs],
    }
    settings.output.parent.mkdir(parents=True, exist_ok=True)
    settings.output.write_text(json.dumps(document, indent=2, ensure_ascii=False, default=str) + "\n", "utf-8")
    _print_summary(document)
    if not equivalent:
        logger.error("the variants returned different results: the comparison is not valid (%s)", checksums)
        return EXIT_FAILED
    return EXIT_OK


def _print_summary(document: dict[str, Any]) -> None:
    summary = document["summary"]
    print(f"\n{EXPERIMENT}: period {document['query']['period']}, JVM warm-up "
          f"{document['jvm_warmup']['elapsed_s']:.3f} s")
    for variant in Variant:
        if variant.value not in summary:
            continue
        item = summary[variant.value]
        warm, execution = item["warm_s"], item["warm_phases_s"]["execution"]
        print(f"  {variant.value:<10} cold {item['cold_s']:.3f} s | warm median {warm['median']:.3f} s "
              f"(sd {warm['stdev']:.3f}, {warm['min']:.3f}-{warm['max']:.3f}) | execution median "
              f"{execution['median']:.3f} s | files {item['files_read']} | input {item['input_bytes']} B "
              f"| pruning {item['prunes_partitions']}")
    print(f"  speed-up initial/optimized: {summary.get('speedup')}")
    print(f"  equivalent results: {document['equivalence']['all_equal']}")


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    defaults = PerformanceProfile()
    parser = argparse.ArgumentParser(prog="benchmarks.partition_pruning", description=__doc__.splitlines()[0])
    parser.add_argument("--seed", type=int, default=defaults.seed)
    parser.add_argument("--appointments", type=int, default=defaults.appointments)
    parser.add_argument("--clinics", type=int, default=defaults.clinics)
    parser.add_argument("--months", type=int, default=defaults.months)
    parser.add_argument("--batches", type=int, default=defaults.batches)
    parser.add_argument("--start", type=date.fromisoformat, default=defaults.start, help="first month (YYYY-MM-DD)")
    parser.add_argument("--runs", type=int, default=DEFAULT_RUNS, help="warm runs per variant (>= 3)")
    parser.add_argument("--period-from", default=None, help="first month YYYY-MM (default: middle of the data)")
    parser.add_argument("--period-to", default=None, help="last month YYYY-MM (default: --period-from)")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--prepare-only", action="store_true", help="only generate and load the data set (11.1)")
    parser.add_argument("--measure", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--build-copy", action="store_true", help=argparse.SUPPRESS)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    args = parse_args(raw_argv)

    if args.build_copy or args.measure:
        from benchmarks import worker

        def work() -> int:
            if args.build_copy:
                worker.emit(worker.build_copy())
            else:
                worker.emit(worker.measure_all(tuple(Variant), args.runs, Period(args.period_from, args.period_to)))
            return EXIT_OK

        return run_job("benchmark_worker", work)

    def body() -> int:
        profile = PerformanceProfile(args.seed, args.appointments, args.clinics, args.months, args.batches, args.start)
        if args.prepare_only:
            config = AnalyticsConfig.from_environment(space=SPACE.value)
            logger.info("data set ready", extra={"fields": PerfDataset(config).ensure(profile)})
            return EXIT_OK
        default = Period.middle_month(profile)
        first = args.period_from or default.first
        period = Period(first, args.period_to or first)
        return run_experiment(ExperimentSettings(profile, period, args.runs, args.output), raw_argv)

    return run_job("benchmark_partition_pruning", body)


if __name__ == "__main__":
    sys.exit(main())
