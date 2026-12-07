"""Pure parts of the partition-pruning experiment (Etapa 11; requirement E2-12; decisions D11.1, D11.2):
the variants' query, the run schedule, plan reading, result equivalence, REST metrics and statistics.
The measurement itself runs against the stack with ``python -m benchmarks.partition_pruning``."""

from __future__ import annotations

from collections import Counter
from datetime import date

import pytest

from benchmarks.analysis import plan_scan_fields, prunes_partitions, result_checksum, speedup, summarize
from benchmarks.config import PARTITIONED_TABLE, UNPARTITIONED_TABLE, ExperimentSettings, Period, Variant, render_query, run_schedule
from benchmarks.spark_metrics import parse_metric_value, scan_metrics, summarize_stages
from medicitas_analytics.generators.performance import PerformanceProfile

pytestmark = [pytest.mark.e2("E2-12"), pytest.mark.ca("CA8")]

PARTITION_FILTERS = ("PartitionFilters: [isnotnull(scheduled_month#9), (scheduled_month#9 >= 2025-07), "
                     "(scheduled_month#9 <= 2025-07)]")
PRUNED_PLAN = """== Physical Plan ==
* HashAggregate (5)
+- Exchange (4)
   +- * HashAggregate (3)
      +- * ColumnarToRow (2)
         +- Scan parquet medicitas_dw_perf.fact_appointment (1)

(1) Scan parquet medicitas_dw_perf.fact_appointment
Output [7]: [tenant_id#1, status_code#2]
Batched: true
Location: InMemoryFileIndex [file:/opt/medicitas/lake/perf/warehouse/fact_appointment/scheduled_month=2025-07/pub=x]
""" + PARTITION_FILTERS + """
ReadSchema: struct<tenant_id:string,status_code:string>
"""
FULL_SCAN_PLAN = PRUNED_PLAN.replace(
    PARTITION_FILTERS, "PushedFilters: [IsNotNull(scheduled_date_key), GreaterThanOrEqual(scheduled_date_key,20250701)]")


def test_every_variant_runs_the_same_query_but_its_table_and_period_predicate() -> None:
    """Preparation: the July 2025 period. Expected: the three variants share the indicator formulas of
    section 6.8 and differ only in the table (copy or partitioned fact) and the period predicate (month
    column, or the date key the versioned indicator queries filter on)."""
    period = Period("2025-07", "2025-07")
    queries = {variant: render_query(variant, period) for variant in Variant}
    assert f"FROM {UNPARTITIONED_TABLE}" in queries[Variant.INITIAL]
    assert f"FROM {PARTITIONED_TABLE}" in queries[Variant.OPTIMIZED]
    assert "scheduled_month BETWEEN '2025-07' AND '2025-07'" in queries[Variant.OPTIMIZED]
    assert "scheduled_date_key BETWEEN 20250701 AND 20250731" in queries[Variant.DIAGNOSTIC]
    normalized = {queries[variant].replace(variant.table, "T").replace(period.predicate(variant), "P")
                  for variant in Variant}
    assert len(normalized) == 1
    assert "NULLIF(SUM(is_attended) + SUM(is_no_show), 0)" in queries[Variant.INITIAL]
    assert ":table" not in queries[Variant.INITIAL] and "--" not in queries[Variant.INITIAL]


@pytest.mark.parametrize(("first", "last", "first_key", "last_key"), [
    ("2025-02", "2025-02", 20250201, 20250228), ("2024-02", "2024-02", 20240201, 20240229),
    ("2025-11", "2025-12", 20251101, 20251231),
])
def test_period_date_keys_cover_whole_months(first: str, last: str, first_key: int, last_key: int) -> None:
    """Preparation: periods ending in February (leap and common year) and December. Expected: the
    date-key bounds are the first and last day of the months, so both predicates select the same days."""
    period = Period(first, last)
    assert (period.first_date_key, period.last_date_key) == (first_key, last_key)


def test_period_validation_and_default_month() -> None:
    """Preparation: malformed and reversed periods; the default profile (12 months from 2025-01).
    Expected: rejected values raise; the default period is the middle month, 2025-07."""
    for first, last in (("2025-7", "2025-07"), ("2025-13", "2025-13"), ("2025-08", "2025-07")):
        with pytest.raises(ValueError):
            Period(first, last)
    assert Period.middle_month(PerformanceProfile()) == Period("2025-07", "2025-07")
    assert Period.middle_month(PerformanceProfile(months=24, start=date(2025, 6, 1))) == Period("2026-06", "2026-06")
    with pytest.raises(ValueError, match="three runs"):
        ExperimentSettings(PerformanceProfile(), Period("2025-07", "2025-07"), runs=2)


def test_schedule_runs_one_cold_then_warm_rounds_with_rotating_order() -> None:
    """Preparation: three variants, five warm runs. Expected: one cold run per variant first; five warm
    runs per variant; every variant opens at least one warm round (the order rotates)."""
    variants = tuple(Variant)
    schedule = run_schedule(variants, 5)
    assert schedule[:3] == [(0, variant) for variant in variants]
    assert Counter(variant for number, variant in schedule if number > 0) == {variant: 5 for variant in variants}
    openers = {variant for index, (number, variant) in enumerate(schedule) if number > 0 and (index - 3) % 3 == 0}
    assert openers == set(variants)


def test_plan_reading_detects_partition_filters() -> None:
    """Preparation: formatted plans with and without PartitionFilters. Expected: pruning is reported only
    when a scan carries partition filters; the scan attributes are kept for the report."""
    assert prunes_partitions(PRUNED_PLAN)
    assert not prunes_partitions(FULL_SCAN_PLAN)
    assert not prunes_partitions(PRUNED_PLAN.replace(PARTITION_FILTERS, "PartitionFilters: []"))
    fields = plan_scan_fields(PRUNED_PLAN)
    assert fields["Location"][0].startswith("InMemoryFileIndex")


def test_result_checksum_compares_results_not_bit_patterns() -> None:
    """Preparation: the same aggregate with a last-bit difference in a rate, and one with another count.
    Expected: the first pair has the same checksum (equivalent results); a different value changes it."""
    rows = [("t1", 10, 0.1 + 0.2), ("t2", 3, None)]
    assert result_checksum(rows) == result_checksum([("t1", 10, 0.3), ("t2", 3, None)])
    assert result_checksum(rows) != result_checksum([("t1", 11, 0.3), ("t2", 3, None)])
    assert result_checksum(rows) != result_checksum(list(reversed(rows)))


def test_rest_metrics_are_parsed_from_the_sql_and_stage_endpoints() -> None:
    """Preparation: payloads shaped like Spark 3.5's /sql and /stages. Expected: counts, sizes and
    durations become numbers; only completed stages are summed; the last scanning execution is used."""
    assert parse_metric_value("1,234") == 1234
    assert parse_metric_value("12.5 MiB") == 12.5 * 1024**2
    assert parse_metric_value("total (min, med, max (stageId: taskId))\n1.5 s (0.1 s, 0.5 s, 0.9 s (stage 1.0: task 3))") == 1500
    assert parse_metric_value("") is None
    executions = [
        {"status": "COMPLETED", "nodes": [{"nodeName": "Scan parquet old", "metrics": [
            {"name": "number of files read", "value": "99"}]}]},
        {"status": "COMPLETED", "nodes": [
            {"nodeName": "HashAggregate", "metrics": [{"name": "number of output rows", "value": "10"}]},
            {"nodeName": "Scan parquet medicitas_dw_perf.fact_appointment", "metrics": [
                {"name": "number of files read", "value": "1"}, {"name": "number of partitions read", "value": "1"},
                {"name": "size of files read", "value": "2.0 MiB"}, {"name": "metadata time", "value": "12 ms"}]}]},
    ]
    scan = scan_metrics(executions)
    assert (scan["files_read"], scan["partitions_read"], scan["bytes_read"], scan["metadata_time_ms"]) == \
        (1, 1, 2 * 1024**2, 12)
    stages = summarize_stages([
        {"stageId": 1, "status": "COMPLETE", "numCompleteTasks": 2, "inputBytes": 100, "inputRecords": 5,
         "executorRunTime": 30},
        {"stageId": 0, "status": "SKIPPED", "numCompleteTasks": 0, "inputBytes": 0},
    ])
    assert [stage["stage_id"] for stage in stages] == [1] and stages[0]["input_bytes"] == 100


def test_summary_statistics() -> None:
    """Preparation: five timings. Expected: median, sample standard deviation, range and speed-up."""
    summary = summarize([1.0, 2.0, 3.0, 4.0, 10.0])
    assert (summary["n"], summary["median"], summary["min"], summary["max"]) == (5, 3.0, 1.0, 10.0)
    assert summary["stdev"] == pytest.approx(3.5355339, rel=1e-6)
    assert summarize([]) == {"n": 0}
    assert speedup(4.0, 2.0) == 2.0 and speedup(1.0, 0.0) is None
