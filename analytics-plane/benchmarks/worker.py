"""The measured runs (step 11.3): one process, a new SparkSession per run, metrics and plan of each.

All runs share one JVM, so its class loading and JIT compilation are paid once, in a warm-up session
that reads an unrelated table and is reported apart (calentamiento). Every run then builds a new
SparkSession (a new SparkContext: no cached data, file listings or metastore client of the previous
run carry over); the operating system's page cache does carry over (declared in the report).

Each run times three phases of the query a dashboard pays: analysis (``spark.sql``: parsing and
metastore lookup), planning (optimization and physical planning, where partitions are pruned and
files listed) and execution (``collect``: scan and aggregation). The plan is captured after the
timed query, so ``EXPLAIN`` never warms it.
"""

from __future__ import annotations

import json
import time
from typing import Any

from pyspark.sql import SparkSession

from benchmarks.analysis import plan_scan_fields, prunes_partitions, result_checksum
from benchmarks.config import SPACE, WAREHOUSE, Period, Variant, render_query, run_schedule
from benchmarks.copy_table import build_unpartitioned_copy
from benchmarks.spark_metrics import SparkRestClient
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.infrastructure.spark import create_spark_session

RESULT_PREFIX = "BENCHMARK_RESULT "
# The monitoring REST API needs the UI server; it listens inside the container only (no published port).
MEASURING_CONF = {"spark.ui.enabled": "true", "spark.ui.port": "4040", "spark.ui.showConsoleProgress": "false"}
RECORDED_CONF = ("spark.master", "spark.driver.memory", "spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled",
                 "spark.sql.files.maxPartitionBytes", "spark.sql.hive.convertMetastoreParquet",
                 "spark.sql.hive.metastorePartitionPruning", "spark.sql.parquet.filterPushdown",
                 "spark.sql.optimizer.dynamicPartitionPruning.enabled", "spark.sql.autoBroadcastJoinThreshold")
WARMUP_QUERY = f"SELECT year, count(*) AS days FROM {WAREHOUSE}.dim_date GROUP BY year ORDER BY year"


def emit(result: dict[str, Any]) -> None:
    print(RESULT_PREFIX + json.dumps(result, default=str), flush=True)


def _config() -> AnalyticsConfig:
    return AnalyticsConfig.from_environment(space=SPACE.value)


def _session(config: AnalyticsConfig, name: str) -> SparkSession:
    return create_spark_session(name, config.spark, extra_conf=MEASURING_CONF)


def _recorded_conf(spark: SparkSession) -> dict[str, Any]:
    conf = dict(spark.sparkContext.getConf().getAll())
    values: dict[str, Any] = {"version": spark.version}
    for key in RECORDED_CONF:
        try:
            values[key] = conf.get(key) or spark.conf.get(key)  # SQL defaults are not in the context conf
        except Exception:  # noqa: BLE001 - a key unknown to this Spark version is recorded as absent
            values[key] = None
    return values


def _warm_up_jvm(config: AnalyticsConfig) -> dict[str, Any]:
    spark = _session(config, "medicitas-benchmark-jvm-warmup")
    try:
        started = time.perf_counter()
        spark.sql(WARMUP_QUERY).collect()
        return {"query": WARMUP_QUERY, "elapsed_s": time.perf_counter() - started, "spark": _recorded_conf(spark)}
    finally:
        spark.stop()


def _measure(spark: SparkSession, variant: Variant, period: Period) -> dict[str, Any]:
    query = render_query(variant, period)
    started = time.perf_counter()
    frame = spark.sql(query)
    analysed = time.perf_counter()
    frame._jdf.queryExecution().executedPlan()  # optimization + physical planning, cached for collect
    planned = time.perf_counter()
    rows = frame.collect()
    finished = time.perf_counter()
    metrics = SparkRestClient(spark.sparkContext.uiWebUrl, spark.sparkContext.applicationId).query_metrics()
    plan = spark.sql(f"EXPLAIN FORMATTED {query}").collect()[0][0]
    return {
        "variant": variant.value, "elapsed_s": finished - started,
        "phases_s": {"analysis": analysed - started, "planning": planned - analysed, "execution": finished - planned},
        "rows": len(rows), "checksum": result_checksum([tuple(row) for row in rows]),
        "result": [row.asDict() for row in rows], "metrics": metrics.to_dict(),
        "plan": plan, "plan_scan": plan_scan_fields(plan), "prunes_partitions": prunes_partitions(plan),
    }


def measure_all(variants: tuple[Variant, ...], runs: int, period: Period) -> dict[str, Any]:
    config = _config()
    warmup = _warm_up_jvm(config)
    results = []
    for order, (number, variant) in enumerate(run_schedule(variants, runs)):
        label = "cold" if number == 0 else f"warm{number}"
        spark = _session(config, f"medicitas-benchmark-{variant.value}-{label}")
        try:
            result = _measure(spark, variant, period)
        finally:
            spark.stop()
        result.update({"run": number, "label": label, "cold": number == 0, "order": order})
        print(f"run {variant.value} {label}: {result['elapsed_s']:.3f} s", flush=True)
        results.append(result)
    return {"jvm_warmup": warmup, "runs": results}


def build_copy() -> dict[str, Any]:
    config = _config()
    spark = create_spark_session("medicitas-benchmark-copy", config.spark)
    try:
        return build_unpartitioned_copy(spark, config.lake.space_root / "benchmarks" / "fact_appointment_unpartitioned")
    finally:
        spark.stop()
