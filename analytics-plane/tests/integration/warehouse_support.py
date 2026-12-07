"""Helpers of the Etapa 6 integration tests: Spark jobs as the DAG runs them and a clean warehouse
in the ``test`` execution space (contract C1). Nothing here touches ``main`` or ``perf``."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

from thrift_support import drop_all_partitions, thrift_cursor

from medicitas_analytics.config import AnalyticsConfig, ExecutionSpace
from medicitas_analytics.domain.schemas import QUARANTINE_TABLE, STAGING_TABLES
from medicitas_analytics.domain.warehouse import (
    FACT_APPOINTMENT,
    GATE_OPEN,
    GATE_TABLE,
    META_SCHEMAS,
    REBUILT_DIMENSIONS,
    STATIC_DIMENSIONS,
)

JOB_TIMEOUT_SECONDS = 900
INITIAL_DIRECTORY = "pub=initial"


def run_spark_job(module_file: str, *args: str) -> subprocess.CompletedProcess[str]:
    """spark-submit of an installed job module in local mode, exactly as the DAG will run it."""
    environment = {key: value for key, value in os.environ.items() if key != "MEDICITAS_FAULT_POINT"}
    spark_submit = Path(sys.executable).with_name("spark-submit")
    command = [str(spark_submit) if spark_submit.exists() else "spark-submit",
               "--master", f"local[{environment.get('SPARK_LOCAL_CORES', '2')}]",
               "--driver-memory", environment.get("SPARK_DRIVER_MEMORY", "1g"),
               module_file, "--env", "test", *args]
    return subprocess.run(command, env=environment, capture_output=True, text=True, timeout=JOB_TIMEOUT_SECONDS)


def output(result: subprocess.CompletedProcess[str]) -> str:
    """The jobs log JSON lines to stdout; Spark writes to stderr."""
    return result.stdout + result.stderr


def assert_ok(result: subprocess.CompletedProcess[str]) -> None:
    assert result.returncode == 0, output(result)[-4000:]


def reset_test_warehouse(config: AnalyticsConfig) -> None:
    """Empties the staging, quarantine and warehouse of the ``test`` space: staging partitions and
    fact partitions dropped from the catalog, every non-partitioned table pointed back at its empty
    ``pub=initial`` directory, and every other directory removed."""
    assert config.space is ExecutionSpace.TEST
    lake, stage, warehouse, meta = (config.lake, config.space.staging_database, config.space.warehouse_database,
                                    config.space.meta_database)
    assert lake.space_root.name == "test", lake.space_root
    tables = {f"{warehouse}.{name}": lake.publication_location(name, "initial")
              for name in (*STATIC_DIMENSIONS, *REBUILT_DIMENSIONS)}
    tables.update({f"{meta}.{name}": lake.meta_root / name / INITIAL_DIRECTORY for name in META_SCHEMAS})
    tables[f"{meta}.{GATE_TABLE}"] = lake.gate_location(GATE_OPEN)

    with thrift_cursor() as cursor:
        for table in (*STAGING_TABLES.values(), QUARANTINE_TABLE):
            drop_all_partitions(cursor, f"{stage}.{table}")
        drop_all_partitions(cursor, f"{warehouse}.{FACT_APPOINTMENT}")
        for table, initial in tables.items():
            initial.mkdir(parents=True, exist_ok=True)
            cursor.execute(f"ALTER TABLE {table} SET LOCATION '{initial}'")
            cursor.execute(f"REFRESH TABLE {table}")

    for table in STAGING_TABLES.values():
        for partition in lake.staging_table(table).glob("batch_id=*"):
            shutil.rmtree(partition)
    for entry in lake.quarantine_root.iterdir():
        shutil.rmtree(entry)
    for name in (*STATIC_DIMENSIONS, *REBUILT_DIMENSIONS):
        for directory in lake.warehouse_table(name).glob("pub=*"):
            if directory.name != INITIAL_DIRECTORY:
                shutil.rmtree(directory)
    for directory in lake.warehouse_table(FACT_APPOINTMENT).glob("scheduled_month=*"):
        shutil.rmtree(directory)
    for name in META_SCHEMAS:
        for directory in (lake.meta_root / name).glob("pub=*"):
            if directory.name != INITIAL_DIRECTORY:
                shutil.rmtree(directory)


def run_python_job(module: str, *args: str) -> subprocess.CompletedProcess[str]:
    """A job that runs without Spark (publish, recover, gc), in its own process as the DAG runs it."""
    environment = {key: value for key, value in os.environ.items() if key != "MEDICITAS_FAULT_POINT"}
    return subprocess.run([sys.executable, "-m", module, "--env", "test", *args], env=environment,
                          capture_output=True, text=True, timeout=JOB_TIMEOUT_SECONDS)
