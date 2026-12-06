"""Fixtures of the unit tests: one local SparkSession for the whole run (step 5.8).

The session is built by the jobs' own factory with ``hive=False``: same UTC and parser settings,
an in-memory catalog and a temporary warehouse, so no metastore or lake is touched.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from medicitas_analytics.config.settings import SparkSettings
from medicitas_analytics.domain.schemas import RAW_SCHEMAS
from medicitas_analytics.domain.sources import Source
from medicitas_analytics.infrastructure.spark import create_spark_session
from medicitas_analytics.infrastructure.staging import RAW_READ_OPTIONS


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    warehouse = tmp_path_factory.mktemp("spark-warehouse")
    session = create_spark_session(
        "medicitas-unit-tests",
        SparkSettings(driver_memory="1g", local_cores=1),
        hive=False,
        extra_conf={"spark.sql.shuffle.partitions": "1", "spark.sql.warehouse.dir": str(warehouse),
                    "spark.default.parallelism": "1"},
    )
    yield session
    session.stop()


@pytest.fixture
def raw_frame(spark: SparkSession):  # noqa: ANN201 - factory fixture
    """Builds the raw DataFrame of ``source`` from JSON lines (dicts are serialized, strings are
    used verbatim, so a test can pass a malformed line), with the reader's schema and options."""

    def build(source: Source, records: Sequence[Mapping[str, Any] | str]) -> DataFrame:
        lines = [record if isinstance(record, str) else json.dumps(record) for record in records]
        rdd = spark.sparkContext.parallelize(lines, 1)
        return spark.read.options(**RAW_READ_OPTIONS).schema(RAW_SCHEMAS[source]).json(rdd)

    return build


@pytest.fixture(scope="session")
def analytics_plane_root() -> Path:
    """The analytics-plane folder (mounted read-only in the analytics-tests container)."""
    return Path(__file__).resolve().parents[2]
