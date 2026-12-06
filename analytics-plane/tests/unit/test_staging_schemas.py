"""Explicit schemas and the catalog DDL stay in sync (steps 5.1 and 5.5; contracts C4 and C6)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from medicitas_analytics.domain.schemas import (
    CORRUPT_RECORD_COLUMN,
    PARTITION_COLUMN,
    QUARANTINE_SCHEMA,
    QUARANTINE_TABLE,
    RAW_SCHEMAS,
    RECORD_FIELDS,
    STAGING_SCHEMAS,
    STAGING_TABLES,
)
from medicitas_analytics.domain.sources import ALL_SOURCES, Source, is_forbidden_field

pytestmark = pytest.mark.e2("E2-5")

DDL_SUFFIX = "_unit"


@pytest.mark.parametrize("spec", ALL_SOURCES, ids=lambda spec: spec.source.value)
def test_typed_fields_cover_exactly_the_c4_record(spec) -> None:
    assert tuple(field.name for field in RECORD_FIELDS[spec.source]) == spec.field_names


@pytest.mark.parametrize("spec", ALL_SOURCES, ids=lambda spec: spec.source.value)
def test_raw_schema_reads_every_field_as_text(spec) -> None:
    """E2-5 explicit schema: no inference; every C4 field is a string plus the corrupt-record column."""
    schema = RAW_SCHEMAS[spec.source]

    assert schema.fieldNames() == [*spec.field_names, CORRUPT_RECORD_COLUMN]
    assert all(isinstance(field.dataType, StringType) for field in schema.fields)


def _apply_ddl(spark: SparkSession, files: list[Path], lake_root: Path) -> None:
    """Runs the warehouse-ddl SQL files the way warehouse-ddl.sh does (hivevars substituted)."""
    for path in files:
        text = path.read_text(encoding="utf-8")
        text = text.replace("${env_suffix}", DDL_SUFFIX).replace("${lake_root}", str(lake_root))
        text = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
        for statement in filter(None, (part.strip() for part in text.split(";"))):
            spark.sql(statement)


def test_stage_ddl_matches_the_staging_schemas(spark: SparkSession, analytics_plane_root: Path,
                                               tmp_path: Path) -> None:
    """Preparation: 00_databases.sql and 10_stage.sql applied to an in-memory catalog. Expected:
    every medicitas_stage table has the columns of STAGING_SCHEMAS / QUARANTINE_SCHEMA plus the
    batch_id partition column, and lives at its contract C2 location."""
    ddl = analytics_plane_root / "sql" / "ddl"
    _apply_ddl(spark, [ddl / "00_databases.sql", ddl / "10_stage.sql"], tmp_path)
    database = f"medicitas_stage{DDL_SUFFIX}"
    expected = {**{STAGING_TABLES[source]: STAGING_SCHEMAS[source] for source in Source},
                QUARANTINE_TABLE: QUARANTINE_SCHEMA}

    for table, schema in expected.items():
        actual = spark.table(f"{database}.{table}").schema
        assert actual == StructType([*schema.fields, StructField(PARTITION_COLUMN, StringType(), True)]), table
        columns = spark.catalog.listColumns(f"{database}.{table}")
        assert [column.name for column in columns if column.isPartition] == [PARTITION_COLUMN], table

    locations = {
        table: spark.sql(f"DESCRIBE TABLE EXTENDED {database}.{table}").where("col_name = 'Location'").first().data_type
        for table in expected
    }
    assert all(re.search(rf"/staging/{table}$", locations[table]) for table in STAGING_TABLES.values())
    assert locations[QUARANTINE_TABLE].endswith("/quarantine")


@pytest.mark.e2("E2-10")
def test_no_staging_or_quarantine_column_is_a_forbidden_field() -> None:
    """E2-10 / D09.1: the staging layer only carries contract fields, never patient data."""
    columns = {name for schema in (*STAGING_SCHEMAS.values(), QUARANTINE_SCHEMA) for name in schema.fieldNames()}

    assert not {name for name in columns if is_forbidden_field(name)}
