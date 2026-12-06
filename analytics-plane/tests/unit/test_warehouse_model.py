"""Warehouse DDL, explicit schemas and publication identity stay in sync (steps 6.1 and 6.4;
contracts C2, C5, C6 and C7)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from medicitas_analytics.config.lake import LakePaths
from medicitas_analytics.config.spaces import ExecutionSpace
from medicitas_analytics.domain.facts import FactCounts
from medicitas_analytics.domain.publications import PublicationId, PublicationStatus, fact_partition_spec
from medicitas_analytics.domain.sources import is_forbidden_field
from medicitas_analytics.domain.warehouse import (
    FACT_APPOINTMENT,
    FACT_PARTITION_COLUMN,
    META_SCHEMAS,
    WAREHOUSE_SCHEMAS,
)

pytestmark = pytest.mark.e2("E2-7")

DDL_SUFFIX = "_unit_dw"


def _apply_ddl(spark: SparkSession, files: list[Path], lake_root: Path) -> None:
    """Runs the warehouse-ddl SQL files the way warehouse-ddl.sh does (hivevars substituted)."""
    for path in files:
        text = path.read_text(encoding="utf-8")
        text = text.replace("${env_suffix}", DDL_SUFFIX).replace("${lake_root}", str(lake_root))
        text = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
        for statement in filter(None, (part.strip() for part in _statements(text))):
            spark.sql(statement)


def _statements(text: str) -> list[str]:
    """Splits on ';' outside single-quoted literals (the gate's error message contains one)."""
    statements, current, quoted = [], [], False
    for char in text:
        if char == "'":
            quoted = not quoted
        if char == ";" and not quoted:
            statements.append("".join(current))
            current = []
        else:
            current.append(char)
    statements.append("".join(current))
    return statements


def _location(spark: SparkSession, table: str) -> str:
    return spark.sql(f"DESCRIBE TABLE EXTENDED {table}").where("col_name = 'Location'").first().data_type


def test_warehouse_and_meta_ddl_match_the_schemas(spark: SparkSession, analytics_plane_root: Path,
                                                  tmp_path: Path) -> None:
    """Preparation: 00_databases.sql, 20_dw.sql and 21_meta.sql applied to an in-memory catalog.
    Expected: every table has exactly the columns of domain/warehouse.py; only the fact is
    partitioned (by scheduled_month, D04.4); dimensions and meta tables start at an empty
    pub=initial directory and the fact at its table root (contract C2)."""
    ddl = analytics_plane_root / "sql" / "ddl"
    _apply_ddl(spark, [ddl / "00_databases.sql", ddl / "20_dw.sql", ddl / "21_meta.sql"], tmp_path)
    expected = {f"medicitas_dw{DDL_SUFFIX}.{name}": schema for name, schema in WAREHOUSE_SCHEMAS.items()}
    expected.update({f"medicitas_meta{DDL_SUFFIX}.{name}": schema for name, schema in META_SCHEMAS.items()})

    for table, schema in expected.items():
        assert spark.table(table).schema == schema, table
        partitions = [column.name for column in spark.catalog.listColumns(table) if column.isPartition]
        assert partitions == ([FACT_PARTITION_COLUMN] if table.endswith(FACT_APPOINTMENT) else []), table
        name = table.split(".")[1]
        suffix = f"/{name}" if name == FACT_APPOINTMENT else f"/{name}/pub=initial"
        assert _location(spark, table).endswith(suffix), table


VIEW_LABELS = ("tenant_id", "clinic_name", "status_label_es", "status_order", "scheduled_date", "scheduled_month",
               "created_date", "professional_name", "professional_specialty", "service_name", "service_specialty")


@pytest.mark.e2("E2-9")
def test_exposed_views_carry_the_labels_and_the_tenant(spark: SparkSession, analytics_plane_root: Path,
                                                       tmp_path: Path) -> None:
    """Preparation: 00, 01, 20, 21 and 30_views.sql applied to an in-memory catalog. Expected: the three
    views of contract C8 exist; v_appointment_analytics has the fact's measures and flags plus the
    labels of C8; every view keeps tenant_id for the Superset RLS (D09.2); the view text checks the
    gate twice (join condition and scalar subquery, developers' decision, Etapa 7)."""
    ddl = analytics_plane_root / "sql" / "ddl"
    _apply_ddl(spark, [ddl / name for name in ("00_databases.sql", "01_gate.sql", "20_dw.sql", "21_meta.sql",
                                               "30_views.sql")], tmp_path)
    database = f"medicitas_dw{DDL_SUFFIX}"

    analytics = spark.table(f"{database}.v_appointment_analytics").columns
    assert set(VIEW_LABELS) <= set(analytics)
    assert {"lead_time_hours", "is_booked", "is_attended", "is_no_show", "is_cancelled", "is_rescheduled"} \
        <= set(WAREHOUSE_SCHEMAS[FACT_APPOINTMENT].fieldNames()) & set(analytics)
    assert spark.table(f"{database}.v_load_status").columns == [
        "tenant_id", "clinic_name", "publication_id", "completed_at_utc", "batch_ids"]
    assert "tenant_id" in spark.table(f"{database}.v_pipeline_operations").columns
    views_sql = (ddl / "30_views.sql").read_text(encoding="utf-8")
    assert views_sql.count("CROSS JOIN medicitas_meta${env_suffix}.publication_gate g") == 3
    assert views_sql.count("FROM medicitas_meta${env_suffix}.publication_gate gs)") == 3


@pytest.mark.e2("E2-10")
def test_no_warehouse_column_is_a_forbidden_field() -> None:
    """E2-10 / D09.1: the warehouse carries no patient data."""
    columns = {name for schema in (*WAREHOUSE_SCHEMAS.values(), *META_SCHEMAS.values()) for name in schema.fieldNames()}

    assert not {name for name in columns if is_forbidden_field(name)}


def test_publication_id_round_trips_and_rejects_anything_else() -> None:
    publication_id = PublicationId.new(datetime(2026, 12, 6, 15, 4, 5, 999, tzinfo=timezone.utc),
                                       token=lambda: "0a1b2c3d")

    assert str(publication_id) == "pub-20261206T150405Z-0a1b2c3d"
    assert PublicationId.parse(str(publication_id)) == publication_id
    for invalid in ("pub-20261206T150405Z-0A1B2C3D", "pub-20261206-0a1b2c3d", "x'; DROP TABLE t; --", ""):
        with pytest.raises(ValueError):
            PublicationId.parse(invalid)


def test_publication_layout_follows_contract_c2(tmp_path: Path) -> None:
    lake = LakePaths.for_space(tmp_path, ExecutionSpace.TEST)
    pid = "pub-20261206T150405Z-0a1b2c3d"

    assert lake.publication_location("dim_clinic", pid) == tmp_path / "test/warehouse/dim_clinic" / f"pub={pid}"
    assert lake.partition_publication_location(FACT_APPOINTMENT, fact_partition_spec("2026-10"), pid) == \
        tmp_path / "test/warehouse/fact_appointment/scheduled_month=2026-10" / f"pub={pid}"
    assert lake.quarantine_stale_file("fixture-20261205T100000Z-1").name == "r11-stale-version.parquet"
    with pytest.raises(ValueError):
        fact_partition_spec("2026-13")


def test_only_planned_and_staged_publications_can_be_rebuilt() -> None:
    assert {status for status in PublicationStatus if status.is_buildable} == \
        {PublicationStatus.PLANNED, PublicationStatus.STAGED}
    assert {status for status in PublicationStatus if status.is_terminal} == \
        {PublicationStatus.COMPLETED, PublicationStatus.ROLLED_BACK, PublicationStatus.FAILED}


@pytest.mark.e2("E2-8")
def test_fact_counts_reconcile_and_report_the_overlap() -> None:
    counts = FactCounts.from_changes(staged=10, changes={"inserted": 4, "updated": 2, "already_applied": 2,
                                                         "stale": 1, "superseded": 1},
                                     relinked=1, partitions_affected=3)

    assert counts.reconciles and counts.overlap == 3
    assert not FactCounts(staged=2, inserted=1).reconciles
    with pytest.raises(ValueError):
        FactCounts.from_changes(staged=1, changes={"moved": 1}, relinked=0, partitions_affected=0)
