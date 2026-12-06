"""Type 1 dimensions: ``dim_clinic`` and ``dim_service`` (step 6.2; decisions D04.2, D04.3, D04.8).

Both are small and rebuilt completely in every publication (E2-8 allows it as long as the keys stay
stable, which the hash keys guarantee by construction):

    new = latest staged record per business key  ∪  published rows the run does not mention
          ∪  inferred members for referenced keys that are still missing  ∪  unknown member (-2)

A staged record overwrites the published attributes (SCD1: the old values are lost, documented),
including an inferred member, whose key does not change. Within a run the latest version wins,
then the most recent batch.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.application.dimensions.members import (
    missing_keys,
    unknown_member,
    without_special_members,
)
from medicitas_analytics.application.dimensions.specialties import with_specialty_names
from medicitas_analytics.application.frames import conform, keep_latest, with_batch_order
from medicitas_analytics.domain.surrogate_keys import clinic_key, service_key
from medicitas_analytics.domain.warehouse import (
    DIM_CLINIC_SCHEMA,
    DIM_SERVICE_SCHEMA,
    PENDING_LABEL,
    UNKNOWN_LABEL,
)

CLINIC_KEY = ("tenant_id",)
SERVICE_KEY = ("tenant_id", "service_id")


def _merge(staged_rows: DataFrame, published: DataFrame, keys: Sequence[str]) -> DataFrame:
    return staged_rows.unionByName(published.join(staged_rows.select(*keys), list(keys), "left_anti"))


def build_dim_clinic(spark: SparkSession, published: DataFrame, staged_clinics: DataFrame,
                     batch_ids: Sequence[str], referenced: DataFrame) -> DataFrame:
    """``staged_clinics``: ``stg_clinics`` rows of the run's batches (with ``batch_id``);
    ``referenced``: ``tenant_id`` of the run's appointments."""
    latest = keep_latest(with_batch_order(staged_clinics, batch_ids), CLINIC_KEY)
    staged_rows = conform(latest.select(
        clinic_key(F.col("tenant_id")).alias("clinic_key"), "tenant_id", "slug",
        F.col("name").alias("clinic_name"), "timezone", F.lit(False).alias("is_inferred"),
    ), DIM_CLINIC_SCHEMA)
    merged = _merge(staged_rows, conform(without_special_members(published, "clinic_key"), DIM_CLINIC_SCHEMA),
                    CLINIC_KEY)
    inferred = conform(missing_keys(referenced, merged, CLINIC_KEY).select(
        clinic_key(F.col("tenant_id")).alias("clinic_key"), "tenant_id",
        F.lit(PENDING_LABEL).alias("clinic_name"), F.lit(True).alias("is_inferred"),
        *(F.lit(None).alias(name) for name in ("slug", "timezone")),
    ), DIM_CLINIC_SCHEMA)
    unknown = unknown_member(spark, DIM_CLINIC_SCHEMA, "clinic_key",
                             {"clinic_name": UNKNOWN_LABEL, "is_inferred": False})
    return merged.unionByName(inferred).unionByName(unknown)


def build_dim_service(spark: SparkSession, published: DataFrame, staged_services: DataFrame,
                      batch_ids: Sequence[str], referenced: DataFrame, specialty_names: DataFrame) -> DataFrame:
    """``staged_services``: ``stg_services`` of the run's batches; ``referenced``: ``(tenant_id,
    service_id)`` of the run's appointments; ``specialty_names``: see ``specialties.py``."""
    latest = keep_latest(with_batch_order(staged_services, batch_ids), SERVICE_KEY)
    staged_rows = conform(latest.select(
        service_key(F.col("tenant_id"), F.col("service_id")).alias("service_key"), "tenant_id", "service_id",
        F.col("name").alias("service_name"), "duration_minutes", "specialty_id",
        F.lit(None).alias("specialty_name"), "status", F.lit(False).alias("is_inferred"),
    ), DIM_SERVICE_SCHEMA)
    merged = _merge(staged_rows, conform(without_special_members(published, "service_key"), DIM_SERVICE_SCHEMA),
                    SERVICE_KEY)
    inferred = conform(missing_keys(referenced, merged, SERVICE_KEY).select(
        service_key(F.col("tenant_id"), F.col("service_id")).alias("service_key"), "tenant_id", "service_id",
        F.lit(PENDING_LABEL).alias("service_name"), F.lit(PENDING_LABEL).alias("specialty_name"),
        F.lit(True).alias("is_inferred"),
        *(F.lit(None).alias(name) for name in ("duration_minutes", "specialty_id", "status")),
    ), DIM_SERVICE_SCHEMA)
    named = conform(with_specialty_names(merged.unionByName(inferred), specialty_names), DIM_SERVICE_SCHEMA)
    unknown = unknown_member(spark, DIM_SERVICE_SCHEMA, "service_key",
                             {"service_name": UNKNOWN_LABEL, "specialty_name": UNKNOWN_LABEL, "is_inferred": False})
    return named.unionByName(unknown)
