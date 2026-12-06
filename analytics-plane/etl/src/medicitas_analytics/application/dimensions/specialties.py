"""Specialty names for the denormalized dimensions (decisions D02.2, D04.2).

The specialty name only exists in the catalog (``stg_specialties``). ``dim_service`` and
``dim_professional`` carry it as a type 1 attribute: always the latest known name of the row's
``specialty_id``. Every batch reads the whole catalog, so the latest batch of the run normally has
every name; names already published are the fallback for a batch that lacks one, and
``"Pendiente"`` is used when the name is not known anywhere (D04.8).
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from medicitas_analytics.application.frames import keep_latest, with_batch_order
from medicitas_analytics.domain.warehouse import PENDING_LABEL

KEY = ("tenant_id", "specialty_id")
NAME_COLUMN = "specialty_name"
_LOOKUP_COLUMN = "_specialty_name_lookup"


def specialty_names(staged_specialties: DataFrame, batch_ids: Sequence[str], *published: DataFrame) -> DataFrame:
    """``(tenant_id, specialty_id, specialty_name)``, one row per specialty: the run's latest batch
    first, then the real (non-placeholder) names of the ``published`` dimensions."""
    from_batches = keep_latest(with_batch_order(staged_specialties, batch_ids), KEY, versioned=False).select(
        *KEY, F.col("name").alias(NAME_COLUMN))
    known = None
    for dimension in published:
        names = dimension.where(F.col("specialty_id").isNotNull() & F.col(NAME_COLUMN).isNotNull()
                                & (F.col(NAME_COLUMN) != PENDING_LABEL)).select(*KEY, NAME_COLUMN)
        known = names if known is None else known.unionByName(names)
    if known is None:
        return from_batches
    # Deterministic when two published rows disagree: the greatest name.
    fallback = known.groupBy(*KEY).agg(F.max(NAME_COLUMN).alias(NAME_COLUMN)).join(from_batches, list(KEY), "left_anti")
    return from_batches.unionByName(fallback)


def with_specialty_names(dimension: DataFrame, names: DataFrame) -> DataFrame:
    """Refreshes ``specialty_name`` of every row from ``names``; keeps the row's own name when the
    lookup has none, and falls back to ``"Pendiente"``."""
    lookup = names.select(*KEY, F.col(NAME_COLUMN).alias(_LOOKUP_COLUMN))
    refreshed: Column = F.coalesce(F.col(_LOOKUP_COLUMN), F.col(NAME_COLUMN), F.lit(PENDING_LABEL))
    return (dimension.join(F.broadcast(lookup), list(KEY), "left")
            .withColumn(NAME_COLUMN, refreshed)
            .drop(_LOOKUP_COLUMN))
