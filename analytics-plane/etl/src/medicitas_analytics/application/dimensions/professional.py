"""``dim_professional``: SCD type 2 on the specialty (step 6.2; decisions D04.3, D04.6, D04.8; section 5).

The build starts from the published dimension (all versions) and applies the staged professionals of
each batch of the run, in extraction order (one observation per batch). Per observed professional,
compared with its current version:

========================  =========================================================================
no version yet            open the first version: ``[0001-01-01, 9999-12-31)``, so it also covers
                          the appointments created before the professional was first observed
current is inferred       complete it: real attributes, same key and validity (D04.8)
version not newer         ignored (an older or repeated record never changes the dimension)
specialty hash differs    close the current version at ``replicated_at`` and open a new one from
                          ``replicated_at`` (the instant the scheduler learned the change)
same specialty hash       no new version: ``source_version`` of the current version is updated
========================  =========================================================================

``display_name`` and ``status`` are type 1 over every version of a professional (documented hybrid),
and ``specialty_name`` is always the current name of each version's own ``specialty_id``. Keys
are ``xxhash64('professional', tenant_id, professional_id, valid_from_utc)``: existing versions keep
theirs, and rebuilding from the same inputs produces the same rows. Repeating a change does not
create a version (equal hash), and a change back to a previous specialty is a real new version.

Limits (declared, section 7 of the decision): history starts at the first observation; two changes
between two observations only show the last one; retroactive corrections are not resolved.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.application.dimensions.members import (
    missing_keys,
    unknown_member,
    without_special_members,
)
from medicitas_analytics.application.dimensions.specialties import with_specialty_names
from medicitas_analytics.application.frames import conform
from medicitas_analytics.domain.surrogate_keys import professional_key, specialty_hash
from medicitas_analytics.domain.warehouse import (
    DIM_PROFESSIONAL_SCHEMA,
    INFERRED_SOURCE_VERSION,
    PENDING_LABEL,
    UNKNOWN_LABEL,
    valid_from_origin,
    valid_to_open,
)

KEY = ("tenant_id", "professional_id")
ACTION_COLUMN = "_action"

# Actions of one observation over the current version.
INSERT = "insert"
COMPLETE = "complete"
NEW_VERSION = "new_version"
TYPE1 = "type1"
IGNORE = "ignore"


def _observations(staged: DataFrame) -> DataFrame:
    return staged.select(
        *KEY,
        F.col("display_name").alias("o_display_name"),
        F.col("specialty_id").alias("o_specialty_id"),
        F.col("status").alias("o_status"),
        F.col("version").alias("o_version"),
        F.col("replicated_at_utc").alias("o_replicated_at"),
        specialty_hash(F.col("specialty_id")).alias("o_attr_hash"),
    )


def _action(current_key: Column) -> Column:
    return (F.when(current_key.isNull(), INSERT)
            .when(F.col("c_is_inferred"), COMPLETE)
            .when(~(F.col("o_version") > F.col("c_source_version")), IGNORE)
            .when(F.col("o_attr_hash") != F.col("c_attr_hash"), NEW_VERSION)
            .otherwise(TYPE1))


def apply_observation(state: DataFrame, staged: DataFrame) -> DataFrame:
    """The dimension after one batch. ``state``: regular rows of the dimension; ``staged``: the
    ``stg_professionals`` rows of ONE batch (already one row per professional, max version)."""
    current = state.where(F.col("is_current")).select(
        *KEY,
        F.col("professional_key").alias("c_key"),
        F.col("source_version").alias("c_source_version"),
        F.col("attr_hash").alias("c_attr_hash"),
        F.col("is_inferred").alias("c_is_inferred"),
    )
    events = (_observations(staged).join(current, list(KEY), "left")
              .withColumn(ACTION_COLUMN, _action(F.col("c_key")))
              .where(F.col(ACTION_COLUMN) != IGNORE)
              .drop("c_key", "c_source_version", "c_attr_hash", "c_is_inferred"))

    untouched = state.join(events.select(*KEY), list(KEY), "left_anti")
    return conform(untouched, DIM_PROFESSIONAL_SCHEMA).unionByName(_updated_versions(state, events)) \
        .unionByName(_opened_versions(events))


def _updated_versions(state: DataFrame, events: DataFrame) -> DataFrame:
    """Existing versions of the observed professionals, after the event."""
    action, current = F.col(ACTION_COLUMN), F.col("is_current")
    closing = (action == NEW_VERSION) & current
    completing = action == COMPLETE
    touched = state.join(events, list(KEY), "inner")
    return conform(touched.select(
        "professional_key", *KEY,
        F.col("o_display_name").alias("display_name"),  # type 1 on every version
        F.when(completing, F.col("o_specialty_id")).otherwise(F.col("specialty_id")).alias("specialty_id"),
        F.when(completing, F.lit(None)).otherwise(F.col("specialty_name")).alias("specialty_name"),
        F.col("o_status").alias("status"),  # type 1 on every version
        "valid_from_utc",
        F.when(closing, F.col("o_replicated_at")).otherwise(F.col("valid_to_utc")).alias("valid_to_utc"),
        F.when(closing, F.lit(False)).otherwise(current).alias("is_current"),
        F.when(current & action.isin(COMPLETE, TYPE1), F.col("o_version"))
        .otherwise(F.col("source_version")).alias("source_version"),
        F.when(completing, F.col("o_attr_hash")).otherwise(F.col("attr_hash")).alias("attr_hash"),
        F.when(completing, F.lit(False)).otherwise(F.col("is_inferred")).alias("is_inferred"),
    ), DIM_PROFESSIONAL_SCHEMA)


def _opened_versions(events: DataFrame) -> DataFrame:
    """First versions of new professionals and the new current version after a specialty change."""
    action = F.col(ACTION_COLUMN)
    valid_from = F.when(action == INSERT, valid_from_origin()).otherwise(F.col("o_replicated_at"))
    opening = events.where(action.isin(INSERT, NEW_VERSION))
    return conform(opening.select(
        professional_key(F.col("tenant_id"), F.col("professional_id"), valid_from).alias("professional_key"),
        *KEY,
        F.col("o_display_name").alias("display_name"),
        F.col("o_specialty_id").alias("specialty_id"),
        F.lit(None).alias("specialty_name"),
        F.col("o_status").alias("status"),
        valid_from.alias("valid_from_utc"),
        valid_to_open().alias("valid_to_utc"),
        F.lit(True).alias("is_current"),
        F.col("o_version").alias("source_version"),
        F.col("o_attr_hash").alias("attr_hash"),
        F.lit(False).alias("is_inferred"),
    ), DIM_PROFESSIONAL_SCHEMA)


def inferred_professionals(state: DataFrame, referenced: DataFrame) -> DataFrame:
    """Inferred first versions for referenced professionals the dimension does not have (D04.8):
    the same key the real first version will have, so completing them never moves a fact."""
    origin = valid_from_origin()
    return conform(missing_keys(referenced, state, KEY).select(
        professional_key(F.col("tenant_id"), F.col("professional_id"), origin).alias("professional_key"),
        *KEY,
        F.lit(PENDING_LABEL).alias("display_name"),
        F.lit(None).alias("specialty_id"),
        F.lit(PENDING_LABEL).alias("specialty_name"),
        F.lit(None).alias("status"),
        origin.alias("valid_from_utc"),
        valid_to_open().alias("valid_to_utc"),
        F.lit(True).alias("is_current"),
        F.lit(INFERRED_SOURCE_VERSION).alias("source_version"),
        specialty_hash(F.lit(None).cast("string")).alias("attr_hash"),
        F.lit(True).alias("is_inferred"),
    ), DIM_PROFESSIONAL_SCHEMA)


def build_dim_professional(spark: SparkSession, published: DataFrame, staged_professionals: DataFrame,
                           batch_ids: Sequence[str], referenced: DataFrame, specialty_names: DataFrame) -> DataFrame:
    """``staged_professionals``: ``stg_professionals`` of the run's batches (with ``batch_id``);
    ``referenced``: ``(tenant_id, professional_id)`` of the run's appointments."""
    state = conform(without_special_members(published, "professional_key"), DIM_PROFESSIONAL_SCHEMA)
    for batch_id in batch_ids:  # one observation per batch, in extraction order (a few per run)
        state = apply_observation(state, staged_professionals.where(F.col("batch_id") == batch_id))
        # Cuts the lineage between batches: the dimension is small and the plan stays bounded.
        state = state.localCheckpoint()
    state = state.unionByName(inferred_professionals(state, referenced))
    named = conform(with_specialty_names(state, specialty_names), DIM_PROFESSIONAL_SCHEMA)
    unknown = unknown_member(spark, DIM_PROFESSIONAL_SCHEMA, "professional_key", {
        "display_name": UNKNOWN_LABEL, "specialty_name": UNKNOWN_LABEL, "is_current": True, "is_inferred": False})
    return named.unionByName(unknown)
