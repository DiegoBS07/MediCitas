"""Deterministic surrogate keys (decision D04.3; contract C7).

``xxhash64`` (BIGINT) of the business key with a type prefix, evaluated by Spark: rebuilding a
dimension, reprocessing a batch or loading in another order always produces the same keys, with no
sequence or shared state. The prefix keeps a clinic and a service with the same UUID apart. A
collision is checked before publishing (step 6.3) and aborts the publication.

``specialty_hash`` is the ``attr_hash`` of ``dim_professional``: the hash of its only historical
attribute (D04.6). ``xxhash64`` of NULL is a constant, so an inferred professional (no specialty)
has a well-defined hash too.
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F


def clinic_key(tenant_id: Column) -> Column:
    return F.xxhash64(F.lit("clinic"), tenant_id)


def service_key(tenant_id: Column, service_id: Column) -> Column:
    return F.xxhash64(F.lit("service"), tenant_id, service_id)


def professional_key(tenant_id: Column, professional_id: Column, valid_from_utc: Column) -> Column:
    """One key per SCD2 version: the business key plus the start of its validity."""
    return F.xxhash64(F.lit("professional"), tenant_id, professional_id, valid_from_utc)


def appointment_key(tenant_id: Column, appointment_id: Column) -> Column:
    return F.xxhash64(F.lit("appointment"), tenant_id, appointment_id)


def specialty_hash(specialty_id: Column) -> Column:
    return F.xxhash64(specialty_id)
