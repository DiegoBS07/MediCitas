"""Checks of a whole publication before anything is swapped (step 7.1; decisions D05.1, D05.2, D05.3).

The new fact is what the swaps will expose: the published partitions the publication does not touch
plus its staged partitions. The checks, all Spark aggregations:

- dimensions as they will be exposed: the step 6.3 checks;
- staged fact rows: required columns, foreign keys (special members ``-1``/``-2`` are dimension
  rows) and an in-scope status (``application/facts/validation.py``);
- new fact: ``(tenant_id, appointment_id)`` unique; no published appointment disappears ("ninguna
  cita ajena al lote desaparece"); ``applied_version`` never decreases;
- per affected partition: ``new = previous − outgoing + incoming``, where outgoing are the previous
  rows not kept in that partition and incoming the new rows that were not there; every incoming
  appointment must come from the publication's batches or from another published partition;
- the gate has exactly one row, ``OPEN`` or ``LOCKED``;
- ``load_status``: one row per clinic.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from medicitas_analytics.application.dimensions.validation import dimension_violations
from medicitas_analytics.application.facts.validation import fact_violations
from medicitas_analytics.domain.warehouse import FACT_PARTITION_COLUMN, GATE_LOCKED, GATE_OPEN

KEY = ("tenant_id", "appointment_id")


@dataclass(frozen=True)
class PartitionCount:
    month: str
    previous: int
    outgoing: int
    incoming: int
    new: int

    @property
    def balances(self) -> bool:
        return self.new == self.previous - self.outgoing + self.incoming


@dataclass(frozen=True)
class PublicationCheck:
    violations: tuple[str, ...]
    partitions: tuple[PartitionCount, ...]

    @property
    def valid(self) -> bool:
        return not self.violations


def _count(frame: DataFrame) -> int:
    return frame.count()


def partition_counts(published: DataFrame, staged_rows: DataFrame, months: Sequence[str]) -> list[PartitionCount]:
    """``previous``, ``outgoing``, ``incoming`` and ``new`` rows of every affected partition."""
    if not months:
        return []
    previous = published.where(F.col(FACT_PARTITION_COLUMN).isin(*months)).select(*KEY, FACT_PARTITION_COLUMN)
    new = staged_rows.select(*KEY, FACT_PARTITION_COLUMN)
    on = [*KEY, FACT_PARTITION_COLUMN]
    counts = {
        "previous": previous, "new": new,
        "outgoing": previous.join(new, on, "left_anti"), "incoming": new.join(previous, on, "left_anti"),
    }
    by_month: dict[str, dict[str, int]] = {month: dict.fromkeys(counts, 0) for month in months}
    for name, frame in counts.items():
        for row in frame.groupBy(FACT_PARTITION_COLUMN).count().collect():
            by_month[row[FACT_PARTITION_COLUMN]][name] = row["count"]
    return [PartitionCount(month, **values) for month, values in sorted(by_month.items())]


def check_publication(published_fact: DataFrame, staged_rows: DataFrame, months: Sequence[str],
                      staged_keys: DataFrame, dimensions: Mapping[str, DataFrame], gate_states: Sequence[str],
                      load_status: DataFrame) -> PublicationCheck:
    """``staged_rows``: the publication's fact partitions (with ``scheduled_month``), persisted by the
    caller; ``staged_keys``: ``(tenant_id, appointment_id)`` of the publication's batches."""
    violations = [str(violation) for violation in dimension_violations(dimensions)]
    if months:
        violations += [f"fact_appointment: {violation}" for violation in fact_violations(staged_rows, dimensions)]

    untouched = published_fact.where(~F.col(FACT_PARTITION_COLUMN).isin(*months)) if months else published_fact
    columns = [*KEY, FACT_PARTITION_COLUMN, "applied_version"]
    new_fact = untouched.select(*columns).unionByName(staged_rows.select(*columns))
    published_keys = published_fact.select(*KEY, F.col("applied_version").alias("previous_version"))

    rows, distinct = new_fact.select(F.count(F.lit(1)), F.countDistinct(*KEY)).first()
    if rows != distinct:
        violations.append(f"fact_appointment: (tenant_id, appointment_id) is not unique ({rows} rows, {distinct} keys)")
    disappeared = _count(published_keys.join(new_fact, list(KEY), "left_anti"))
    if disappeared:
        violations.append(f"fact_appointment: {disappeared} published appointments would disappear")
    reverted = _count(new_fact.join(published_keys, list(KEY))
                      .where(F.col("applied_version") < F.col("previous_version")))
    if reverted:
        violations.append(f"fact_appointment: applied_version would decrease for {reverted} appointments")

    partitions = partition_counts(published_fact, staged_rows, months)
    violations += [f"fact_appointment {count.month}: {count.new} rows != {count.previous} - {count.outgoing} + "
                   f"{count.incoming}" for count in partitions if not count.balances]
    if months:
        previous = published_fact.where(F.col(FACT_PARTITION_COLUMN).isin(*months)).select(*KEY, FACT_PARTITION_COLUMN)
        incoming = staged_rows.select(*KEY, FACT_PARTITION_COLUMN).join(
            previous, [*KEY, FACT_PARTITION_COLUMN], "left_anti").select(*KEY)
        explained = staged_keys.select(*KEY).unionByName(published_fact.select(*KEY))
        unexplained = _count(incoming.join(explained, list(KEY), "left_anti"))
        if unexplained:
            violations.append(f"fact_appointment: {unexplained} incoming rows come neither from the batches nor "
                              "from another partition")

    if len(gate_states) != 1 or gate_states[0] not in (GATE_OPEN, GATE_LOCKED):
        violations.append(f"publication_gate: expected exactly one OPEN/LOCKED row, found {list(gate_states)}")
    clinics, distinct_clinics = load_status.select(F.count(F.lit(1)), F.countDistinct("tenant_id")).first()
    if clinics != distinct_clinics:
        violations.append("load_status: more than one row per clinic")
    return PublicationCheck(tuple(violations), tuple(partitions))
