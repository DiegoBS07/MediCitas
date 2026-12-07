"""Seeded generator of the performance data set (step 10.3; decision D10.4).

    python -m medicitas_analytics.generators.performance [--env perf] [--seed 20261206]
        [--appointments 500000] [--clinics 10] [--months 12] [--batches 4] [--start 2025-01-01]
        [--output <dir>] [--created-at YYYYMMDDTHHMMSSZ]

Writes raw batches with their C3 manifest, laid out as prepared batches
(``<output>/<batch_id>/<source>/part-00000.jsonl.gz`` + ``_manifest.json`` in every source), by default
under ``<lake>/perf/generated/<created-at>/``. They follow the normal protocol from there: the DAG run
``{"mode": "fixture", "env": "perf", "fixture_path": "<output>"}`` registers them (COMPLETE), validates
them like extracted batches (counts and SHA-256 re-read from disk) and stages, builds and publishes
them. Only the ``perf`` space accepts them (ids ``perf-<UTC>-<n>``, C1).

Every value is a pure function of ``--seed`` and the row number (``xxhash64``/``md5`` in Spark SQL), so
the same parameters give the same records whatever the partitioning; no pandas and no Python loop over
rows. Distributions (declared, not measured from the OLTP):

- clinics alternate ``America/Costa_Rica`` and ``America/Panama``; 4 specialties, 12 professionals
  and 6 services per clinic; every appointment's service matches its professional's specialty;
- creation instants uniform over ``--months`` from ``--start``; lead time 1–60 days skewed to short
  ones (square of a uniform draw); start between 13:00 and 21:30 UTC (morning/afternoon locally);
- final status: booked 15 %, attended 52 %, no-show 10 %, cancelled 12 %, rescheduled 6 %, held 3 %,
  released 2 %; a rescheduled appointment's successor (same clinic) links back to it;
- batch ``n`` holds the appointments created in the ``n``-th slice of the period; 30 % of the closed
  ones are first sent booked (version 1) and closed (version 2) in the next batch, 0.5 % are sent
  twice (exact duplicates), and from the middle batch on every sixth professional has changed
  specialty (version 2, SCD2).

The data set measures transformation and query, not extraction (D10.4, risk declared in Etapa 11).
"""

from __future__ import annotations

import argparse
import gzip
import logging
import shutil
import sys
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from medicitas_analytics.config import AnalyticsConfig, ExecutionSpace
from medicitas_analytics.config.settings import ConfigurationError
from medicitas_analytics.domain.batches import BatchId, ExtractionMode
from medicitas_analytics.domain.manifest import MANIFEST_FILE_NAME, BatchManifest, ManifestFile, SourceManifest
from medicitas_analytics.domain.sources import ALL_SOURCES, Source
from medicitas_analytics.infrastructure.raw import measure_file
from medicitas_analytics.infrastructure.spark import create_spark_session
from medicitas_analytics.jobs.common import EXIT_OK, run_job

logger = logging.getLogger("medicitas.generators.performance")

PART_NAME = "part-00000.jsonl.gz"
BATCH_COLUMN = "batch_number"
INSTANT_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'+00:00'"
STAMP_FORMAT = "%Y%m%dT%H%M%SZ"
DAY_SECONDS = 86_400

TIMEZONES = ("America/Costa_Rica", "America/Panama")
SPECIALTIES = ("Medicina general", "Pediatría", "Dermatología", "Cardiología")
PROFESSIONALS_PER_CLINIC = 12
# Service → (name, specialty index, duration in minutes). Specialties 0 and 1 have two services each.
SERVICES = (
    ("Consulta general", 0, 30), ("Control pediátrico", 1, 20), ("Valoración dermatológica", 2, 40),
    ("Electrocardiograma", 3, 30), ("Seguimiento general", 0, 20), ("Vacunación infantil", 1, 15),
)
# Final status mix (cumulative draw); closed = the statuses reached by an update of a booked one.
STATUS_MIX = (("booked", 0.15), ("attended", 0.52), ("no_show", 0.10), ("cancelled", 0.12),
              ("rescheduled", 0.06), ("held", 0.03), ("released", 0.02))
CLOSED_STATUSES = ("attended", "no_show", "cancelled", "rescheduled")
UPDATED_LATER_SHARE = 0.30
DUPLICATE_SHARE = 0.005
CHANGED_PROFESSIONAL_EVERY = 6


@dataclass(frozen=True)
class PerformanceProfile:
    seed: int = 20261206
    appointments: int = 500_000
    clinics: int = 10
    months: int = 12
    batches: int = 4
    start: date = date(2025, 1, 1)

    def __post_init__(self) -> None:
        for name in ("appointments", "clinics", "months", "batches"):
            if getattr(self, name) < 1:
                raise ConfigurationError(f"--{name} must be at least 1")
        if self.batches > self.appointments:
            raise ConfigurationError("--batches cannot exceed --appointments")

    @property
    def start_epoch(self) -> int:
        return int(datetime(self.start.year, self.start.month, self.start.day, tzinfo=timezone.utc).timestamp())

    @property
    def window_seconds(self) -> int:
        months = self.start.month - 1 + self.months
        end = date(self.start.year + months // 12, months % 12 + 1, 1)
        return (end - self.start).days * DAY_SECONDS

    def slice_start_epoch(self, batch_number: Column | int) -> Column:
        """First instant of the creation slice of a 1-based batch number."""
        return F.lit(self.start_epoch) + F.floor((F.lit(batch_number) - 1) * self.window_seconds / self.batches)


class PerformanceDataGenerator:
    """The five C4 sources as DataFrames, each with the 1-based ``batch_number`` it belongs to."""

    def __init__(self, spark: SparkSession, profile: PerformanceProfile) -> None:
        self._spark = spark
        self._profile = profile

    # -- deterministic building blocks -------------------------------------------------------------
    def _uuid(self, kind: str, *parts: Column) -> Column:
        digest = F.md5(F.concat_ws("|", F.lit(str(self._profile.seed)), F.lit(kind),
                                   *(part.cast("string") for part in parts)))
        return F.concat_ws("-", *(F.substring(digest, start, length)
                                  for start, length in ((1, 8), (9, 4), (13, 4), (17, 4), (21, 12))))

    def _draw(self, row: Column, stream: int) -> Column:
        """Uniform draw in [0, 1) of a row for one independent stream."""
        return F.pmod(F.xxhash64(F.lit(self._profile.seed), row, F.lit(stream)), F.lit(1_000_000)) / 1_000_000

    @staticmethod
    def _instant(epoch_seconds: Column) -> Column:
        return F.date_format(F.timestamp_seconds(epoch_seconds), INSTANT_FORMAT)

    def _status(self, row: Column) -> Column:
        draw, bound, expression = self._draw(row, 7), 0.0, None
        for status, share in STATUS_MIX[:-1]:
            bound += share
            expression = (F.when(draw < bound, status) if expression is None
                          else expression.when(draw < bound, status))
        return expression.otherwise(STATUS_MIX[-1][0])

    def _batches(self) -> DataFrame:
        return self._spark.range(1, self._profile.batches + 1).withColumnRenamed("id", BATCH_COLUMN)

    def _clinic_numbers(self) -> DataFrame:
        return self._spark.range(self._profile.clinics).withColumnRenamed("id", "clinic_no")

    def _replicated_at(self) -> Column:
        return self._instant(F.lit(self._profile.start_epoch))

    # -- dimension sources (every batch carries the full dimension, like an extraction) ---------------
    def clinics(self) -> DataFrame:
        clinic = F.col("clinic_no")
        return self._clinic_numbers().crossJoin(self._batches()).select(
            self._uuid("clinic", clinic).alias("tenant_id"),
            F.format_string("perf-%03d", clinic).alias("slug"),
            F.format_string("Clínica Rendimiento %03d", clinic).alias("name"),
            F.element_at(F.array(*map(F.lit, TIMEZONES)), (F.pmod(clinic, F.lit(len(TIMEZONES))) + 1).cast("int"))
            .alias("timezone"),
            F.lit(1).cast("long").alias("version"),
            self._replicated_at().alias("replicated_at"),
            BATCH_COLUMN,
        )

    def specialties(self) -> DataFrame:
        names = F.array(*map(F.lit, SPECIALTIES))
        frame = self._clinic_numbers().crossJoin(
            self._spark.range(len(SPECIALTIES)).withColumnRenamed("id", "specialty_no")).crossJoin(self._batches())
        return frame.select(
            self._uuid("specialty", F.col("clinic_no"), F.col("specialty_no")).alias("specialty_id"),
            self._uuid("clinic", F.col("clinic_no")).alias("tenant_id"),
            F.element_at(names, (F.col("specialty_no") + 1).cast("int")).alias("name"),
            BATCH_COLUMN,
        )

    def professionals(self) -> DataFrame:
        profile = self._profile
        professional, batch = F.col("professional_no"), F.col(BATCH_COLUMN)
        change_batch = profile.batches // 2 + 1
        changed = (F.pmod(professional, F.lit(CHANGED_PROFESSIONAL_EVERY)) == 0) & (batch >= change_batch) \
            & F.lit(profile.batches > 1)
        specialty = F.when(changed, F.pmod(professional + 1, F.lit(len(SPECIALTIES)))) \
            .otherwise(F.pmod(professional, F.lit(len(SPECIALTIES))))
        frame = self._clinic_numbers().crossJoin(
            self._spark.range(PROFESSIONALS_PER_CLINIC).withColumnRenamed("id", "professional_no")) \
            .crossJoin(self._batches())
        return frame.select(
            self._uuid("professional", F.col("clinic_no"), professional).alias("professional_id"),
            self._uuid("clinic", F.col("clinic_no")).alias("tenant_id"),
            F.format_string("Profesional %03d-%02d", F.col("clinic_no"), professional).alias("display_name"),
            self._uuid("specialty", F.col("clinic_no"), specialty).alias("specialty_id"),
            F.lit("active").alias("status"),
            F.when(changed, 2).otherwise(1).cast("long").alias("version"),
            F.when(changed, self._instant(profile.slice_start_epoch(change_batch)))
            .otherwise(self._replicated_at()).alias("replicated_at"),
            BATCH_COLUMN,
        )

    def services(self) -> DataFrame:
        service = F.col("service_no")

        def attribute(index: int) -> Column:
            return F.element_at(F.array(*(F.lit(entry[index]) for entry in SERVICES)), (service + 1).cast("int"))

        frame = self._clinic_numbers().crossJoin(
            self._spark.range(len(SERVICES)).withColumnRenamed("id", "service_no")).crossJoin(self._batches())
        return frame.select(
            self._uuid("service", F.col("clinic_no"), service).alias("service_id"),
            self._uuid("clinic", F.col("clinic_no")).alias("tenant_id"),
            self._uuid("specialty", F.col("clinic_no"), attribute(1)).alias("specialty_id"),
            attribute(0).alias("name"),
            attribute(2).cast("long").alias("duration_minutes"),
            F.lit("active").alias("status"),
            F.lit(1).cast("long").alias("version"),
            self._replicated_at().alias("replicated_at"),
            BATCH_COLUMN,
        )

    # -- appointments ---------------------------------------------------------------------------------
    def appointments(self) -> DataFrame:
        profile = self._profile
        row, clinics = F.col("id"), F.lit(profile.clinics)
        partitions = max(1, profile.appointments // 100_000)
        offset = F.floor(self._draw(row, 1) * profile.window_seconds / 60) * 60
        created = F.lit(profile.start_epoch) + offset
        lead_days = F.floor(F.pow(self._draw(row, 2), 2) * 60) + 1
        starts = (F.floor(created / DAY_SECONDS) + lead_days) * DAY_SECONDS \
            + (13 + F.floor(self._draw(row, 3) * 9)) * 3600 + F.floor(self._draw(row, 4) * 2) * 1800
        professional = F.floor(self._draw(row, 5) * PROFESSIONALS_PER_CLINIC)
        specialty = F.pmod(professional, F.lit(len(SPECIALTIES)))
        # Services of the professional's specialty: index = specialty (+4 for the second service of 0 and 1).
        service = F.when(specialty < 2, specialty + 4 * F.floor(self._draw(row, 6) * 2)).otherwise(specialty)
        duration = F.element_at(F.array(*(F.lit(entry[2]) for entry in SERVICES)), (service + 1).cast("int"))
        batch = F.least(F.floor(offset * profile.batches / profile.window_seconds) + 1, F.lit(profile.batches))
        predecessor = row - clinics

        base = self._spark.range(0, profile.appointments, numPartitions=partitions).select(
            row,
            F.pmod(row, clinics).alias("clinic_no"),
            created.alias("created_epoch"),
            starts.alias("starts_epoch"),
            (starts + duration * 60).alias("ends_epoch"),
            professional.alias("professional_no"),
            service.alias("service_no"),
            self._status(row).alias("final_status"),
            batch.cast("long").alias("created_batch"),
            F.when((predecessor >= 0) & (self._status(predecessor) == "rescheduled"),
                   self._uuid("appointment", predecessor)).alias("rescheduled_from_id"),
            (self._draw(row, 8) < UPDATED_LATER_SHARE).alias("updated_later_draw"),
            (self._draw(row, 9) < DUPLICATE_SHARE).alias("duplicated"),
        ).withColumn(
            "updated_later",
            F.col("final_status").isin(*CLOSED_STATUSES) & F.col("updated_later_draw")
            & (F.col("created_batch") < profile.batches),
        ).withColumn(
            # Successors of a reschedule never stay held/released: the link must reach a fact.
            "rescheduled_from_id",
            F.when(F.col("final_status").isin("held", "released"), F.lit(None).cast("string")).otherwise(F.col("rescheduled_from_id")),
        )

        first_version = base.where("updated_later").select(
            *self._appointment_columns(F.lit("booked"), F.lit(1), F.col("created_epoch"), F.lit(None).cast("long"), F.lit(None).cast("long")),
            F.col("created_batch").alias(BATCH_COLUMN))

        status = F.col("final_status")
        cancelled = F.when(status == "cancelled",
                           F.col("created_epoch") + F.floor((F.col("starts_epoch") - F.col("created_epoch")) / 120) * 60)
        outcome = F.when(status.isin("attended", "no_show"), F.col("ends_epoch") + 1800)
        rescheduled = F.when(status == "rescheduled",
                             F.col("created_epoch") + F.floor((F.col("starts_epoch") - F.col("created_epoch")) / 120) * 60)
        updated = F.coalesce(cancelled, outcome, rescheduled, F.col("created_epoch"))
        version = F.when(status.isin(*CLOSED_STATUSES), 2).otherwise(1)
        final_batch = F.when(F.col("updated_later"), F.col("created_batch") + 1).otherwise(F.col("created_batch"))
        final_version = base.select(
            *self._appointment_columns(status, version, updated, cancelled, outcome),
            final_batch.alias(BATCH_COLUMN), "duplicated")
        duplicates = final_version.where("duplicated")
        return first_version.unionByName(final_version.drop("duplicated")).unionByName(duplicates.drop("duplicated"))

    def _appointment_columns(self, status: Column, version: Column, updated: Column, cancelled: Column,
                             outcome: Column) -> list[Column]:
        clinic = F.col("clinic_no")
        return [
            self._uuid("appointment", F.col("id")).alias("appointment_id"),
            self._uuid("clinic", clinic).alias("tenant_id"),
            self._uuid("professional", clinic, F.col("professional_no")).alias("professional_id"),
            self._uuid("service", clinic, F.col("service_no")).alias("service_id"),
            self._instant(F.col("starts_epoch")).alias("starts_at"),
            self._instant(F.col("ends_epoch")).alias("ends_at"),
            status.alias("status"),
            F.col("rescheduled_from_id"),
            self._instant(F.col("created_epoch")).alias("created_at"),
            self._instant(updated).alias("updated_at"),
            self._instant(cancelled).alias("cancelled_at"),
            self._instant(outcome).alias("outcome_recorded_at"),
            version.cast("long").alias("version"),
            F.col("created_batch").cast("string").alias("change_xid"),
        ]

    def sources(self) -> dict[Source, DataFrame]:
        frames = {Source.CLINICS: self.clinics(), Source.SPECIALTIES: self.specialties(),
                  Source.PROFESSIONALS: self.professionals(), Source.SERVICES: self.services(),
                  Source.APPOINTMENTS: self.appointments()}
        # Contract C4 field order; the batch number stays as the last (partition) column.
        return {spec.source: frames[spec.source].select(*spec.field_names, BATCH_COLUMN) for spec in ALL_SOURCES}


def batch_ids(created_at: datetime, batches: int) -> list[str]:
    """``perf-<UTC>-<n>``, one second apart so they sort by creation like extracted batches."""
    return [str(BatchId(ExtractionMode.PERF, created_at + timedelta(seconds=number - 1), number))
            for number in range(1, batches + 1)]


class PreparedBatchWriter:
    """Writes each source once (Spark, one gzip JSON Lines file per batch) and lays the files out as
    prepared batches with their C3 manifest. The batch window mirrors the control set: snapshot
    ``"<n>:<n>:"``, ``xmin_from = n-1`` (none for the first), ``xmin_to = n``."""

    def __init__(self, target: Path, ids: Sequence[str]) -> None:
        self._target = target
        self._ids = list(ids)

    def write(self, frames: Mapping[Source, DataFrame]) -> list[BatchManifest]:
        if self._target.exists() and any(self._target.iterdir()):
            raise ConfigurationError(f"output folder {self._target} is not empty")
        self._target.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=self._target, prefix="_spark-") as scratch:
            for source, frame in frames.items():
                (frame.repartition(BATCH_COLUMN).write.mode("overwrite").partitionBy(BATCH_COLUMN)
                 .option("compression", "gzip").option("ignoreNullFields", "false")
                 .json(str(Path(scratch) / source.value)))
            manifests = [self._lay_out(Path(scratch), number, batch_id)
                         for number, batch_id in enumerate(self._ids, start=1)]
        return manifests

    def _lay_out(self, scratch: Path, number: int, batch_id: str) -> BatchManifest:
        sources: dict[str, SourceManifest] = {}
        for spec in ALL_SOURCES:
            source = spec.source.value
            destination = self._target / batch_id / source
            destination.mkdir(parents=True)
            parts = sorted((scratch / source / f"{BATCH_COLUMN}={number}").glob("part-*.json.gz"))
            if len(parts) > 1:
                raise RuntimeError(f"{source} of batch {number} was written as {len(parts)} files")
            if parts:
                shutil.move(str(parts[0]), destination / PART_NAME)
            else:  # a batch without records of this source (tiny profiles)
                (destination / PART_NAME).write_bytes(gzip.compress(b"", mtime=0))
            measured = measure_file(destination / PART_NAME)
            sources[source] = SourceManifest(files=(ManifestFile(PART_NAME, measured.records, measured.sha256),))
        stamp = BatchId.parse(batch_id).created_at.isoformat()
        manifest = BatchManifest(
            batch_id=batch_id, mode=ExtractionMode.PERF, created_at_utc=stamp, completed_at_utc=stamp,
            snapshot=f"{number}:{number}:", xmin_from=None if number == 1 else str(number - 1),
            xmin_to=str(number), sources=sources,
        )
        for spec in ALL_SOURCES:
            (self._target / batch_id / spec.source.value / MANIFEST_FILE_NAME).write_text(manifest.to_json(), "utf-8")
        return manifest


def generate(spark: SparkSession, profile: PerformanceProfile, target: Path,
             created_at: datetime) -> list[BatchManifest]:
    ids = batch_ids(created_at, profile.batches)
    return PreparedBatchWriter(target, ids).write(PerformanceDataGenerator(spark, profile).sources())


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    defaults = PerformanceProfile()
    parser = argparse.ArgumentParser(prog="medicitas_analytics.generators.performance",
                                     description=__doc__.splitlines()[0])
    parser.add_argument("--env", default=ExecutionSpace.PERF.value, help="execution space (only perf)")
    parser.add_argument("--seed", type=int, default=defaults.seed)
    parser.add_argument("--appointments", type=int, default=defaults.appointments)
    parser.add_argument("--clinics", type=int, default=defaults.clinics)
    parser.add_argument("--months", type=int, default=defaults.months)
    parser.add_argument("--batches", type=int, default=defaults.batches)
    parser.add_argument("--start", type=date.fromisoformat, default=defaults.start, help="first month (YYYY-MM-DD)")
    parser.add_argument("--created-at", default=None, help="batch id instant YYYYMMDDTHHMMSSZ (default: now)")
    parser.add_argument("--output", default=None, help="default: <lake>/perf/generated/<created-at>")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)

    def body() -> int:
        config = AnalyticsConfig.from_environment(space=args.env)
        if config.space is not ExecutionSpace.PERF:
            raise ConfigurationError("the performance data set is generated only in the perf space (C1)")
        profile = PerformanceProfile(args.seed, args.appointments, args.clinics, args.months, args.batches,
                                     args.start)
        created_at = (datetime.strptime(args.created_at, STAMP_FORMAT).replace(tzinfo=timezone.utc)
                      if args.created_at else datetime.now(timezone.utc).replace(microsecond=0))
        target = Path(args.output) if args.output else \
            config.lake.space_root / "generated" / created_at.strftime(STAMP_FORMAT)
        spark = create_spark_session("medicitas-performance-generator", config.spark, hive=False)
        try:
            manifests = generate(spark, profile, target, created_at)
        finally:
            spark.stop()
        logger.info("performance data set generated", extra={"fields": {
            "fixture_path": str(target), "seed": profile.seed, "appointments": profile.appointments,
            "clinics": profile.clinics, "months": profile.months, "start": profile.start.isoformat(),
            "batches": [manifest.batch_id for manifest in manifests],
            "appointment_records": sum(manifest.record_counts[Source.APPOINTMENTS.value] for manifest in manifests),
        }})
        return EXIT_OK

    return run_job("generate_performance", body)


if __name__ == "__main__":
    sys.exit(main())
