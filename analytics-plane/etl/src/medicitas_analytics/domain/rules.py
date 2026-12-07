"""Quality rules of contract C9 (step 5.2; decision D03.4, Strategy pattern).

Each ``Rule`` is a strategy: an id, a reason code and a Spark condition that is TRUE when a record
breaks it. The validator composes any list of rules into one projection, so adding a rule never
changes the validator (open/closed). R11 ``STALE_VERSION`` is evaluated against the published fact
in Etapa 6, not here.

Rules read the working columns built by the staging normalization: ``_raw.<field>`` (the string as
read), the typed column (``version``, ``starts_at_utc``, ...) and, for appointments,
``clinic_timezone``. Once a line is corrupt (R01) no other rule is evaluated on it: its fields are
all NULL and would only add noise.

The appointment rules are C9 R01–R10. The dimension sources get the generic ones (R01, R02, R03,
R04, R07), with their rejections in the same quarantine table (developers' decision, Etapa 5).
Missing professionals, services or specialties are NOT rejections: they become inferred members
in Etapa 6 (D04.8).
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from functools import reduce

from pyspark.sql import Column
from pyspark.sql import functions as F

from medicitas_analytics.domain.appointments import (
    CANCELLED_STATUS,
    KNOWN_STATUSES,
    OUTCOME_STATUSES,
)
from medicitas_analytics.domain.normalization import is_uuid
from medicitas_analytics.domain.schemas import (
    CORRUPT_RECORD_COLUMN,
    RAW_STRUCT_COLUMN,
    RECORD_FIELDS,
    FieldKind,
    TypedField,
)
from medicitas_analytics.domain.sources import Source


@dataclass(frozen=True, eq=False)
class Rule:
    rule_id: str
    reason_code: str
    condition: Column  # TRUE = the record is rejected; NULL is treated as FALSE by the validator
    detail: Column     # human-readable explanation stored in reason_detail


@dataclass(frozen=True)
class RecordContract:
    """What the generic rules check for one source."""

    source: Source
    key_fields: tuple[str, ...]       # business key: deduplication and quarantine record_key
    required_fields: tuple[str, ...]  # R02
    uuid_fields: tuple[str, ...]      # R03 (checked only when present)
    # Staged instant that breaks ties between equal versions of a key (deduplication, D03.3).
    recency_field: str | None = None

    @property
    def instant_fields(self) -> tuple[TypedField, ...]:  # R04
        return tuple(field for field in RECORD_FIELDS[self.source] if field.kind is FieldKind.INSTANT)

    @property
    def versioned(self) -> bool:  # R07
        return any(field.name == "version" for field in RECORD_FIELDS[self.source])


CONTRACTS: dict[Source, RecordContract] = {
    contract.source: contract
    for contract in (
        RecordContract(
            Source.APPOINTMENTS,
            key_fields=("tenant_id", "appointment_id"),
            required_fields=("appointment_id", "tenant_id", "professional_id", "service_id", "starts_at",
                             "ends_at", "status", "created_at", "version"),
            uuid_fields=("appointment_id", "tenant_id", "professional_id", "service_id", "rescheduled_from_id"),
            recency_field="updated_at_utc",
        ),
        # The time zone is required: without it no local date can be derived (D03.5, R10).
        RecordContract(Source.CLINICS, key_fields=("tenant_id",),
                       required_fields=("tenant_id", "timezone", "version"), uuid_fields=("tenant_id",),
                       recency_field="replicated_at_utc"),
        RecordContract(Source.PROFESSIONALS, key_fields=("tenant_id", "professional_id"),
                       required_fields=("professional_id", "tenant_id", "version"),
                       uuid_fields=("professional_id", "tenant_id", "specialty_id"), recency_field="replicated_at_utc"),
        RecordContract(Source.SERVICES, key_fields=("tenant_id", "service_id"),
                       required_fields=("service_id", "tenant_id", "version"),
                       uuid_fields=("service_id", "tenant_id", "specialty_id"), recency_field="replicated_at_utc"),
        RecordContract(Source.SPECIALTIES, key_fields=("tenant_id", "specialty_id"),
                       required_fields=("specialty_id", "tenant_id"), uuid_fields=("specialty_id", "tenant_id")),
    )
}


# -- building blocks ------------------------------------------------------------------------------
def raw(name: str) -> Column:
    """The field exactly as read (string or NULL)."""
    return F.col(f"{RAW_STRUCT_COLUMN}.{name}")


def _any(conditions: Iterable[Column]) -> Column:
    return reduce(lambda left, right: left | right, conditions)


def _names_where(names: Sequence[str], predicate: Callable[[str], Column]) -> Column:
    """Comma-separated names of the fields for which ``predicate`` holds."""
    return F.concat_ws(", ", *(F.when(predicate(name), F.lit(name)) for name in names))


def _rule_over_fields(rule_id: str, reason_code: str, label: str, names: Sequence[str],
                      breaks: Callable[[str], Column]) -> Rule:
    conditions = [F.coalesce(breaks(name), F.lit(False)) for name in names]
    return Rule(rule_id, reason_code, _any(conditions), F.concat(F.lit(f"{label}: "), _names_where(names, breaks)))


def _only_if_parseable(rule: Rule) -> Rule:
    return Rule(rule.rule_id, rule.reason_code, F.col(CORRUPT_RECORD_COLUMN).isNull() & rule.condition, rule.detail)


# -- C9 catalog -----------------------------------------------------------------------------------
def corrupt_record() -> Rule:
    return Rule("R01", "CORRUPT_RECORD", F.col(CORRUPT_RECORD_COLUMN).isNotNull(),
                F.lit("the line is not a valid JSON record"))


def missing_required_field(fields: Sequence[str]) -> Rule:
    return _rule_over_fields("R02", "MISSING_REQUIRED_FIELD", "null", fields, lambda name: raw(name).isNull())


def invalid_uuid(fields: Sequence[str]) -> Rule:
    return _rule_over_fields("R03", "INVALID_UUID", "not a UUID", fields,
                             lambda name: raw(name).isNotNull() & ~is_uuid(raw(name)))


def invalid_timestamp(fields: Sequence[TypedField]) -> Rule:
    staged = {field.name: field.staged_name for field in fields}
    return _rule_over_fields("R04", "INVALID_TIMESTAMP", "not an ISO-8601 instant with offset", tuple(staged),
                             lambda name: raw(name).isNotNull() & F.col(staged[name]).isNull())


def invalid_interval() -> Rule:
    return Rule("R05", "INVALID_INTERVAL", F.col("ends_at_utc") <= F.col("starts_at_utc"),
                F.lit("ends_at <= starts_at"))


def unknown_status() -> Rule:
    return Rule("R06", "UNKNOWN_STATUS", raw("status").isNotNull() & ~raw("status").isin(*KNOWN_STATUSES),
                F.concat(F.lit("unknown status: "), raw("status")))


def invalid_version() -> Rule:
    return Rule("R07", "INVALID_VERSION",
                raw("version").isNotNull() & (F.col("version").isNull() | (F.col("version") < 1)),
                F.concat(F.lit("version is not an integer >= 1: "), raw("version")))


def inconsistent_cancellation() -> Rule:
    cancelled = raw("status") == CANCELLED_STATUS
    has_cancelled_at = raw("cancelled_at").isNotNull()
    return Rule("R08", "INCONSISTENT_CANCELLATION", (cancelled & ~has_cancelled_at) | (has_cancelled_at & ~cancelled),
                F.when(cancelled, F.lit("cancelled without cancelled_at"))
                .otherwise(F.concat(F.lit("cancelled_at with status "), raw("status"))))


def inconsistent_outcome() -> Rule:
    outcome = raw("status").isin(*OUTCOME_STATUSES)
    has_outcome_at = raw("outcome_recorded_at").isNotNull()
    return Rule("R09", "INCONSISTENT_OUTCOME", (outcome & ~has_outcome_at) | (has_outcome_at & ~outcome),
                F.when(outcome, F.concat(raw("status"), F.lit(" without outcome_recorded_at")))
                .otherwise(F.concat(F.lit("outcome_recorded_at with status "), raw("status"))))


def unresolvable_clinic() -> Rule:
    return Rule("R10", "UNRESOLVABLE_CLINIC", raw("tenant_id").isNotNull() & F.col("clinic_timezone").isNull(),
                F.lit("tenant_id has no clinic in the batch or in the published dim_clinic"))


def generic_rules(contract: RecordContract) -> list[Rule]:
    rules = [missing_required_field(contract.required_fields), invalid_uuid(contract.uuid_fields)]
    if contract.instant_fields:
        rules.append(invalid_timestamp(contract.instant_fields))
    if contract.versioned:
        rules.append(invalid_version())
    return rules


def rules_for(source: Source) -> tuple[Rule, ...]:
    """The rules of one source, ordered by rule id (the order of ``rule_ids`` in quarantine)."""
    rules = generic_rules(CONTRACTS[source])
    if source is Source.APPOINTMENTS:
        rules += [invalid_interval(), unknown_status(), inconsistent_cancellation(), inconsistent_outcome(),
                  unresolvable_clinic()]
    guarded = [_only_if_parseable(rule) for rule in rules]
    return tuple(sorted([corrupt_record(), *guarded], key=lambda rule: rule.rule_id))
