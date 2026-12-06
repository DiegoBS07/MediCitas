"""Appointment lifecycle states and how each staged record is accounted for (decisions D03.3, D03.6).

Every appointment record read from a batch ends in exactly one ``RecordOutcome``, which is what
makes the reconciliation of contract C5 hold:

    read = valid + rejected + deferred + out_of_scope + duplicate
"""

from __future__ import annotations

from enum import Enum


class AppointmentStatus(str, Enum):
    HELD = "held"
    RELEASED = "released"
    BOOKED = "booked"
    ATTENDED = "attended"
    NO_SHOW = "no_show"
    CANCELLED = "cancelled"
    RESCHEDULED = "rescheduled"


KNOWN_STATUSES: tuple[str, ...] = tuple(status.value for status in AppointmentStatus)

# Only appointments that reached ``booked`` are facts (D03.6).
DEFERRED_STATUSES: tuple[str, ...] = (AppointmentStatus.HELD.value,)        # internal saga hold (TTL)
OUT_OF_SCOPE_STATUSES: tuple[str, ...] = (AppointmentStatus.RELEASED.value,)  # hold never confirmed

# States that require ``outcome_recorded_at`` (rule R09) and ``cancelled_at`` (rule R08).
OUTCOME_STATUSES: tuple[str, ...] = (AppointmentStatus.ATTENDED.value, AppointmentStatus.NO_SHOW.value)
CANCELLED_STATUS = AppointmentStatus.CANCELLED.value


class RecordOutcome(str, Enum):
    """Where one appointment record of a batch goes."""

    VALID = "valid"                # staged in stg_appointments
    REJECTED = "rejected"          # quarantine_records, with its reasons (C9)
    DEFERRED = "deferred"          # held: counted, not staged
    OUT_OF_SCOPE = "out_of_scope"  # released: counted, not staged
    DUPLICATE = "duplicate"        # exact duplicate or lower version within the batch: counted only
