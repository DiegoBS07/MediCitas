"""Incremental cut without gaps (step 4.7; decisions D02.1 and D03.2; E2-2, CA4).

Runs the real extractor and validator in the ``test`` execution space against the live scheduler.
Concurrency is orchestrated with extra ``sch_app`` connections acting through the service's actor
role, so every OLTP write goes through the same grants, RLS and triggers as the application.
"""

from __future__ import annotations

from collections.abc import Callable

import psycopg
import pytest
from oltp_support import act_as_clinic_admin, appointments_by_id, extract_and_validate

from medicitas_analytics.application.extract_batch import ExtractBatch
from medicitas_analytics.application.validate_raw_batch import ValidateRawBatch
from medicitas_analytics.domain.batches import ExtractionMode
from medicitas_analytics.infrastructure.control import ControlRepository
from medicitas_analytics.infrastructure.raw import RawBatchInspector

TOUCH = "UPDATE appointments SET status = status WHERE id = %s RETURNING version, change_xid::text"


def _any_appointment(extractor_connection: psycopg.Connection, offset: int = 0) -> tuple[str, str, int]:
    return extractor_connection.execute(
        "SELECT id::text, tenant_id::text, version FROM appointments ORDER BY id OFFSET %s LIMIT 1", (offset,)
    ).fetchone()


@pytest.mark.e2("E2-2")
@pytest.mark.ca("CA4")
def test_transaction_open_during_extraction_is_picked_up_by_the_next_batch(
    extractor: ExtractBatch, validator: ValidateRawBatch, inspector: RawBatchInspector,
    control: ControlRepository, scheduler_extractor: psycopg.Connection, scheduler_runtime: psycopg.Connection,
) -> None:
    """Preparation: a transaction updates an appointment and stays open while batch k (initial) is
    extracted and validated; it commits afterwards and batch k+1 (incremental) runs.
    Expected: batch k holds the previous version (the open change is invisible to its snapshot);
    the checkpoint (xmin of snapshot k) does not pass the open transaction's xid; batch k+1 holds the
    new version with that change_xid. Requirement: E2-2 (no gap for late commits), CA4."""
    appointment_id, tenant_id, version = _any_appointment(scheduler_extractor)

    with scheduler_runtime.transaction():
        act_as_clinic_admin(scheduler_runtime, tenant_id)
        new_version, open_xid = scheduler_runtime.execute(TOUCH, (appointment_id,)).fetchone()
        batch_k = extract_and_validate(extractor, validator, ExtractionMode.INITIAL)
    # The transaction committed here, after snapshot k.

    checkpoint = control.checkpoint("appointments")
    assert checkpoint.last_batch_id == batch_k
    assert int(checkpoint.snapshot_xmin) <= int(open_xid)
    assert appointments_by_id(inspector, batch_k)[appointment_id]["version"] == version

    batch_k1 = extract_and_validate(extractor, validator, ExtractionMode.INCREMENTAL)
    record = appointments_by_id(inspector, batch_k1)[appointment_id]
    assert (record["version"], record["change_xid"]) == (new_version, open_xid)
    assert new_version == version + 1


@pytest.mark.e2("E2-2")
@pytest.mark.ca("CA4")
def test_cancellation_of_an_existing_appointment_appears_in_the_next_batch(
    extractor: ExtractBatch, validator: ValidateRawBatch, inspector: RawBatchInspector,
    scheduler_extractor: psycopg.Connection, scheduler_runtime: psycopg.Connection,
) -> None:
    """Preparation: batch k (initial); then a booked future appointment is really cancelled by the
    clinic administrator (developers' decision, Etapa 4); then batch k+1 (incremental).
    Expected: k has it booked; k+1 has it cancelled with cancelled_at and version + 1, and without
    the free-text reason or the actor (C4). Requirement: E2-2 (modified rows are detected), CA4."""
    row = scheduler_extractor.execute(
        """SELECT id::text, tenant_id::text, version FROM appointments
           WHERE status = 'booked' AND starts_at > now() + interval '1 day'
           ORDER BY starts_at DESC, id LIMIT 1"""
    ).fetchone()
    assert row is not None, "the demo seed must contain booked future appointments"
    appointment_id, tenant_id, version = row

    batch_k = extract_and_validate(extractor, validator, ExtractionMode.INITIAL)
    with scheduler_runtime.transaction():
        act_as_clinic_admin(scheduler_runtime, tenant_id)
        scheduler_runtime.execute(
            """UPDATE appointments SET status = 'cancelled', cancel_reason = 'Analytics CA4 test (synthetic)',
                      cancelled_by_subject = gen_random_uuid(), cancelled_at = clock_timestamp(),
                      version = version + 1
               WHERE id = %s AND status = 'booked'""",
            (appointment_id,),
        )
    batch_k1 = extract_and_validate(extractor, validator, ExtractionMode.INCREMENTAL)

    before = appointments_by_id(inspector, batch_k)[appointment_id]
    after = appointments_by_id(inspector, batch_k1)[appointment_id]
    assert (before["status"], before["cancelled_at"]) == ("booked", None)
    assert after["status"] == "cancelled"
    assert after["cancelled_at"] is not None
    assert after["version"] == version + 1
    assert "cancel_reason" not in after and "cancelled_by_subject" not in after


@pytest.mark.e2("E2-2")
@pytest.mark.ca("CA4")
def test_overlap_is_reread_without_loss(
    extractor: ExtractBatch, validator: ValidateRawBatch, inspector: RawBatchInspector, control: ControlRepository,
    scheduler_extractor: psycopg.Connection, scheduler_runtime_factory: Callable[[], psycopg.Connection],
) -> None:
    """Preparation: an older transaction holds an xid (so the snapshot xmin stays behind); a newer
    one updates an appointment and commits; batch k (initial) runs; the old transaction ends; batch
    k+1 (incremental) runs. Expected: the committed change is in k, and since its change_xid is
    >= the checkpoint it is read again in k+1 with the same version (overlap, deduplicated later by
    version, D03.3): nothing between the two snapshots is lost. Requirement: E2-2, CA4."""
    appointment_id, tenant_id, version = _any_appointment(scheduler_extractor, offset=1)
    older = scheduler_runtime_factory()
    writer = scheduler_runtime_factory()

    with older.transaction():
        older_xid = older.execute("SELECT pg_current_xact_id()::text").fetchone()[0]
        with writer.transaction():
            act_as_clinic_admin(writer, tenant_id)
            new_version, change_xid = writer.execute(TOUCH, (appointment_id,)).fetchone()
        batch_k = extract_and_validate(extractor, validator, ExtractionMode.INITIAL)
        checkpoint = control.checkpoint("appointments")

    batch_k1 = extract_and_validate(extractor, validator, ExtractionMode.INCREMENTAL)

    assert int(checkpoint.snapshot_xmin) <= int(older_xid) < int(change_xid)
    in_k = appointments_by_id(inspector, batch_k)[appointment_id]
    in_k1 = appointments_by_id(inspector, batch_k1)[appointment_id]
    assert in_k["version"] == in_k1["version"] == new_version == version + 1
    assert in_k["change_xid"] == in_k1["change_xid"] == change_xid
