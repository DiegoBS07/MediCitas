"""Complete and recoverable batches (step 4.7; decisions D02.5, D02.6 and D10.5; E2-3, CA4).

A batch interrupted at any point (injected faults, SIGKILL of the process) is never a ready batch,
leaves the checkpoint untouched, and the retry produces a complete batch without losses.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import psycopg
import pytest
from oltp_support import source_counts

from medicitas_analytics.application.extract_batch import SOURCE_NAMES, ExtractBatch, ExtractionError
from medicitas_analytics.application.validate_raw_batch import ValidateRawBatch
from medicitas_analytics.config import AnalyticsConfig, ExecutionSpace
from medicitas_analytics.domain.batches import BatchStatus, ExtractionMode
from medicitas_analytics.domain.manifest import MANIFEST_FILE_NAME
from medicitas_analytics.infrastructure.control import ControlRepository
from medicitas_analytics.infrastructure.faults import ConfiguredFaultInjector, FaultSetting, InjectedFault
from medicitas_analytics.jobs.extract import build_extract_batch

HELPER = Path(__file__).with_name("blocking_extraction.py")


def _interrupted_batch(control: ControlRepository) -> str:
    writing = control.batches_with_status(BatchStatus.WRITING)
    assert len(writing) == 1
    return writing[0].batch_id


def _assert_not_ready(config: AnalyticsConfig, control: ControlRepository, batch_id: str) -> None:
    """Neither signal of readiness exists: no promoted directory, no COMPLETE state, no checkpoint."""
    assert control.get_batch(batch_id).status is BatchStatus.WRITING
    assert not any(config.lake.raw_batch(source, batch_id).exists() for source in SOURCE_NAMES)
    assert not control.has_any_checkpoint()


def _assert_retry_is_complete(config: AnalyticsConfig, control: ControlRepository, extractor: ExtractBatch,
                              validator: ValidateRawBatch, interrupted: str, expected_counts: dict[str, int]) -> None:
    retry = extractor.run(ExtractionMode.INITIAL)

    old = control.get_batch(interrupted)
    assert old.status is BatchStatus.ABANDONED and "removed" in old.error
    assert not config.lake.incoming_batch(interrupted).exists()
    assert [outcome.valid for outcome in validator.run()] == [True]
    assert retry.record_counts == expected_counts
    assert control.get_batch(retry.batch_id).status is BatchStatus.VALIDATED
    assert control.checkpoint("appointments").last_batch_id == retry.batch_id


@pytest.mark.e2("E2-3")
@pytest.mark.ca("CA4")
@pytest.mark.parametrize("fault", ["extract.after_n_rows:250", "extract.before_rename"])
def test_injected_fault_leaves_no_ready_batch_and_retry_completes(
    fault: str, clean_test_space: AnalyticsConfig, control: ControlRepository, extractor: ExtractBatch,
    validator: ValidateRawBatch, scheduler_extractor: psycopg.Connection, catalog_extractor: psycopg.Connection,
) -> None:
    """Preparation: initial extraction with a fault at ``fault``. Expected: the batch stays WRITING,
    nothing is promoted, the checkpoint does not exist; before the rename the parts and manifests
    are complete but still in ``_incoming``. The retry abandons it, removes its files and produces a
    VALIDATED batch with every source row. Requirement: E2-3 (an incomplete write is never a ready
    batch), CA4."""
    faulty = build_extract_batch(
        clean_test_space, ConfiguredFaultInjector(FaultSetting.parse(fault), ExecutionSpace.TEST))

    with pytest.raises(InjectedFault):
        faulty.run(ExtractionMode.INITIAL)

    interrupted = _interrupted_batch(control)
    _assert_not_ready(clean_test_space, control, interrupted)
    incoming = clean_test_space.lake.incoming_batch(interrupted)
    assert incoming.exists()
    manifests = list(incoming.glob(f"*/{MANIFEST_FILE_NAME}"))
    assert len(manifests) == (len(SOURCE_NAMES) if fault == "extract.before_rename" else 0)

    expected = source_counts(scheduler_extractor, catalog_extractor)
    _assert_retry_is_complete(clean_test_space, control, extractor, validator, interrupted, expected)


@pytest.mark.e2("E2-3")
@pytest.mark.ca("CA4")
def test_killed_extractor_leaves_no_ready_batch_and_retry_completes(
    tmp_path: Path, clean_test_space: AnalyticsConfig, control: ControlRepository, extractor: ExtractBatch,
    validator: ValidateRawBatch, scheduler_extractor: psycopg.Connection, catalog_extractor: psycopg.Connection,
) -> None:
    """Preparation: an extractor process blocks after 1 500 rows (parts already rolled over) and is
    killed with SIGKILL, so no Python cleanup runs. Expected: WRITING batch with a partial part in
    ``_incoming``, nothing promoted, no checkpoint; the retry completes as above.
    Requirement: E2-3, CA4."""
    marker = tmp_path / "blocked"
    process = subprocess.Popen([sys.executable, str(HELPER), str(marker), "1500"])
    try:
        deadline = time.monotonic() + 120
        while not marker.exists():
            assert process.poll() is None, "the extractor exited before reaching the blocking point"
            assert time.monotonic() < deadline, "the extractor did not reach the blocking point"
            time.sleep(0.2)
    finally:
        os.kill(process.pid, signal.SIGKILL)
        process.wait(timeout=30)
    assert process.returncode == -signal.SIGKILL

    interrupted = _interrupted_batch(control)
    _assert_not_ready(clean_test_space, control, interrupted)
    parts = list(clean_test_space.lake.incoming_source(interrupted, "appointments").glob("part-*.jsonl.gz"))
    assert len(parts) >= 2

    expected = source_counts(scheduler_extractor, catalog_extractor)
    _assert_retry_is_complete(clean_test_space, control, extractor, validator, interrupted, expected)


@pytest.mark.e2("E2-3")
def test_tampered_batch_fails_validation_and_keeps_the_checkpoint(
    clean_test_space: AnalyticsConfig, control: ControlRepository, extractor: ExtractBatch,
    validator: ValidateRawBatch,
) -> None:
    """Preparation: a COMPLETE batch whose appointments part is modified on disk before validation.
    Expected: FAILED with the reason, no checkpoint. Requirement: E2-3 (the checkpoint advances
    only after the batch is persisted and validated)."""
    batch_id = extractor.run(ExtractionMode.INITIAL).batch_id
    part = clean_test_space.lake.raw_batch("appointments", batch_id) / "part-00000.jsonl.gz"
    with open(part, "ab") as handle:
        handle.write(b"tampered")

    outcomes = validator.run()

    assert [outcome.valid for outcome in outcomes] == [False]
    record = control.get_batch(batch_id)
    assert record.status is BatchStatus.FAILED and "appointments/part-00000.jsonl.gz" in record.error
    assert not control.has_any_checkpoint()


@pytest.mark.e2("E2-2")
def test_modes_are_guarded_by_the_checkpoint_state(
    control: ControlRepository, extractor: ExtractBatch, validator: ValidateRawBatch,
) -> None:
    """Preparation: an empty test space. Expected: incremental is refused without a checkpoint;
    after a validated initial load, a second initial load is refused; revalidating a VALIDATED batch
    is a no-op. Requirement: E2-2 (the incremental always starts from the last safe checkpoint)."""
    with pytest.raises(ExtractionError, match="no validated checkpoint"):
        extractor.run(ExtractionMode.INCREMENTAL)

    batch_id = extractor.run(ExtractionMode.INITIAL).batch_id
    assert [outcome.valid for outcome in validator.run()] == [True]
    assert validator.run(batch_id=batch_id)[0].checkpoint_advanced is False

    with pytest.raises(ExtractionError, match="checkpoint already exists"):
        extractor.run(ExtractionMode.INITIAL)
