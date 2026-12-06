"""DAG parameters, job commands and failure classification, and the DAG's structure (steps 8.1–8.4;
decisions D06.2–D06.7, precision P1; E2-6)."""

from __future__ import annotations

from pathlib import Path

import pytest

from medicitas_analytics.jobs.orchestration import (
    PIPELINE_PARAMS,
    ParameterError,
    PipelineParams,
    TaskFailure,
    job_command,
    months_between,
    task_failure,
)

pytestmark = pytest.mark.e2("E2-6")


def test_defaults_are_an_hourly_incremental_run_on_main() -> None:
    params = PipelineParams.parse({})

    assert (params.mode, params.env, params.fault_point) == ("incremental", "main", None)
    assert {name: schema["default"] for name, schema in PIPELINE_PARAMS.items()}["mode"] == "incremental"


@pytest.mark.parametrize("raw, message", [
    ({"mode": "nightly"}, "unknown mode"),
    ({"env": "prod"}, "unknown execution space"),
    ({"fault_point": "stage.after_write"}, "only allowed in the test and perf"),
    ({"env": "test", "fault_point": "stage.never"}, "unknown fault point"),
    ({"mode": "fixture", "env": "test"}, "needs fixture_path"),
    ({"mode": "fixture", "fixture_path": "/f"}, "needs fixture_path and a test or perf space"),
    ({"mode": "reprocess"}, "either period_from/period_to or batch_ids"),
    ({"mode": "reprocess", "period_from": "2026-10", "batch_ids": ["b"]}, "either"),
    ({"mode": "reprocess", "period_from": "2026-10"}, "both period_from and period_to"),
    ({"mode": "reprocess", "period_from": "2026-11", "period_to": "2026-10"}, "is after"),
])
def test_inconsistent_parameters_never_start_a_run(raw: dict, message: str) -> None:
    with pytest.raises(ParameterError, match=message):
        PipelineParams.parse(raw)


def test_reprocess_period_expands_to_its_scheduled_months() -> None:
    """A period is reprocessed without editing code."""
    params = PipelineParams.parse({"mode": "reprocess", "period_from": "2026-11", "period_to": "2027-02"})

    assert params.rebuild_months == ("2026-11", "2026-12", "2027-01", "2027-02")
    assert months_between("2026-10", "2026-10") == ["2026-10"]


def test_fault_points_go_only_to_their_own_jobs() -> None:
    params = PipelineParams.parse({"env": "test", "fault_point": "publish.after_k_swaps:3"})

    assert params.fault_for("publish") == "publish.after_k_swaps:3"
    assert params.fault_for("stage") is None


@pytest.mark.parametrize("code, outcome", [(0, None), (1, TaskFailure.RETRY), (137, TaskFailure.RETRY),
                                           (2, TaskFailure.FAIL), (3, TaskFailure.FAIL)])
def test_exit_codes_decide_retry_or_immediate_failure(code: int, outcome: TaskFailure | None) -> None:
    """Data, state and configuration errors are not retried; anything else is."""
    assert task_failure(code) is outcome


def test_job_commands_quote_literals_and_keep_templates() -> None:
    spark = job_command("stage_batch", ["--env", "{{ params.env | shell }}", "--run-id", "a b"])
    python = job_command("publish", ["--step", "lock"])

    assert spark.startswith('spark-submit --master "local[${SPARK_LOCAL_CORES:-2}]"')
    assert spark.endswith("stage_batch.py --env {{ params.env | shell }} --run-id 'a b'")
    assert python == "python -m medicitas_analytics.jobs.publish --step lock"


# -- the DAG itself (parsed by Airflow, nothing executed) -------------------------------------------
EXPECTED_ORDER = [
    "recover_pending_publication", "acquire_pipeline_lease", "choose_input", "spark_stage_batch",
    "spark_build_dimensions", "spark_build_facts", "spark_validate_publication", "lock_gate", "spark_publish",
    "refresh_thrift_metadata", "unlock_gate", "invalidate_superset_cache", "gc_publications", "record_run_metrics",
    "release_pipeline_lease",
]


@pytest.fixture(scope="module")
def dag(analytics_plane_root: Path):  # noqa: ANN201
    airflow = pytest.importorskip("airflow")
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(analytics_plane_root / "dags"))
    assert not bag.import_errors, bag.import_errors
    assert airflow is not None
    return bag.dags["medicitas_olap_pipeline"]  # parsed only: no metadata database


def test_dag_schedule_concurrency_and_retries(dag) -> None:  # noqa: ANN001
    """Hourly, no catch-up, paused on creation, one active run, retries with
    exponential backoff."""
    assert dag.timetable.expression == "0 * * * *"  # cron of D06.7
    assert (dag.catchup, dag.max_active_runs, dag.is_paused_upon_creation) == (False, 1, True)
    stage = dag.get_task("spark_stage_batch")
    assert (stage.retries, stage.retry_exponential_backoff) == (2, True)
    assert set(dag.params.keys()) == set(PIPELINE_PARAMS)


def test_dag_phases_follow_the_designed_order(dag) -> None:  # noqa: ANN001
    """One task per phase, in order, with a branch per mode."""
    for upstream, downstream in zip(EXPECTED_ORDER, EXPECTED_ORDER[1:]):
        if upstream == "choose_input":
            continue
        assert downstream in dag.get_task(upstream).downstream_task_ids, (upstream, downstream)
    assert dag.get_task("choose_input").downstream_task_ids == {
        "extract_batch", "register_fixture_batches", "select_reprocess_scope"}
    assert {"validate_raw_batch", "validate_fixture_batches", "select_reprocess_scope"} == \
        dag.get_task("spark_stage_batch").upstream_task_ids
    assert dag.get_task("record_run_metrics").is_teardown and dag.get_task("release_pipeline_lease").is_teardown
    assert dag.get_task("acquire_pipeline_lease").is_setup


def test_jobs_get_the_lease_owner_and_first_try_fault_points(dag) -> None:  # noqa: ANN001
    """Every job knows its run (lease); a fault point only reaches its jobs on try 1."""
    stage = dag.get_task("spark_stage_batch")
    assert stage.env["MEDICITAS_LEASE_OWNER"] == "{{ run_id }}"
    assert "ti.try_number == 1" in stage.bash_command and "startswith('stage.')" in stage.bash_command
    facts = dag.get_task("spark_build_facts").bash_command
    assert "--rebuild-months=" in facts and "--rebuild-batches=" in facts
    assert "--step swap" in dag.get_task("spark_publish").bash_command


@pytest.mark.parametrize("task_id", ["spark_stage_batch", "spark_build_dimensions"])
def test_jobs_that_open_the_run_record_the_mode_of_the_run(dag, task_id: str) -> None:  # noqa: ANN001
    """The first job to write a run's row in run_metrics records the DAG's mode: a reprocess has no new
    batches, so the mode cannot be derived from them (it was recorded as "none")."""
    assert "--mode {{ params.mode | shell }}" in dag.get_task(task_id).bash_command
