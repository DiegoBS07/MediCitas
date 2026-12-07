"""``medicitas_olap_pipeline``: the batch pipeline of the MediCitas analytics plane (Etapa 8; decisions
D06.1–D06.7, precision P1).

One parameterized DAG (D06.2), hourly (``0 * * * *``), paused on creation and without catch-up
(D06.7); one task per phase with the state in the control database and XCom only for identifiers
(D06.3); ``max_active_runs=1`` plus the pipeline lease (D06.4); retries with exponential backoff
over idempotent tasks (D06.5); ``run_metrics`` and structured logs per run (D06.6).

    recover_pending_publication → acquire_pipeline_lease → choose_input (mode)
      ├─ incremental/initial: extract_batch → validate_raw_batch
      ├─ fixture:             register_fixture_batches → validate_fixture_batches
      └─ reprocess:           select_reprocess_scope
    → spark_stage_batch → spark_build_dimensions → spark_build_facts → spark_validate_publication
    → lock_gate → spark_publish → refresh_thrift_metadata → unlock_gate
    → invalidate_superset_cache → gc_publications
    → record_run_metrics (teardown) → release_pipeline_lease (teardown)

Every job runs in its own process (``spark-submit`` or ``python -m``) through ``PipelineJobOperator``,
a ``BashOperator`` whose exit code decides retry or failure: 1 is retried (transient), 2 and 3
(configuration, data or state error) fail at once with ``AirflowFailException``. Each job verifies
the lease of this run (``MEDICITAS_LEASE_OWNER``). ``fault_point`` (test spaces only) is passed to
its jobs on the first attempt only, so a retry demonstrates the recovery of a transient failure.
The record and release tasks are teardowns: they run whatever happened and never hide a failure.
"""

from __future__ import annotations

import json
import logging
import shlex
import shutil
import subprocess
import sys
from datetime import timedelta

import pendulum
from airflow.sdk.exceptions import AirflowException, AirflowFailException
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, TriggerRule, dag, get_current_context, task

from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.infrastructure.control.lease import PipelineLease
from medicitas_analytics.jobs.orchestration import (
    DAG_ID,
    PIPELINE_PARAMS,
    ParameterError,
    PipelineParams,
    TaskFailure,
    job_command,
    months_between,
    task_failure,
)

logger = logging.getLogger(__name__)

ENV = "{{ params.env | shell }}"
RUN = "{{ run_id | shell }}"
# A fault point only for its own jobs and only on the first attempt (step 8.7).
FAULT = ("{%% if ti.try_number == 1 and params.fault_point and params.fault_point.startswith('%s.') %%}"
         "--fault-point={{ params.fault_point | shell }}{%% endif %%}")


def _logged_field(output: str, message: str, name: str) -> str | None:
    """A field of the JSON log line with ``message`` (the jobs log one JSON object per line)."""
    for line in reversed(output.splitlines()):
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict) and event.get("message") == message:
            return event.get(name)
    return None


class PipelineJobOperator(BashOperator):
    """Runs one pipeline job; exit code 1 → retried, 2/3 → failed without retries (step 8.4)."""

    def __init__(self, *, job: str, args: list[str], **kwargs) -> None:  # noqa: ANN003
        super().__init__(
            bash_command=job_command(job, args),
            env={"MEDICITAS_LEASE_OWNER": "{{ run_id }}", "ANALYTICS_ENV": "{{ params.env }}"},
            append_env=True,
            **kwargs,
        )

    def execute(self, context):  # noqa: ANN001, ANN201 - Airflow operator API
        result = self._run_inline_command(bash_path=shutil.which("bash") or "bash", env=self.get_env(context))
        failure = task_failure(result.exit_code)
        if failure is TaskFailure.FAIL:
            raise AirflowFailException(f"{self.task_id}: data, state or configuration error "
                                       f"(exit code {result.exit_code}); retrying cannot fix it")
        if failure is TaskFailure.RETRY:
            raise AirflowException(f"{self.task_id}: failed with exit code {result.exit_code}; it will be retried")
        return self.output_processor(result.output)


def _params() -> PipelineParams:
    try:
        return PipelineParams.parse(get_current_context()["params"])
    except ParameterError as error:
        raise AirflowFailException(f"invalid parameters: {error}") from None


def _lease(params: PipelineParams) -> PipelineLease:
    config = AnalyticsConfig.from_environment(space=params.env)
    return PipelineLease(config.control, config.control_schema)


@dag(
    dag_id=DAG_ID,
    description="MediCitas OLAP: extracción por lotes → PySpark → warehouse catalogado → publicación con compuerta",
    schedule="0 * * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["medicitas", "olap"],
    params={name: Param(**schema) for name, schema in PIPELINE_PARAMS.items()},
    user_defined_macros={"months_between": months_between},
    user_defined_filters={"shell": shlex.quote},
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=10),
        "execution_timeout": timedelta(hours=1),
    },
    doc_md=__doc__,
)
def medicitas_olap_pipeline() -> None:
    recover = PipelineJobOperator(task_id="recover_pending_publication", job="recover", args=["--env", ENV])

    @task(retries=3)
    def acquire_pipeline_lease() -> str:
        params = _params()
        run_id = get_current_context()["run_id"]
        if not _lease(params).acquire(run_id):
            raise AirflowException(f"the pipeline lease of {params.env} is held by another run")
        logger.info("pipeline lease acquired: %s", json.dumps({"run_id": run_id, "space": params.env}))
        return run_id

    @task.branch
    def choose_input() -> str:
        mode = _params().mode
        return {"incremental": "extract_batch", "initial": "extract_batch", "fixture": "register_fixture_batches",
                "reprocess": "select_reprocess_scope"}[mode]

    extract = PipelineJobOperator(
        task_id="extract_batch", job="extract",
        args=["--env", ENV, "--mode", "{{ params.mode | shell }}", FAULT % "extract"],
        output_processor=lambda output: _logged_field(output, "extraction finished", "batch_id"),
    )
    validate_raw = PipelineJobOperator(
        task_id="validate_raw_batch", job="validate_raw",
        args=["--env", ENV, "--batch-id", "{{ ti.xcom_pull(task_ids='extract_batch') | shell }}"])
    register = PipelineJobOperator(task_id="register_fixture_batches", job="register_fixtures",
                                   args=["--env", ENV, "--fixture-path", "{{ params.fixture_path | shell }}"])
    validate_fixtures = PipelineJobOperator(task_id="validate_fixture_batches", job="validate_raw",
                                            args=["--env", ENV, "--mode", "fixture", "--mode", "perf"])

    @task
    def select_reprocess_scope() -> dict[str, list[str]]:
        """Validates the reprocess scope (no extraction, precision P1); the builds read it from params."""
        params = _params()
        scope = {"months": list(params.rebuild_months), "batch_ids": list(params.batch_ids)}
        logger.info("reprocess scope: %s", json.dumps(scope))
        return scope

    stage = PipelineJobOperator(task_id="spark_stage_batch", job="stage_batch",
                                # --mode: the staging task opens the run's row in run_metrics; without it a
                                # reprocess (no new batches) would be recorded with mode "none".
                                args=["--env", ENV, "--run-id", RUN, "--dag-run-id", RUN,
                                      "--mode", "{{ params.mode | shell }}", FAULT % "stage"],
                                trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    dimensions = PipelineJobOperator(
        task_id="spark_build_dimensions", job="build_dimensions",
        args=["--env", ENV, "--run-id", RUN, "--dag-run-id", RUN, "--mode", "{{ params.mode | shell }}",
              "{% if params.mode == 'reprocess' %}--batch-ids=all{% endif %}"],
        output_processor=lambda output: _logged_field(output, "dimensions finished", "publication_id"))
    facts = PipelineJobOperator(
        task_id="spark_build_facts", job="build_facts",
        args=["--env", ENV, "--run-id", RUN, "--dag-run-id", RUN,
              "{% if params.mode == 'reprocess' and params.batch_ids %}"
              "--rebuild-batches={{ params.batch_ids | join(',') | shell }}"
              "{% elif params.mode == 'reprocess' %}"
              "--rebuild-months={{ months_between(params.period_from, params.period_to) | join(',') | shell }}"
              "{% endif %}"])
    validate_publication = PipelineJobOperator(task_id="spark_validate_publication", job="validate_publication",
                                               args=["--env", ENV], retries=0)
    lock = PipelineJobOperator(task_id="lock_gate", job="publish", args=["--env", ENV, "--step", "lock"])
    swap = PipelineJobOperator(task_id="spark_publish", job="publish",
                               args=["--env", ENV, "--step", "swap", FAULT % "publish"])
    refresh = PipelineJobOperator(task_id="refresh_thrift_metadata", job="publish",
                                  args=["--env", ENV, "--step", "refresh"])
    unlock = PipelineJobOperator(task_id="unlock_gate", job="publish",
                                 args=["--env", ENV, "--step", "unlock", FAULT % "publish"])
    invalidate = PipelineJobOperator(task_id="invalidate_superset_cache", job="invalidate_superset_cache",
                                     args=["--env", ENV])
    gc = PipelineJobOperator(task_id="gc_publications", job="gc_publications", args=["--env", ENV])

    @task(trigger_rule=TriggerRule.ALL_DONE, retries=2)
    def record_run_metrics() -> str:
        """Final status of the run in run_metrics (D06.6), with the tasks that failed."""
        context = get_current_context()
        ti, run_id = context["ti"], context["run_id"]
        states = ti.get_task_states(dag_id=DAG_ID, run_ids=[run_id]).get(run_id, {})
        failed = sorted(task_id for task_id, state in states.items()
                        if str(state).lower().split(".")[-1] in ("failed", "upstream_failed"))
        params = context["params"]
        result = subprocess.run(
            [sys.executable, "-m", "medicitas_analytics.jobs.record_run_metrics", "--env", params.get("env") or "main",
             "--run-id", run_id, "--dag-run-id", run_id, "--mode", params.get("mode") or "incremental",
             "--failed-tasks", ",".join(failed)],
            capture_output=True, text=True, timeout=300, check=False)
        logger.info(result.stdout + result.stderr)
        if result.returncode != 0:
            raise AirflowException(f"record_run_metrics exited with {result.returncode}")
        return "FAILED" if failed else "SUCCESS"

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def release_pipeline_lease() -> bool:
        context = get_current_context()
        env = context["params"].get("env") or "main"
        config = AnalyticsConfig.from_environment(space=env)
        released = PipelineLease(config.control, config.control_schema).release(context["run_id"])
        logger.info("pipeline lease released: %s", json.dumps({"run_id": context["run_id"], "released": released}))
        return released

    lease = acquire_pipeline_lease()
    branch = choose_input()
    scope = select_reprocess_scope()
    record = record_run_metrics()
    release = release_pipeline_lease()

    recover >> lease >> branch
    branch >> extract >> validate_raw >> stage
    branch >> register >> validate_fixtures >> stage
    branch >> scope >> stage
    stage >> dimensions >> facts >> validate_publication >> lock >> swap >> refresh >> unlock >> invalidate >> gc
    gc >> record >> release
    record.as_teardown(setups=lease)
    release.as_teardown(setups=lease)


medicitas_olap_pipeline()
