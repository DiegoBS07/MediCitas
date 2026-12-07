"""Minimal client of the Airflow REST API v2 for the experiment: trigger and follow the pipeline DAG.

Uses the administrator of ``.env`` (``AIRFLOW_API_URL``, ``AIRFLOW_ADMIN_USERNAME``/``PASSWORD``),
which only the ``analytics-tests`` container receives.
"""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Callable
from typing import Any

import requests

from medicitas_analytics.jobs.orchestration import DAG_ID

logger = logging.getLogger("benchmarks.airflow")

FINISHED_STATES = frozenset({"success", "failed"})
ACTIVE_STATES = ("queued", "running")


class AirflowError(RuntimeError):
    pass


class AirflowClient:
    def __init__(self, base_url: str, username: str, password: str, timeout: float = 60) -> None:
        self._base = base_url.rstrip("/")
        self._timeout = timeout
        token = requests.post(f"{self._base}/auth/token", json={"username": username, "password": password},
                              timeout=timeout)
        if token.status_code >= 300:
            raise AirflowError(f"Airflow login failed with HTTP {token.status_code}")
        self._session = requests.Session()
        self._session.headers["Authorization"] = f"Bearer {token.json()['access_token']}"

    @classmethod
    def from_environment(cls) -> AirflowClient:
        try:
            return cls(os.environ["AIRFLOW_API_URL"], os.environ["AIRFLOW_ADMIN_USERNAME"],
                       os.environ["AIRFLOW_ADMIN_PASSWORD"])
        except KeyError as missing:
            raise AirflowError(f"{missing.args[0]} is not set (run inside the analytics-tests container)") from None

    def _call(self, method: str, path: str, **kwargs: Any) -> Any:
        response = self._session.request(method, f"{self._base}/api/v2{path}", timeout=self._timeout, **kwargs)
        if response.status_code >= 300:
            raise AirflowError(f"{method} {path} -> HTTP {response.status_code}: {response.text[:500]}")
        return response.json() if response.content else None

    def is_paused(self) -> bool:
        return bool(self._call("GET", f"/dags/{DAG_ID}")["is_paused"])

    def set_paused(self, paused: bool) -> None:
        self._call("PATCH", f"/dags/{DAG_ID}", json={"is_paused": paused})

    def trigger(self, run_id: str, conf: dict[str, Any]) -> None:
        self._call("POST", f"/dags/{DAG_ID}/dagRuns", json={"dag_run_id": run_id, "logical_date": None, "conf": conf})

    def run_state(self, run_id: str) -> str:
        return str(self._call("GET", f"/dags/{DAG_ID}/dagRuns/{run_id}")["state"])

    def active_runs(self) -> list[str]:
        runs = self._call("GET", f"/dags/{DAG_ID}/dagRuns", params=[("state", s) for s in ACTIVE_STATES])
        return [run["dag_run_id"] for run in runs["dag_runs"]]

    def working_tasks(self) -> list[str]:
        """Task instances that are executing (or handed to the executor). A paused DAG's open runs
        start no task, so they put no load on the machine."""
        items = self._call("GET", f"/dags/{DAG_ID}/dagRuns/~/taskInstances",
                           params=[("state", "running"), ("state", "queued"), ("limit", "100")])
        return [f"{item['dag_run_id']}.{item['task_id']}" for item in items["task_instances"]]

    def wait(self, run_id: str, timeout_seconds: float, poll_seconds: float = 15) -> str:
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            state = self.run_state(run_id)
            if state in FINISHED_STATES:
                return state
            time.sleep(poll_seconds)
        raise AirflowError(f"DAG run {run_id} did not finish in {timeout_seconds:.0f} s")

    def wait_until_no_active_runs(self, timeout_seconds: float, poll_seconds: float = 15) -> None:
        """Waits until no run of the DAG is queued or running (only meaningful while unpaused)."""
        self._wait_for(self.active_runs, "active DAG runs", timeout_seconds, poll_seconds)

    def wait_until_no_working_tasks(self, timeout_seconds: float, poll_seconds: float = 15) -> None:
        """Waits until no task of the DAG is executing (measurements need a quiet machine)."""
        self._wait_for(self.working_tasks, "working tasks", timeout_seconds, poll_seconds)

    @staticmethod
    def _wait_for(pending: Callable[[], list[str]], what: str, timeout_seconds: float, poll_seconds: float) -> None:
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            items = pending()
            if not items:
                return
            logger.info("waiting for %s: %s", what, ", ".join(items))
            time.sleep(poll_seconds)
        raise AirflowError(f"still {what} after {timeout_seconds:.0f} s")
