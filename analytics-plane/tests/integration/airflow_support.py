"""Airflow REST API client of the integration and acceptance tests (step 8.7; Etapa 10).

Logs in with the administrator of ``.env`` (``AIRFLOW_ADMIN_USERNAME``/``PASSWORD``) through
``/auth/token`` and triggers and follows runs of the pipeline DAG with ``/api/v2``.
"""

from __future__ import annotations

import os
import time
from typing import Any

import requests

from medicitas_analytics.jobs.orchestration import DAG_ID

RUN_TIMEOUT_SECONDS = 1500
FINISHED = {"success", "failed"}


class Airflow:
    def __init__(self) -> None:
        self.base = os.environ["AIRFLOW_API_URL"]
        token = requests.post(f"{self.base}/auth/token", json={
            "username": os.environ["AIRFLOW_ADMIN_USERNAME"], "password": os.environ["AIRFLOW_ADMIN_PASSWORD"]},
            timeout=30)
        token.raise_for_status()
        self.session = requests.Session()
        self.session.headers["Authorization"] = f"Bearer {token.json()['access_token']}"

    def call(self, method: str, path: str, **kwargs: Any) -> Any:
        response = self.session.request(method, f"{self.base}/api/v2{path}", timeout=60, **kwargs)
        assert response.status_code < 300, (response.status_code, response.text[:2000])
        return response.json() if response.content else None

    def is_paused(self) -> bool:
        return self.call("GET", f"/dags/{DAG_ID}")["is_paused"]

    def set_paused(self, paused: bool) -> None:
        self.call("PATCH", f"/dags/{DAG_ID}", json={"is_paused": paused})

    def trigger(self, run_id: str, conf: dict[str, Any]) -> None:
        self.call("POST", f"/dags/{DAG_ID}/dagRuns", json={"dag_run_id": run_id, "logical_date": None, "conf": conf})

    def run(self, run_id: str) -> dict[str, Any]:
        return self.call("GET", f"/dags/{DAG_ID}/dagRuns/{run_id}")

    def wait(self, run_id: str) -> dict[str, Any]:
        deadline = time.monotonic() + RUN_TIMEOUT_SECONDS
        while time.monotonic() < deadline:
            run = self.run(run_id)
            if run["state"] in FINISHED:
                return run
            time.sleep(10)
        raise AssertionError(f"DAG run {run_id} did not finish in {RUN_TIMEOUT_SECONDS} s")

    def tasks(self, run_id: str) -> dict[str, dict[str, Any]]:
        items = self.call("GET", f"/dags/{DAG_ID}/dagRuns/{run_id}/taskInstances", params={"limit": 100})
        return {item["task_id"]: item for item in items["task_instances"]}
