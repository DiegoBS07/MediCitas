"""The performance data set in the ``perf`` space (step 11.1; decision D10.4).

The first run of the experiment generates the seeded batches (``medicitas_analytics.generators.performance``)
and loads them with the normal pipeline: one DAG run ``{"mode": "fixture", "env": "perf"}``, i.e. the
same validation, staging, dimensions, facts and publication as any batch. A marker file records the
profile that was loaded; later runs with the same profile reuse it, so the data stays constant
across repetitions (E2-12), and a different profile is refused instead of being mixed in.
"""

from __future__ import annotations

import json
import logging
import shutil
import subprocess
import sys
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from benchmarks.airflow_api import AirflowClient
from medicitas_analytics.config import AnalyticsConfig
from medicitas_analytics.config.settings import ConfigurationError
from medicitas_analytics.generators.performance import PerformanceProfile

logger = logging.getLogger("benchmarks.dataset")

LOAD_TIMEOUT_SECONDS = 2 * 3600
IDLE_TIMEOUT_SECONDS = 1800
GENERATOR_TIMEOUT_SECONDS = 1800


def profile_fields(profile: PerformanceProfile) -> dict[str, Any]:
    fields = asdict(profile)
    fields["start"] = profile.start.isoformat()
    return fields


class PerfDataset:
    def __init__(self, config: AnalyticsConfig, airflow: AirflowClient | None = None) -> None:
        self._config = config
        self._airflow = airflow
        self._root = config.lake.space_root / "benchmarks"

    @property
    def marker_path(self) -> Path:
        return self._root / "dataset.json"

    def loaded(self) -> dict[str, Any] | None:
        return json.loads(self.marker_path.read_text("utf-8")) if self.marker_path.exists() else None

    def ensure(self, profile: PerformanceProfile) -> dict[str, Any]:
        """The marker of the loaded data set, generating and loading it first if the space is empty."""
        wanted = profile_fields(profile)
        marker = self.loaded()
        if marker is not None and marker["profile"] == wanted:
            logger.info("reusing the loaded performance data set (%s)", marker["dag_run_id"])
            return marker
        folder = self._config.lake.space_root / "generated" / (
            f"seed-{profile.seed}-appointments-{profile.appointments}-clinics-{profile.clinics}"
            f"-months-{profile.months}-batches-{profile.batches}")
        registered = self._registered_batches()
        if marker is None and registered and registered == self._published_batches_of(folder):
            # The load finished but the run stopped before writing the marker: adopt it.
            logger.info("adopting the published data set of %s", folder)
            return self._write_marker(wanted, folder, self._last_publication_run())
        if marker is not None or registered:
            raise ConfigurationError(
                f"the perf space already holds another data set ({marker['profile'] if marker else 'unknown'}); "
                f"rerun with that profile or empty the perf space first")
        self._generate(profile, folder)
        return self._write_marker(wanted, folder, self._load(folder))

    def _write_marker(self, profile: dict[str, Any], folder: Path, run_id: str) -> dict[str, Any]:
        marker = {"profile": profile, "fixture_path": str(folder), "dag_run_id": run_id,
                  "loaded_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        self._root.mkdir(parents=True, exist_ok=True)
        self.marker_path.write_text(json.dumps(marker, indent=2), "utf-8")
        return marker

    def _query_one(self, statement: sql.Composable, *params: Any) -> Any:
        with psycopg.connect(**self._config.control.connect_kwargs(autocommit=True, connect_timeout=10)) as connection:
            return connection.execute(statement, params).fetchone()[0]

    def _registered_batches(self) -> int:
        return int(self._query_one(sql.SQL("SELECT count(*) FROM {}").format(
            sql.Identifier(self._config.control_schema, "raw_batch"))))

    def _last_publication_run(self) -> str:
        """DAG run of the last completed publication of the space (the load being adopted)."""
        return str(self._query_one(sql.SQL(
            "SELECT dag_run_id FROM {} WHERE status = 'COMPLETED' ORDER BY finished_at DESC LIMIT 1")
            .format(sql.Identifier(self._config.control_schema, "publication"))))

    def _published_batches_of(self, folder: Path) -> int:
        """How many of the batches prepared in ``folder`` are applied and published (-1: no folder)."""
        if not folder.is_dir():
            return -1
        ids = sorted(entry.name for entry in folder.iterdir() if entry.is_dir() and not entry.name.startswith("_"))
        return int(self._query_one(sql.SQL("SELECT count(*) FROM {} WHERE status = 'PUBLISHED' AND batch_id = ANY(%s)")
                                   .format(sql.Identifier(self._config.control_schema, "warehouse_apply")), ids))

    @staticmethod
    def _generate(profile: PerformanceProfile, folder: Path) -> None:
        if folder.exists():  # leftover of an attempt that never registered anything (control is empty)
            shutil.rmtree(folder)
        command = [sys.executable, "-m", "medicitas_analytics.generators.performance", "--env", "perf",
                   "--seed", str(profile.seed), "--appointments", str(profile.appointments),
                   "--clinics", str(profile.clinics), "--months", str(profile.months),
                   "--batches", str(profile.batches), "--start", profile.start.isoformat(), "--output", str(folder)]
        logger.info("generating the performance data set in %s", folder)
        result = subprocess.run(command, capture_output=True, text=True, timeout=GENERATOR_TIMEOUT_SECONDS)
        if result.returncode != 0:
            raise RuntimeError(f"the generator failed with exit {result.returncode}: {result.stdout[-2000:]}")

    def _load(self, folder: Path) -> str:
        airflow = self._airflow or AirflowClient.from_environment()
        run_id = f"benchmark_perf_load_{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
        was_paused = airflow.is_paused()
        airflow.set_paused(False)  # manual runs only start while the DAG is unpaused
        try:
            airflow.trigger(run_id, {"mode": "fixture", "env": "perf", "fixture_path": str(folder)})
            logger.info("loading the data set with DAG run %s", run_id)
            state = airflow.wait(run_id, LOAD_TIMEOUT_SECONDS)
            # Unpausing also schedules the latest hourly interval (catchup=False still creates one
            # run): let it finish now, or it would stay open, inert, until the next unpause.
            airflow.wait_until_no_active_runs(IDLE_TIMEOUT_SECONDS)
        finally:
            airflow.set_paused(was_paused)
        if state != "success":
            raise RuntimeError(f"DAG run {run_id} ended {state}; see its task logs in Airflow")
        return run_id
