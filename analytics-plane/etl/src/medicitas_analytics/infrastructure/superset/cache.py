"""Invalidation of Superset's data cache after a publication (step 8.5; decision D08.4).

Developers' decision (Etapa 0): ``POST /api/v1/cachekey/invalidate`` does not work in Superset 5.0.0,
so every exposed dataset is updated with ``PUT /api/v1/dataset/{id}`` (its description names the
publication now visible). That changes the dataset's ``changed_on``, which is part of the cache key
of its charts: the next query is computed again and the old entries become unreachable (they expire
with the cache timeout). It runs with the pipeline service account (``SUPERSET_PIPELINE_USERNAME``,
``can_write on Dataset`` only; provisioned in Etapa 9).

Before Etapa 9 Superset has neither the account nor the datasets: the invalidation reports
``account_not_provisioned`` or ``no_datasets`` and the task still succeeds (step 8.5). A failure of
Superset itself (5xx, timeout) is raised, so the task is retried.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any

import requests

from medicitas_analytics.config.settings import ConfigurationError

logger = logging.getLogger(__name__)

SUPERSET_CONNECTION_VARIABLE = "AIRFLOW_CONN_SUPERSET_API"
EXPOSED_DATASETS: tuple[str, ...] = ("v_appointment_analytics", "v_load_status", "v_pipeline_operations")
TIMEOUT_SECONDS = 30


class InvalidationStatus(str, Enum):
    INVALIDATED = "invalidated"
    NO_DATASETS = "no_datasets"
    ACCOUNT_NOT_PROVISIONED = "account_not_provisioned"


@dataclass(frozen=True)
class SupersetEndpoint:
    base_url: str
    username: str
    password: str

    @classmethod
    def from_airflow_json(cls, raw: str) -> SupersetEndpoint:
        try:
            connection = json.loads(raw)
            scheme = connection.get("schema") or "http"
            return cls(f"{scheme}://{connection['host']}:{int(connection['port'])}", connection["login"],
                       connection["password"])
        except (ValueError, KeyError, TypeError) as error:
            raise ConfigurationError(f"invalid Superset connection JSON: {error}") from None

    def __repr__(self) -> str:
        return f"SupersetEndpoint({self.username}@{self.base_url})"


@dataclass(frozen=True)
class InvalidationResult:
    status: InvalidationStatus
    datasets: tuple[str, ...] = ()


class SupersetCacheInvalidator:
    def __init__(self, endpoint: SupersetEndpoint, schema: str, datasets: Sequence[str] = EXPOSED_DATASETS,
                 session: requests.Session | None = None) -> None:
        self._endpoint = endpoint
        self._schema = schema
        self._datasets = tuple(datasets)
        self._session = session or requests.Session()

    def _url(self, path: str) -> str:
        return f"{self._endpoint.base_url}{path}"

    def _request(self, method: str, path: str, **kwargs: Any) -> requests.Response:
        response = self._session.request(method, self._url(path), timeout=TIMEOUT_SECONDS, **kwargs)
        if response.status_code >= 500:
            response.raise_for_status()
        return response

    def invalidate(self, publication_id: str) -> InvalidationResult:
        login = self._request("POST", "/api/v1/security/login", json={
            "username": self._endpoint.username, "password": self._endpoint.password, "provider": "db",
            "refresh": False})
        if login.status_code in (401, 403):
            logger.warning("Superset pipeline account not provisioned yet (Etapa 9): nothing to invalidate",
                           extra={"fields": {"username": self._endpoint.username}})
            return InvalidationResult(InvalidationStatus.ACCOUNT_NOT_PROVISIONED)
        login.raise_for_status()
        self._session.headers["Authorization"] = f"Bearer {login.json()['access_token']}"
        csrf = self._request("GET", "/api/v1/security/csrf_token/")
        csrf.raise_for_status()
        self._session.headers.update({"X-CSRFToken": csrf.json()["result"], "Referer": self._endpoint.base_url})

        listing = self._request("GET", "/api/v1/dataset/", params={"q": "(page_size:100)"})
        listing.raise_for_status()
        targets = [(item["id"], item["table_name"]) for item in listing.json().get("result", [])
                   if item.get("table_name") in self._datasets and item.get("schema") == self._schema]
        if not targets:
            logger.info("Superset has no exposed datasets yet: nothing to invalidate",
                        extra={"fields": {"schema": self._schema}})
            return InvalidationResult(InvalidationStatus.NO_DATASETS)
        for dataset_id, name in targets:
            update = self._request("PUT", f"/api/v1/dataset/{dataset_id}",
                                   json={"description": f"Datos de la publicación {publication_id}"})
            update.raise_for_status()
            logger.info("Superset dataset cache invalidated", extra={"fields": {
                "dataset": name, "dataset_id": dataset_id, "publication_id": publication_id}})
        return InvalidationResult(InvalidationStatus.INVALIDATED, tuple(name for _, name in targets))
