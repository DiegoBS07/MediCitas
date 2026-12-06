"""Superset cache invalidation after a publication (step 8.5; decision D08.4 and the developers'
decision of Etapa 0: PUT on each exposed dataset)."""

from __future__ import annotations

from typing import Any

import pytest

from medicitas_analytics.infrastructure.superset import InvalidationStatus, SupersetCacheInvalidator, SupersetEndpoint

pytestmark = pytest.mark.e2("E2-9")

ENDPOINT = SupersetEndpoint("http://superset:8088", "svc_pipeline", "pw")


class Response:
    def __init__(self, status: int, body: Any = None) -> None:
        self.status_code, self._body = status, body

    def json(self) -> Any:
        return self._body

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeSession:
    def __init__(self, login: int = 200, datasets: list[dict] | None = None) -> None:
        self.headers: dict[str, str] = {}
        self.calls: list[tuple[str, str, Any]] = []
        self._login, self._datasets = login, datasets or []

    def request(self, method: str, url: str, timeout: int, **kwargs: Any) -> Response:
        path = url.removeprefix(ENDPOINT.base_url)
        self.calls.append((method, path, kwargs.get("json")))
        if path == "/api/v1/security/login":
            return Response(self._login, {"access_token": "token"})
        if path == "/api/v1/security/csrf_token/":
            return Response(200, {"result": "csrf"})
        if path == "/api/v1/dataset/":
            return Response(200, {"result": self._datasets})
        return Response(200, {})


def test_every_exposed_dataset_of_the_warehouse_is_updated() -> None:
    session = FakeSession(datasets=[
        {"id": 1, "table_name": "v_appointment_analytics", "schema": "medicitas_dw"},
        {"id": 2, "table_name": "v_load_status", "schema": "medicitas_dw"},
        {"id": 3, "table_name": "v_appointment_analytics", "schema": "medicitas_dw_test"},
        {"id": 4, "table_name": "fact_appointment", "schema": "medicitas_dw"},
    ])

    result = SupersetCacheInvalidator(ENDPOINT, "medicitas_dw", session=session).invalidate("pub-1")

    assert result.status is InvalidationStatus.INVALIDATED
    assert result.datasets == ("v_appointment_analytics", "v_load_status")
    puts = [(path, body["description"]) for method, path, body in session.calls if method == "PUT"]
    assert [path for path, _ in puts] == ["/api/v1/dataset/1", "/api/v1/dataset/2"]
    # The publication and the instant: every invalidation really changes the dataset (changed_on).
    assert all(text.startswith("Datos de la publicación pub-1 (caché invalidada ") for _, text in puts)
    assert session.headers["Authorization"] == "Bearer token" and session.headers["X-CSRFToken"] == "csrf"


def test_without_exposed_datasets_there_is_nothing_to_invalidate() -> None:
    assert SupersetCacheInvalidator(ENDPOINT, "medicitas_dw", session=FakeSession()) \
        .invalidate("pub-1").status is InvalidationStatus.NO_DATASETS


def test_a_rejected_pipeline_account_is_an_error() -> None:
    """Since Etapa 9 the account is provisioned on every start: a 401 is a misconfiguration, raised so
    the task is retried and then fails visibly instead of silently skipping the invalidation."""
    with pytest.raises(RuntimeError, match="rejected the pipeline account"):
        SupersetCacheInvalidator(ENDPOINT, "medicitas_dw", session=FakeSession(login=401)).invalidate("pub-1")


def test_a_superset_failure_is_raised_so_the_task_is_retried() -> None:
    with pytest.raises(RuntimeError, match="HTTP 503"):
        SupersetCacheInvalidator(ENDPOINT, "medicitas_dw", session=FakeSession(login=503)).invalidate("pub-1")
