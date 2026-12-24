"""Tests for liveness and readiness health-check endpoints."""

from fastapi import FastAPI
from httpx import AsyncClient
import pytest

from app.services import health_service as health_service_module


@pytest.mark.parametrize("path", ["/health", "/api/v1/health/live"])
async def test_liveness_endpoints_return_ok(async_client: AsyncClient, path: str) -> None:
    """Verify root and versioned liveness endpoints return HTTP 200 without external I/O."""
    response = await async_client.get(path)
    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "service": "Tomato Live",
        "version": "0.1.0",
        "environment": "test",
    }
    assert "X-Request-ID" in response.headers


async def test_readiness_returns_503_when_unconfigured(async_client: AsyncClient) -> None:
    """Report unconfigured dependencies with HTTP 503 when DB and Redis are unset."""
    response = await async_client.get("/api/v1/health/ready")
    assert response.status_code == 503
    body = response.json()
    assert body["status"] == "degraded"
    assert body["checks"]["database"]["status"] == "unconfigured"
    assert body["checks"]["redis"]["status"] == "unconfigured"


async def test_readiness_returns_200_when_dependencies_are_up(
    app: FastAPI,
    async_client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Return HTTP 200 when both PostgreSQL and Redis probes succeed."""
    app.state.db_engine = object()
    app.state.redis_client = object()

    async def fake_ping(_resource: object, _timeout: float) -> None:
        return None

    monkeypatch.setattr(health_service_module, "ping_database", fake_ping)
    monkeypatch.setattr(health_service_module, "ping_redis", fake_ping)

    response = await async_client.get("/api/v1/health/ready")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["checks"]["database"]["status"] == "up"
    assert body["checks"]["redis"]["status"] == "up"
    assert body["checks"]["database"]["latency_ms"] is not None
    assert body["checks"]["redis"]["latency_ms"] is not None


async def test_readiness_returns_503_and_sanitizes_probe_errors(
    app: FastAPI,
    async_client: AsyncClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Return HTTP 503 without leaking exception text or credentials on probe failure."""
    app.state.db_engine = object()
    app.state.redis_client = object()

    async def failing_db_ping(_engine: object, _timeout: float) -> None:
        raise RuntimeError("password=do-not-leak")

    async def timed_out_redis_ping(_client: object, _timeout: float) -> None:
        raise TimeoutError("timed out")

    monkeypatch.setattr(health_service_module, "ping_database", failing_db_ping)
    monkeypatch.setattr(health_service_module, "ping_redis", timed_out_redis_ping)

    response = await async_client.get("/api/v1/health/ready")
    assert response.status_code == 503
    assert "do-not-leak" not in response.text
    body = response.json()
    assert body["status"] == "degraded"
    assert body["checks"]["database"]["status"] == "down"
    assert body["checks"]["database"]["error"] == "Dependency check failed."
    assert body["checks"]["redis"]["status"] == "down"
    assert body["checks"]["redis"]["error"] == "Connection timed out."
