"""Pydantic v2 schemas for liveness and readiness health checks."""

from typing import Literal

from pydantic import BaseModel

DependencyStatus = Literal["up", "down", "unconfigured"]
ServiceStatus = Literal["ok", "degraded"]


class DependencyHealth(BaseModel):
    """Connectivity status for a single backing dependency."""

    status: DependencyStatus
    latency_ms: float | None = None
    error: str | None = None


class LivenessResponse(BaseModel):
    """Response schema for process liveness checks."""

    status: Literal["ok"]
    service: str
    version: str
    environment: str


class ReadinessResponse(BaseModel):
    """Response schema for dependency readiness checks."""

    status: ServiceStatus
    service: str
    version: str
    environment: str
    checks: dict[str, DependencyHealth]
