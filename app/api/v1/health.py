"""Thin HTTP routes for liveness and readiness health checks."""

from typing import Annotated

from fastapi import APIRouter, Depends, status
from fastapi.responses import JSONResponse

from app.api.deps import get_health_service
from app.schemas.health import LivenessResponse, ReadinessResponse
from app.services.health_service import HealthService

router = APIRouter(prefix="/health", tags=["Health"])


@router.get(
    "/live",
    response_model=LivenessResponse,
    summary="Liveness probe",
    description="Returns 200 when the API process is alive without checking external dependencies.",
)
async def liveness_check(
    health_service: Annotated[HealthService, Depends(get_health_service)],
) -> LivenessResponse:
    """Return process liveness metadata."""
    return health_service.get_liveness()


@router.get(
    "/ready",
    response_model=ReadinessResponse,
    responses={
        status.HTTP_503_SERVICE_UNAVAILABLE: {
            "model": ReadinessResponse,
            "description": "One or more required backing dependencies are unavailable.",
        }
    },
    summary="Readiness probe",
    description="Concurrently probes PostgreSQL and Redis and returns 503 if any check fails.",
)
async def readiness_check(
    health_service: Annotated[HealthService, Depends(get_health_service)],
) -> ReadinessResponse | JSONResponse:
    """Return dependency readiness status with HTTP 200 (ready) or 503 (degraded)."""
    result, is_ready = await health_service.check_readiness()
    if not is_ready:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content=result.model_dump(),
        )
    return result
