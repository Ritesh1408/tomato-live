"""Root API router mounting top-level probes and versioned API routers."""

from typing import Annotated

from fastapi import APIRouter, Depends

from app.api import auth, eval as eval_api, orders, payments, restaurants, riders, support
from app.api.deps import get_health_service
from app.api.v1.router import v1_router
from app.schemas.health import LivenessResponse
from app.services.health_service import HealthService


def build_api_router(api_v1_prefix: str) -> APIRouter:
    """Create the root API router with health, auth, order, and versioned routers."""
    root_router = APIRouter()

    @root_router.get(
        "/health",
        response_model=LivenessResponse,
        tags=["Health"],
        summary="Top-level service health",
        description="Lightweight liveness endpoint confirming the API server is responding.",
    )
    async def root_health_check(
        health_service: Annotated[HealthService, Depends(get_health_service)],
    ) -> LivenessResponse:
        """Delegate top-level health check to the shared HealthService."""
        return health_service.get_liveness()

    root_router.include_router(auth.router)
    root_router.include_router(eval_api.router)
    root_router.include_router(orders.router)
    root_router.include_router(payments.router)
    root_router.include_router(restaurants.router)
    root_router.include_router(riders.router)
    root_router.include_router(support.router)
    root_router.include_router(v1_router, prefix=api_v1_prefix)
    return root_router
