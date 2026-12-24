"""Version 1 API router aggregator."""

from fastapi import APIRouter

from app.api.v1 import health

v1_router = APIRouter()
v1_router.include_router(health.router)
