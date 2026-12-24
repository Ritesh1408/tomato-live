"""Pydantic v2 request and response schemas package."""

from app.schemas.common import ErrorBody, ErrorDetail, ErrorResponse
from app.schemas.health import DependencyHealth, LivenessResponse, ReadinessResponse

__all__ = [
    "DependencyHealth",
    "ErrorBody",
    "ErrorDetail",
    "ErrorResponse",
    "LivenessResponse",
    "ReadinessResponse",
]
