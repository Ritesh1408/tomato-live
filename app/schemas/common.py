"""Shared Pydantic v2 API response schemas."""

from pydantic import BaseModel, Field


class ErrorDetail(BaseModel):
    """Structured detail entry for validation or field-level errors."""

    field: str | None = None
    message: str
    type: str | None = None


class ErrorBody(BaseModel):
    """Consistent error envelope payload returned by all error handlers."""

    code: str
    message: str
    details: list[ErrorDetail] = Field(default_factory=list)
    request_id: str


class ErrorResponse(BaseModel):
    """Top-level JSON error response schema."""

    error: ErrorBody
