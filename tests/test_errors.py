"""Tests for the unified API error response contract and request correlation IDs."""

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import BaseModel

from app.api.errors import ConflictError


class _SamplePayload(BaseModel):
    count: int


async def test_not_found_uses_standard_error_envelope(async_client: AsyncClient) -> None:
    """Verify 404 errors return the unified JSON error structure and X-Request-ID."""
    response = await async_client.get("/api/v1/does-not-exist")
    assert response.status_code == 404
    body = response.json()
    assert "X-Request-ID" in response.headers
    assert body == {
        "error": {
            "code": "NOT_FOUND",
            "message": "Not Found",
            "details": [],
            "request_id": response.headers["X-Request-ID"],
        }
    }


async def test_request_id_propagation_and_sanitization(async_client: AsyncClient) -> None:
    """Preserve valid incoming X-Request-ID headers and replace unsafe values."""
    valid_response = await async_client.get(
        "/health",
        headers={"X-Request-ID": "req-123_abc.45"},
    )
    assert valid_response.headers["X-Request-ID"] == "req-123_abc.45"

    invalid_response = await async_client.get(
        "/health",
        headers={"X-Request-ID": "bad id with spaces\r\n"},
    )
    generated_id = invalid_response.headers["X-Request-ID"]
    assert generated_id != "bad id with spaces"
    assert len(generated_id) == 32


async def test_app_error_validation_error_and_unhandled_500(app: FastAPI) -> None:
    """Verify custom AppError, 422 validation errors, and safe 500 error responses."""

    @app.get("/_test/conflict")
    async def raise_conflict() -> None:
        raise ConflictError(message="Order already assigned.", code="ORDER_CONFLICT")

    @app.post("/_test/validate")
    async def validate_payload(payload: _SamplePayload) -> dict[str, int]:
        return {"count": payload.count}

    @app.get("/_test/crash")
    async def crash() -> None:
        raise RuntimeError("sensitive internal detail")

    transport = ASGITransport(app=app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        conflict_res = await client.get("/_test/conflict")
        assert conflict_res.status_code == 409
        assert conflict_res.json()["error"]["code"] == "ORDER_CONFLICT"
        assert conflict_res.json()["error"]["message"] == "Order already assigned."

        validation_res = await client.post("/_test/validate", json={"count": "invalid"})
        assert validation_res.status_code == 422
        validation_error = validation_res.json()["error"]
        assert validation_error["code"] == "VALIDATION_ERROR"
        assert validation_error["details"]
        assert validation_error["details"][0]["field"] == "body.count"

        crash_res = await client.get("/_test/crash", headers={"X-Request-ID": "err-req-1"})
        assert crash_res.status_code == 500
        assert crash_res.headers["X-Request-ID"] == "err-req-1"
        crash_error = crash_res.json()["error"]
        assert crash_error == {
            "code": "INTERNAL_ERROR",
            "message": "An unexpected internal error occurred.",
            "details": [],
            "request_id": "err-req-1",
        }
        assert "sensitive internal detail" not in crash_res.text
