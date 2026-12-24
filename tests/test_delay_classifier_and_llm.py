"""Unit tests for deterministic delay classification, LLM provider client, and output sanitizer."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
from uuid import uuid4

import httpx
import pytest

from app.core.config import Settings
from app.integrations.llm_provider import (
    DeterministicMockLLMProvider,
    LLMMalformedResponseError,
    LLMMessage,
    LLMRateLimitError,
    LLMTimeoutError,
    OpenAICompatibleLLMProvider,
    create_llm_provider,
)
from app.models.dispatch import DispatchJob, DispatchJobStatus
from app.models.order import Order, OrderStatus, PaymentStatus
from app.repositories.rider_location_repository import StoredRiderLocation
from app.schemas.support import DelayClassification
from app.services.delay_classifier import (
    DelayClassifier,
    DelayClassifierConfig,
    LocationSample,
)
from app.services.support_service import sanitize_assistant_answer


def _make_order(
    *,
    status: OrderStatus,
    payment_status: PaymentStatus = PaymentStatus.PAID,
    created_at: datetime,
    updated_at: datetime | None = None,
    assigned_rider_id=None,
) -> Order:
    return Order(
        id=uuid4(),
        customer_id=uuid4(),
        restaurant_id=uuid4(),
        assigned_rider_id=assigned_rider_id,
        assigned_at=updated_at if assigned_rider_id else None,
        status=status,
        payment_status=payment_status,
        total=Decimal("250.00"),
        currency="INR",
        delivery_address="12 Test St",
        delivery_latitude=Decimal("17.420000"),
        delivery_longitude=Decimal("78.520000"),
        idempotency_key="dc-key",
        request_fingerprint="a" * 64,
        created_at=created_at,
        updated_at=updated_at or created_at,
    )


def _make_job(
    order: Order,
    *,
    status: DispatchJobStatus,
    attempt_count: int = 1,
    created_at: datetime,
    last_error: str | None = None,
) -> DispatchJob:
    return DispatchJob(
        id=uuid4(),
        order_id=order.id,
        status=status,
        attempt_count=attempt_count,
        max_attempts=5,
        next_run_at=created_at,
        last_error=last_error,
        created_at=created_at,
        updated_at=created_at,
    )


def _make_rider_snapshot(rider_id, *, lat: float, lng: float, ts: datetime) -> StoredRiderLocation:
    return StoredRiderLocation(
        rider_id=rider_id,
        lat=lat,
        lng=lng,
        last_seen_epoch=ts.timestamp(),
        recorded_at_iso=ts.isoformat(),
        is_available_cached=True,
        capacity_cached=2,
        accuracy=5.0,
    )


def test_delay_classifier_covers_all_classifications() -> None:
    """Verify deterministic classification and evidence for every supported delay cause."""
    now = datetime(2026, 12, 24, 12, 0, 0, tzinfo=timezone.utc)
    clf = DelayClassifier(
        DelayClassifierConfig(
            acceptance_threshold_seconds=300,
            prep_threshold_seconds=900,
            assignment_threshold_seconds=180,
            freshness_seconds=60,
            stationary_window_seconds=180,
            stationary_distance_meters=50.0,
            eta_grace_minutes=10.0,
        )
    )
    rider_id = uuid4()

    # 1. PAYMENT_PENDING (UNPAID and FAILED).
    unpaid = _make_order(status=OrderStatus.PLACED, payment_status=PaymentStatus.UNPAID, created_at=now - timedelta(minutes=10))
    r_unpaid = clf.classify(order=unpaid, dispatch_job=None, rider_snapshot=None, location_samples=[], picked_up_at=None, current_eta_minutes=None, now=now)
    assert r_unpaid.classification == DelayClassification.PAYMENT_PENDING
    assert r_unpaid.escalation_required is False

    failed = _make_order(status=OrderStatus.PLACED, payment_status=PaymentStatus.FAILED, created_at=now - timedelta(minutes=10))
    r_failed = clf.classify(order=failed, dispatch_job=None, rider_snapshot=None, location_samples=[], picked_up_at=None, current_eta_minutes=None, now=now)
    assert r_failed.classification == DelayClassification.PAYMENT_PENDING
    assert r_failed.escalation_required is True

    # 2. RESTAURANT_PREPARATION_DELAY (PLACED > 300s and ACCEPTED > 900s).
    placed_old = _make_order(status=OrderStatus.PLACED, created_at=now - timedelta(seconds=400))
    r_placed = clf.classify(order=placed_old, dispatch_job=None, rider_snapshot=None, location_samples=[], picked_up_at=None, current_eta_minutes=None, now=now)
    assert r_placed.classification == DelayClassification.RESTAURANT_PREPARATION_DELAY
    assert r_placed.escalation_required is True

    accepted_old = _make_order(status=OrderStatus.ACCEPTED, created_at=now - timedelta(minutes=20), updated_at=now - timedelta(seconds=1000))
    r_acc = clf.classify(order=accepted_old, dispatch_job=None, rider_snapshot=None, location_samples=[], picked_up_at=None, current_eta_minutes=None, now=now)
    assert r_acc.classification == DelayClassification.RESTAURANT_PREPARATION_DELAY

    # 3. NO_RIDER_AVAILABLE.
    ready_no_rider = _make_order(status=OrderStatus.READY, created_at=now - timedelta(minutes=15))
    j_none = _make_job(ready_no_rider, status=DispatchJobStatus.NO_RIDER_AVAILABLE, attempt_count=5, created_at=now - timedelta(minutes=5), last_error="NO_ELIGIBLE_RIDERS")
    r_none = clf.classify(order=ready_no_rider, dispatch_job=j_none, rider_snapshot=None, location_samples=[], picked_up_at=None, current_eta_minutes=None, now=now)
    assert r_none.classification == DelayClassification.NO_RIDER_AVAILABLE
    assert r_none.escalation_required is True

    # 4. RIDER_ASSIGNMENT_DELAY (wait exceeded and missing restaurant coords).
    j_wait = _make_job(ready_no_rider, status=DispatchJobStatus.AWAITING_OFFER, attempt_count=2, created_at=now - timedelta(seconds=240))
    r_assign = clf.classify(order=ready_no_rider, dispatch_job=j_wait, rider_snapshot=None, location_samples=[], picked_up_at=None, current_eta_minutes=None, now=now)
    assert r_assign.classification == DelayClassification.RIDER_ASSIGNMENT_DELAY

    j_missing_loc = _make_job(ready_no_rider, status=DispatchJobStatus.MISSING_RESTAURANT_LOCATION, attempt_count=0, created_at=now - timedelta(seconds=10), last_error="RESTAURANT_LOCATION_MISSING")
    r_mloc = clf.classify(order=ready_no_rider, dispatch_job=j_missing_loc, rider_snapshot=None, location_samples=[], picked_up_at=None, current_eta_minutes=None, now=now)
    assert r_mloc.classification == DelayClassification.RIDER_ASSIGNMENT_DELAY
    assert "MISSING_RESTAURANT_LOCATION" in r_mloc.evidence[0]

    # 5. LOCATION_UNAVAILABLE (missing & stale).
    assigned = _make_order(status=OrderStatus.READY, created_at=now - timedelta(minutes=15), updated_at=now - timedelta(minutes=2), assigned_rider_id=rider_id)
    assert clf.classify(order=assigned, dispatch_job=None, rider_snapshot=None, location_samples=[], picked_up_at=None, current_eta_minutes=None, now=now).classification == DelayClassification.LOCATION_UNAVAILABLE

    stale_snap = _make_rider_snapshot(rider_id, lat=17.39, lng=78.49, ts=now - timedelta(seconds=90))
    assert clf.classify(order=assigned, dispatch_job=None, rider_snapshot=stale_snap, location_samples=[], picked_up_at=None, current_eta_minutes=None, now=now).classification == DelayClassification.LOCATION_UNAVAILABLE

    # 6. RIDER_NOT_MOVING (stationary <50m across >=180s) vs moving rider.
    fresh_snap = _make_rider_snapshot(rider_id, lat=17.3901, lng=78.4901, ts=now - timedelta(seconds=10))
    stationary_samples = [
        LocationSample(lat=17.3900, lng=78.4900, timestamp=now - timedelta(seconds=240)),
        LocationSample(lat=17.39005, lng=78.49005, timestamp=now - timedelta(seconds=120)),
        LocationSample(lat=17.3901, lng=78.4901, timestamp=now - timedelta(seconds=10)),
    ]
    r_stat = clf.classify(order=assigned, dispatch_job=None, rider_snapshot=fresh_snap, location_samples=stationary_samples, picked_up_at=None, current_eta_minutes=10.0, now=now)
    assert r_stat.classification == DelayClassification.RIDER_NOT_MOVING
    assert r_stat.escalation_required is True

    moving_samples = [
        LocationSample(lat=17.3850, lng=78.4850, timestamp=now - timedelta(seconds=240)),
        LocationSample(lat=17.3901, lng=78.4901, timestamp=now - timedelta(seconds=10)),
    ]
    assert clf.classify(order=assigned, dispatch_job=None, rider_snapshot=fresh_snap, location_samples=moving_samples, picked_up_at=None, current_eta_minutes=10.0, now=now).classification == DelayClassification.UNKNOWN

    # 7. DELIVERY_DELAY (PICKED_UP elapsed > ETA + grace).
    picked = _make_order(status=OrderStatus.PICKED_UP, created_at=now - timedelta(minutes=50), updated_at=now - timedelta(minutes=30), assigned_rider_id=rider_id)
    r_del = clf.classify(order=picked, dispatch_job=None, rider_snapshot=fresh_snap, location_samples=moving_samples, picked_up_at=now - timedelta(minutes=30), current_eta_minutes=12.0, now=now)
    assert r_del.classification == DelayClassification.DELIVERY_DELAY
    assert r_del.escalation_required is True

    # 8. UNKNOWN for fresh order and terminal orders.
    fresh_placed = _make_order(status=OrderStatus.PLACED, created_at=now - timedelta(seconds=30))
    assert clf.classify(order=fresh_placed, dispatch_job=None, rider_snapshot=None, location_samples=[], picked_up_at=None, current_eta_minutes=None, now=now).classification == DelayClassification.UNKNOWN
    for term in (OrderStatus.DELIVERED, OrderStatus.CANCELLED):
        t_ord = _make_order(status=term, created_at=now - timedelta(minutes=60))
        t_res = clf.classify(order=t_ord, dispatch_job=None, rider_snapshot=None, location_samples=[], picked_up_at=None, current_eta_minutes=None, now=now)
        assert t_res.classification == DelayClassification.UNKNOWN
        assert t_res.escalation_required is False


async def test_openai_compatible_provider_success_and_error_modes() -> None:
    """Verify tool-call parsing, timeout, 429 rate limit, and malformed responses via MockTransport."""

    def _tool_response(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "finish_reason": "tool_calls",
                        "message": {
                            "content": None,
                            "tool_calls": [
                                {
                                    "id": "call_1",
                                    "type": "function",
                                    "function": {
                                        "name": "get_customer_orders",
                                        "arguments": json.dumps({"limit": 3}),
                                    },
                                }
                            ],
                        },
                    }
                ]
            },
        )

    ok_provider = OpenAICompatibleLLMProvider(
        api_key="sk-test-placeholder-value",
        base_url="https://llm.example.test/v1",
        model_name="test-model",
        transport=httpx.MockTransport(_tool_response),
    )
    res = await ok_provider.generate(
        messages=[LLMMessage(role="user", content="Where is my order?")],
        tools=[],
        max_output_tokens=256,
        timeout_seconds=2.0,
    )
    assert len(res.tool_calls) == 1
    assert res.tool_calls[0].name == "get_customer_orders"
    assert res.tool_calls[0].arguments == {"limit": 3}

    # Timeout
    def _timeout(_req: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out")

    with pytest.raises(LLMTimeoutError):
        await OpenAICompatibleLLMProvider(
            api_key="sk-test", base_url="https://llm.example.test/v1", model_name="m",
            transport=httpx.MockTransport(_timeout),
        ).generate(messages=[LLMMessage(role="user", content="hi")], tools=[], max_output_tokens=64, timeout_seconds=1.0)

    # HTTP 429
    with pytest.raises(LLMRateLimitError):
        await OpenAICompatibleLLMProvider(
            api_key="sk-test", base_url="https://llm.example.test/v1", model_name="m",
            transport=httpx.MockTransport(lambda _r: httpx.Response(429, json={"error": "rate"})),
        ).generate(messages=[LLMMessage(role="user", content="hi")], tools=[], max_output_tokens=64, timeout_seconds=1.0)

    # Malformed JSON / bad tool args
    for bad_resp in (
        httpx.Response(200, content=b"not-json"),
        httpx.Response(200, json={"choices": []}),
        httpx.Response(200, json={"choices": [{"message": {"tool_calls": [{"function": {"name": "x", "arguments": "{bad"}}]}}]}),
    ):
        with pytest.raises(LLMMalformedResponseError):
            await OpenAICompatibleLLMProvider(
                api_key="sk-test", base_url="https://llm.example.test/v1", model_name="m",
                transport=httpx.MockTransport(lambda _r, br=bad_resp: br),
            ).generate(messages=[LLMMessage(role="user", content="hi")], tools=[], max_output_tokens=64, timeout_seconds=1.0)

    # Factory behavior with/without credentials.
    no_key = Settings(_env_file=None, app_env="test", support_llm_provider="auto")
    p_mock = create_llm_provider(no_key)
    assert isinstance(p_mock, DeterministicMockLLMProvider) and p_mock.is_mock is True

    with_key = Settings(
        _env_file=None,
        app_env="test",
        support_llm_provider="auto",
        support_llm_api_key="sk-configured-placeholder",
    )
    p_real = create_llm_provider(with_key)
    assert isinstance(p_real, OpenAICompatibleLLMProvider) and p_real.is_mock is False


def test_sanitize_assistant_answer_blocks_secrets_and_mutation_claims() -> None:
    """Output validator strips leaked secrets, blocks unsupported claims, and bounds length."""
    secret_out, esc1 = sanitize_assistant_answer(
        raw_text="Token is eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjMifQ.abc and whsec_live_secret_123",
        max_chars=500,
    )
    assert esc1 is True
    assert "eyJhbGci" not in secret_out
    assert "whsec_" not in secret_out
    assert "[REDACTED]" in secret_out

    mut_out, esc2 = sanitize_assistant_answer(
        raw_text="I have cancelled your order and your refund has been issued.",
        max_chars=500,
    )
    assert esc2 is True
    assert "No action has been taken" in mut_out

    trunc_out, _ = sanitize_assistant_answer(raw_text="a" * 300, max_chars=100)
    assert len(trunc_out) == 100 and trunc_out.endswith("...")

    empty_out, esc3 = sanitize_assistant_answer(raw_text="   ", max_chars=100)
    assert esc3 is True and "human support" in empty_out.lower()
