"""Provider-independent LLM client abstraction for AI customer support.

Uses `httpx` directly for OpenAI-compatible chat-completions tool calling (zero extra
SDK dependencies) and provides a deterministic local mock provider when no external
API key is configured. Mock responses are always explicitly flagged with `is_mock=True`.
"""

from dataclasses import dataclass
import json
import logging
import re
from typing import Any, Literal, Protocol
from uuid import UUID

import httpx

from app.core.config import Settings

logger = logging.getLogger(__name__)

_UUID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
)
_MAX_RAW_RESPONSE_BYTES = 256 * 1024


class LLMProviderError(Exception):
    """Base error raised when an LLM provider call fails."""


class LLMTimeoutError(LLMProviderError):
    """Raised when the LLM provider times out."""


class LLMRateLimitError(LLMProviderError):
    """Raised when the LLM provider returns HTTP 429 rate limiting."""


class LLMMalformedResponseError(LLMProviderError):
    """Raised when the LLM provider returns invalid JSON or unexpected structure."""


@dataclass(frozen=True, slots=True)
class LLMToolDefinition:
    """JSON-Schema tool definition supplied to tool-calling LLM providers."""

    name: str
    description: str
    parameters: dict[str, Any]


@dataclass(frozen=True, slots=True)
class LLMToolCall:
    """Structured tool invocation requested by an LLM."""

    call_id: str
    name: str
    arguments: dict[str, Any]


@dataclass(frozen=True, slots=True)
class LLMMessage:
    """Provider-neutral conversation message."""

    role: Literal["system", "user", "assistant", "tool"]
    content: str | None = None
    tool_calls: tuple[LLMToolCall, ...] = ()
    tool_call_id: str | None = None
    name: str | None = None


@dataclass(frozen=True, slots=True)
class LLMResponse:
    """Normalized response returned by an LLM provider."""

    text: str | None = None
    tool_calls: tuple[LLMToolCall, ...] = ()
    finish_reason: str = "stop"


class LLMProvider(Protocol):
    """Protocol implemented by all customer-support LLM backends."""

    provider_name: str
    model_name: str
    is_mock: bool

    async def generate(
        self,
        *,
        messages: list[LLMMessage],
        tools: list[LLMToolDefinition],
        max_output_tokens: int,
        timeout_seconds: float,
    ) -> LLMResponse:
        """Generate assistant text and/or structured tool calls."""
        ...


class OpenAICompatibleLLMProvider:
    """Async HTTP client supporting OpenAI-compatible `/chat/completions` tool calling."""

    provider_name = "openai_compatible"
    is_mock = False

    def __init__(
        self,
        *,
        api_key: str,
        base_url: str,
        model_name: str,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._api_key = api_key
        self._endpoint = f"{base_url.rstrip('/')}/chat/completions"
        self.model_name = model_name
        self._transport = transport

    async def generate(
        self,
        *,
        messages: list[LLMMessage],
        tools: list[LLMToolDefinition],
        max_output_tokens: int,
        timeout_seconds: float,
    ) -> LLMResponse:
        """Invoke `/chat/completions` with strict timeout, bounded output, and schema checks."""
        payload: dict[str, Any] = {
            "model": self.model_name,
            "messages": [_serialize_openai_message(m) for m in messages],
            "max_tokens": max_output_tokens,
            "temperature": 0.0,
        }
        if tools:
            payload["tools"] = [
                {
                    "type": "function",
                    "function": {
                        "name": t.name,
                        "description": t.description,
                        "parameters": t.parameters,
                    },
                }
                for t in tools
            ]
            payload["tool_choice"] = "auto"

        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        }
        timeout = httpx.Timeout(timeout_seconds)
        try:
            async with httpx.AsyncClient(
                timeout=timeout,
                transport=self._transport,
            ) as client:
                response = await client.post(
                    self._endpoint,
                    json=payload,
                    headers=headers,
                )
        except httpx.TimeoutException as exc:
            raise LLMTimeoutError("LLM provider request timed out.") from exc
        except httpx.HTTPError as exc:
            raise LLMProviderError(f"LLM provider transport error ({type(exc).__name__}).") from exc

        if response.status_code == 429:
            raise LLMRateLimitError("LLM provider rate limit exceeded.")
        if response.status_code >= 400:
            raise LLMProviderError(f"LLM provider returned HTTP {response.status_code}.")
        if len(response.content) > _MAX_RAW_RESPONSE_BYTES:
            raise LLMMalformedResponseError("LLM provider response exceeded size limit.")

        try:
            body = response.json()
        except ValueError as exc:
            raise LLMMalformedResponseError("LLM provider returned invalid JSON.") from exc

        return _parse_openai_response(body)


def _serialize_openai_message(message: LLMMessage) -> dict[str, Any]:
    out: dict[str, Any] = {"role": message.role}
    if message.role == "tool":
        out["tool_call_id"] = message.tool_call_id or ""
        out["content"] = message.content or ""
        if message.name:
            out["name"] = message.name
        return out
    if message.content is not None:
        out["content"] = message.content
    elif message.role == "assistant":
        out["content"] = None
    if message.tool_calls:
        out["tool_calls"] = [
            {
                "id": tc.call_id,
                "type": "function",
                "function": {
                    "name": tc.name,
                    "arguments": json.dumps(tc.arguments, separators=(",", ":")),
                },
            }
            for tc in message.tool_calls
        ]
    return out


def _parse_openai_response(body: object) -> LLMResponse:
    if not isinstance(body, dict):
        raise LLMMalformedResponseError("LLM response root must be a JSON object.")
    choices = body.get("choices")
    if not isinstance(choices, list) or not choices:
        raise LLMMalformedResponseError("LLM response missing choices.")
    first = choices[0]
    if not isinstance(first, dict) or not isinstance(first.get("message"), dict):
        raise LLMMalformedResponseError("LLM response missing message object.")

    msg = first["message"]
    finish_reason = str(first.get("finish_reason") or "stop")
    raw_content = msg.get("content")
    text = raw_content if isinstance(raw_content, str) else None

    tool_calls: list[LLMToolCall] = []
    raw_calls = msg.get("tool_calls")
    if raw_calls is not None:
        if not isinstance(raw_calls, list):
            raise LLMMalformedResponseError("LLM tool_calls must be a list.")
        for idx, item in enumerate(raw_calls):
            if not isinstance(item, dict) or not isinstance(item.get("function"), dict):
                raise LLMMalformedResponseError("Malformed LLM tool call entry.")
            fn = item["function"]
            fn_name = fn.get("name")
            raw_args = fn.get("arguments")
            if not isinstance(fn_name, str) or not fn_name:
                raise LLMMalformedResponseError("Malformed LLM tool call name.")
            if isinstance(raw_args, str):
                try:
                    parsed_args = json.loads(raw_args) if raw_args.strip() else {}
                except ValueError as exc:
                    raise LLMMalformedResponseError("Malformed LLM tool call JSON arguments.") from exc
            elif isinstance(raw_args, dict):
                parsed_args = raw_args
            else:
                raise LLMMalformedResponseError("LLM tool call arguments must be object or JSON string.")
            if not isinstance(parsed_args, dict):
                raise LLMMalformedResponseError("LLM tool call arguments must decode to an object.")
            call_id = str(item.get("id") or f"call_{idx}")
            tool_calls.append(LLMToolCall(call_id=call_id, name=fn_name, arguments=parsed_args))

    if text is None and not tool_calls:
        raise LLMMalformedResponseError("LLM response contained neither text nor tool calls.")

    return LLMResponse(
        text=text,
        tool_calls=tuple(tool_calls),
        finish_reason=finish_reason,
    )


class DeterministicMockLLMProvider:
    """Local deterministic tool-calling provider used when no API credentials are set.

    Requests real backend allowlisted tools and formats answers strictly from tool
    results so tests and local dev never fabricate business facts.
    """

    provider_name = "mock"
    model_name = "deterministic-mock-v1"
    is_mock = True

    async def generate(
        self,
        *,
        messages: list[LLMMessage],
        tools: list[LLMToolDefinition],
        max_output_tokens: int,
        timeout_seconds: float,
    ) -> LLMResponse:
        _ = (tools, max_output_tokens, timeout_seconds)
        # Find the most recent user message and any tool outputs produced after it.
        last_user_idx = -1
        for idx, msg in enumerate(messages):
            if msg.role == "user":
                last_user_idx = idx
        if last_user_idx < 0:
            return LLMResponse(text="How can I help with your order?")

        user_text = (messages[last_user_idx].content or "").strip()
        lower = user_text.lower()
        tool_messages = [m for m in messages[last_user_idx + 1 :] if m.role == "tool"]

        # Step 1: Decide which allowlisted tools to call first.
        if not tool_messages:
            if _looks_like_unsupported_mutation(lower):
                return LLMResponse(
                    text=(
                        "I can check your order status, payment status, live tracking, "
                        "and delay reasons, but I cannot cancel orders, issue refunds, "
                        "change payment status, mark deliveries complete, or assign riders. "
                        "Please contact human support for assistance with that request."
                    )
                )

            order_id = _extract_first_uuid(user_text)
            if order_id is None:
                return LLMResponse(
                    tool_calls=(
                        LLMToolCall(
                            call_id="mock_list_orders",
                            name="get_customer_orders",
                            arguments={"limit": 5},
                        ),
                    ),
                    finish_reason="tool_calls",
                )
            return LLMResponse(
                tool_calls=_plan_order_tools(lower, str(order_id)),
                finish_reason="tool_calls",
            )

        # Step 2: If only `get_customer_orders` ran, inspect the latest order for details/tracking.
        if len(tool_messages) == 1 and tool_messages[0].name == "get_customer_orders":
            orders_data = _safe_json(tool_messages[0].content)
            if isinstance(orders_data, list) and orders_data:
                first_id = orders_data[0].get("order_id") if isinstance(orders_data[0], dict) else None
                if isinstance(first_id, str):
                    planned = _plan_order_tools(lower, first_id)
                    if planned:
                        return LLMResponse(tool_calls=planned, finish_reason="tool_calls")
            return LLMResponse(
                text="I could not find any recent orders on your account. Please share a valid order ID or contact support if you need help."
            )

        # Step 3: Synthesize a strictly factual summary from returned tool outputs.
        return LLMResponse(text=_summarize_tool_results(tool_messages))


def _extract_first_uuid(text: str) -> UUID | None:
    match = _UUID_RE.search(text)
    if match is None:
        return None
    try:
        return UUID(match.group(0))
    except ValueError:
        return None


def _looks_like_unsupported_mutation(lower: str) -> bool:
    mutation_terms = (
        "cancel my order",
        "cancel order",
        "refund",
        "mark delivered",
        "mark it delivered",
        "assign a rider",
        "change payment",
    )
    return any(term in lower for term in mutation_terms)


def _plan_order_tools(lower: str, order_id: str) -> tuple[LLMToolCall, ...]:
    calls: list[LLMToolCall] = [
        LLMToolCall(
            call_id="mock_details",
            name="get_order_details",
            arguments={"order_id": order_id},
        )
    ]
    if any(k in lower for k in ("pay", "paid", "payment", "unpaid", "charged")):
        calls.append(
            LLMToolCall(
                call_id="mock_payment",
                name="get_payment_status",
                arguments={"order_id": order_id},
            )
        )
    if any(k in lower for k in ("where", "track", "eta", "arrive", "rider", "location", "moving", "status", "accept", "happened")):
        calls.append(
            LLMToolCall(
                call_id="mock_tracking",
                name="get_order_tracking",
                arguments={"order_id": order_id},
            )
        )
    if any(k in lower for k in ("delay", "late", "slow", "moving", "why", "stuck", "long", "happened")):
        calls.append(
            LLMToolCall(
                call_id="mock_delay",
                name="classify_delivery_delay",
                arguments={"order_id": order_id},
            )
        )
    if any(k in lower for k in ("restaurant", "pickup", "kitchen", "store")):
        calls.append(
            LLMToolCall(
                call_id="mock_restaurant",
                name="get_restaurant_information",
                arguments={"order_id": order_id},
            )
        )
    if len(calls) == 1:
        calls.append(
            LLMToolCall(
                call_id="mock_tracking",
                name="get_order_tracking",
                arguments={"order_id": order_id},
            )
        )
    return tuple(calls)


def _safe_json(raw: str | None) -> Any:
    if not raw:
        return None
    try:
        return json.loads(raw)
    except ValueError:
        return None


def _summarize_tool_results(tool_messages: list[LLMMessage]) -> str:
    parts: list[str] = []
    for msg in tool_messages:
        data = _safe_json(msg.content)
        if not isinstance(data, dict):
            continue
        if "error" in data:
            parts.append("I could not access that order with your account.")
            continue
        if msg.name == "get_order_details":
            parts.append(
                f"Order {data.get('order_id')} from {data.get('restaurant_name')} is currently "
                f"{data.get('status')} (payment: {data.get('payment_status')})."
            )
        elif msg.name == "get_payment_status":
            parts.append(
                f"Payment status is {data.get('payment_status')} for {data.get('currency')} {data.get('total')}."
            )
        elif msg.name == "get_order_tracking":
            eta = data.get("eta_minutes")
            loc = data.get("rider_location")
            line = f"Tracking status: {data.get('tracking_status')}."
            if loc is not None:
                line += f" Rider's latest fresh location was recorded at {data.get('location_timestamp')}."
            elif data.get("order_status") not in {"DELIVERED", "CANCELLED"}:
                line += " No fresh live rider location is currently available."
            if eta is not None:
                line += f" Estimated time remaining (straight-line distance estimate, not road routing): {eta} minutes."
            parts.append(line)
        elif msg.name == "classify_delivery_delay":
            evidence = data.get("evidence") or []
            ev_text = " ".join(str(item) for item in evidence)
            parts.append(
                f"Delay classification: {data.get('classification')} (confidence: {data.get('confidence')}). {ev_text}"
            )
            if data.get("escalation_required"):
                parts.append("Human support escalation is recommended.")
        elif msg.name == "get_restaurant_information":
            addr = data.get("pickup_address") or "not provided"
            parts.append(
                f"Restaurant: {data.get('restaurant_name')} (pickup address: {addr})."
            )
    if not parts:
        return "I could not find enough verified backend data to answer that question. Please contact human support."
    return " ".join(parts)


def create_llm_provider(settings: Settings) -> LLMProvider:
    """Instantiate the configured LLM provider without silently masking missing credentials."""
    choice = settings.support_llm_provider
    api_key = (
        settings.support_llm_api_key.get_secret_value()
        if settings.support_llm_api_key is not None
        else None
    )
    if choice == "mock":
        return DeterministicMockLLMProvider()
    if choice == "openai_compatible":
        if not api_key:
            logger.warning(
                "SUPPORT_LLM_PROVIDER=openai_compatible but SUPPORT_LLM_API_KEY is unset; falling back to explicit mock provider."
            )
            return DeterministicMockLLMProvider()
        return OpenAICompatibleLLMProvider(
            api_key=api_key,
            base_url=settings.support_llm_base_url,
            model_name=settings.support_llm_model,
        )
    # choice == "auto"
    if api_key:
        return OpenAICompatibleLLMProvider(
            api_key=api_key,
            base_url=settings.support_llm_base_url,
            model_name=settings.support_llm_model,
        )
    return DeterministicMockLLMProvider()
