# Tomato Live — API Reference

All routes are live in OpenAPI at `GET /docs` (Swagger UI), `GET /redoc`, and `GET /openapi.json`.

## Authentication & Unified Error Envelope

- Protected endpoints require `Authorization: Bearer <HS256_JWT>`.
- Token claims validated strictly: `sub`, `role`, `iss`, `iat`, `exp`, `jti` (`leeway = 0`, algorithm pinned to `HS256`).
- Payment webhooks authenticate via `X-Signature: t=<unix_timestamp>,v1=<hex_hmac_sha256>` (no JWT).
- `POST /api/eval/actors` has no JWT requirement when enabled; disabled by default (`EVAL_ACTORS_ENABLED=false` → `404 EVAL_ACTORS_DISABLED`).

All errors share one JSON envelope with `X-Request-ID`:

```json
{
  "error": {
    "code": "INVALID_ORDER_TRANSITION",
    "message": "Illegal order status transition from 'PLACED' to 'READY'.",
    "details": [],
    "request_id": "a1b2c3d4e5f6..."
  }
}
```

## Endpoint Summary (Matches Live OpenAPI)

| Method | Path | Auth | Status Codes |
| --- | --- | --- | --- |
| `POST` | `/api/auth/register` | Public | `201`, `403`, `409`, `422`, `429` |
| `POST` | `/api/auth/login` | Public | `200`, `401`, `422`, `429` |
| `GET` | `/api/auth/me` | JWT (any role) | `200`, `401` |
| `POST` | `/api/eval/actors` | Flag `EVAL_ACTORS_ENABLED` | `200`, `404`, `422`, `429`, `503` |
| `POST` | `/api/orders` | JWT (`CUSTOMER`) + `Idempotency-Key` | `200`, `201`, `400`, `401`, `403`, `404`, `409`, `422`, `429` |
| `GET` | `/api/orders/{id}` | JWT (owner / restaurant / assigned rider / `ADMIN`) | `200`, `401`, `403`, `404`, `422` |
| `POST` | `/api/orders/{id}/status` | JWT (role + ownership + assignment) | `200`, `401`, `403`, `404`, `409`, `422`, `429` |
| `GET` | `/api/orders/{id}/track` | JWT (owning `CUSTOMER` / `ADMIN`) | `200` (SSE), `401`, `403`, `404`, `422`, `429`, `503` |
| `POST` | `/api/payments/webhook` | HMAC `X-Signature` | `200`, `400`, `401`, `404`, `409`, `413`, `422`, `429`, `503` |
| `PUT` | `/api/restaurants/{id}/location` | JWT (owning `RESTAURANT` / `ADMIN`) | `200`, `401`, `403`, `404`, `422` |
| `POST` | `/api/riders/{id}/location` | JWT (owning `RIDER` / `ADMIN`) | `200`, `401`, `403`, `404`, `422`, `429`, `503` |
| `GET` | `/api/riders/{id}/offers` | JWT (owning `RIDER` / `ADMIN`) | `200`, `401`, `403`, `422`, `429` |
| `POST` | `/api/riders/{id}/offers/{offerId}/accept` | JWT (owning `RIDER`) | `200`, `401`, `403`, `404`, `409`, `422`, `429` |
| `POST` | `/api/support/ask` | JWT (`CUSTOMER` / `ADMIN`) | `200`, `400`, `401`, `403`, `404`, `422`, `429`, `503` |
| `POST` | `/api/support/chat` | JWT (`CUSTOMER` / `ADMIN`) *(legacy alias)* | `200`, `400`, `401`, `403`, `404`, `422`, `429`, `503` |
| `GET` | `/health` | Public | `200` |
| `GET` | `/api/v1/health/live` | Public | `200` |
| `GET` | `/api/v1/health/ready` | Public | `200`, `503` |

## Distributed Rate Limiting (`HTTP 429`)

Enabled by default (`RATE_LIMIT_ENABLED=true`, `RATE_LIMIT_FAIL_MODE=open`, `RATE_LIMIT_TRUSTED_PROXY_COUNT=0`) via an atomic Redis 5.0+ Lua token bucket (`app/core/rate_limiter.py`).

- **Error response (`429 Too Many Requests`):** uses the standard `ErrorResponse` envelope with `error.code = "RATE_LIMITED"` and `message = "Rate limit exceeded. Retry after <n> seconds."`.
- **Fail-closed error (`503`):** when `RATE_LIMIT_FAIL_MODE=closed` and Redis is unavailable/unconfigured, returns `error.code = "RATE_LIMITER_UNAVAILABLE"`.
- **Response headers** (emitted when Redis evaluated the request; omitted when disabled or degraded under `fail_mode=open`):
  - `X-RateLimit-Limit` — bucket burst capacity
  - `X-RateLimit-Remaining` — remaining whole tokens after this request
  - `X-RateLimit-Reset` — Unix epoch seconds when the bucket refills completely
  - `Retry-After` — integer seconds (`>= 1`, included on `429` responses only)
- **Key isolation:** subjects are SHA-256-hashed (`24` hex chars) under `{prefix}:rl:{policy}:{digest}`. Authenticated limits run *after* JWT/role/self-ownership checks and key on `user:{id}`. Unauthenticated IP limits ignore `X-Forwarded-For` unless `RATE_LIMIT_TRUSTED_PROXY_COUNT > 0`.

| Endpoint | Policy | Subject | Default RPM | Default Burst |
| --- | --- | --- | --- | --- |
| `POST /api/auth/register` | `auth_register` | `ip:<client_ip>` | `30` | `15` |
| `POST /api/auth/login` | `auth_login_ip` | `ip:<client_ip>` | `60` | `20` |
| `POST /api/auth/login` | `auth_login_email` | `email:<normalized>` | `10` | `5` |
| `POST /api/eval/actors` | `eval_actors` | `ip:<client_ip>` | `15` | `10` |
| `POST /api/orders` | `orders_create` | `user:<id>` | `60` | `30` |
| `POST /api/orders/{id}/status` | `orders_status` | `user:<id>` | `1800` | `400` |
| `GET /api/orders/{id}/track` | `order_track` | `user:<id>` | `30` | `15` |
| `POST /api/payments/webhook` *(valid HMAC)* | `payment_webhook` | `ip:<client_ip>` | `1800` | `400` |
| `POST /api/payments/webhook` *(bad/missing/dup sig)* | `payment_webhook_invalid` | `ip:<client_ip>` | `60` | `20` |
| `POST /api/riders/{id}/location` | `rider_location` | `user:<id>` | `60` | `30` |
| `GET /api/riders/{id}/offers` | `rider_offers_list` | `user:<id>` | `180` | `60` |
| `POST /api/riders/{id}/offers/{offerId}/accept` | `rider_offer_accept` | `user:<id>` | `120` | `30` |
| `POST /api/support/ask`, `/api/support/chat` | `support` | `user:<id>` | `30` | `10` |

`GET /api/auth/me`, `GET /api/orders/{id}`, `PUT /api/restaurants/{id}/location`, and health endpoints do not currently enforce a rate-limit dependency. On `POST /api/auth/login`, headers reflect the `auth_login_email` evaluation (the `auth_login_ip` check runs first). On `POST /api/payments/webhook`, valid-signature and invalid-signature traffic use isolated buckets, and signature verification runs before acquiring a DB session.

---

## Key Endpoint Contracts

### `POST /api/eval/actors`
Request (upper bounds: `riders <= 500`, `restaurants <= 100`, `customers <= 1000`, `rider_capacity 1..20`, `extra="forbid"`):
```json
{
  "riders": 100,
  "restaurants": 1,
  "customers": 200,
  "near": { "lat": 17.4, "lng": 78.5 },
  "rider_capacity": 2
}
```
Response (`200`):
```json
{
  "riders": [{ "id": "uuid", "token": "eyJ...", "capacity": 2 }],
  "restaurants": [{ "id": "uuid", "token": "eyJ..." }],
  "customers": [{ "id": "uuid", "token": "eyJ..." }]
}
```
- Repeated calls are **not idempotent** (each invocation creates a fresh actor batch).
- Pre-flight Redis `PING` prevents DB writes when Redis is down; post-commit Redis failures trigger scoped compensating cleanup of that invocation's Redis entries and PostgreSQL users/profiles.

### `POST /api/orders`
Required header: `Idempotency-Key: <printable ASCII, 1..128 chars>` (unique per customer). `customer_id` is never accepted in the body.
```json
{
  "restaurant_id": "uuid",
  "total": "499.00",
  "currency": "INR",
  "delivery_address": "100 Jubilee Hills",
  "delivery_latitude": "17.430000",
  "delivery_longitude": "78.410000"
}
```
- `201 Created`: new unpaid order in `PLACED` state.
- `200 OK` + header `Idempotency-Replayed: true`: identical replay.
- `409 Conflict` (`IDEMPOTENCY_KEY_REUSED`): key reused with different payload.
- Order response always includes `id`, `status`, and `total` (exact persisted `NUMERIC(12,2)`), plus `customer_id`, `restaurant_id`, `currency`, `payment_status`, delivery fields, `idempotency_key`, `assigned_rider_id`, `assigned_at`, cancellation metadata, `created_at`, `updated_at`.

### `POST /api/orders/{id}/status`
Request: `{ "status": "ACCEPTED", "reason": "optional cancellation reason" }`.
- Transitions: `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`.
- `PAYMENT_REQUIRED` (`409`) blocks accepting an unpaid order.
- Cancellation windows: `CUSTOMER` only in `PLACED`; `RESTAURANT` in `PLACED`/`ACCEPTED`/`READY`; `ADMIN` in any non-terminal state.
- Returns `OrderResponse` (`id`, `status`, `total`, ...).

### `POST /api/payments/webhook`
Required header: `X-Signature: t=<unix_timestamp>,v1=<hex_hmac_sha256>`.
```python
message = f"{timestamp}.".encode("utf-8") + raw_request_body
sig = hmac.new(secret.encode("utf-8"), message, hashlib.sha256).hexdigest()
```
Body (`<= 64 KiB`, exact raw bytes verified before DB access; `Decimal` JSON parsing rejects booleans, `NaN`/`Infinity`, and duplicate keys):
```json
{
  "id": "evt_payment_123",
  "type": "payment.succeeded",
  "data": { "order_id": "uuid", "amount": 499.00 }
}
```
Response (`200`): `status` is `"processed"`, `"duplicate"`, or `"ignored"` (unsupported event types or already-paid orders). Does **not** auto-transition `PLACED → ACCEPTED`.

### `PUT /api/restaurants/{id}/location`
Request: `{ "lat": "17.385000", "lng": "78.486000", "address": "Optional address" }`.
Atomically upserts pickup coordinates used as the dispatch search origin and requeues eligible `READY` paid unassigned orders stuck in `MISSING_RESTAURANT_LOCATION`.

### `POST /api/riders/{id}/location`
Request: `{ "lat": 17.385, "lng": 78.486, "accuracy": 5.0 }` (`accuracy` optional).
Updates Redis GEO (`lng, lat`), server UTC `last_seen`, and metadata hash atomically. Returns `503` if Redis is unreachable (never false success).

### `GET /api/riders/{id}/offers?limit=100&offset=0`
Query params: `limit` (`1..200`, default `100`), `offset` (`>= 0`, default `0`).
Exact response shape (`200`, no customer PII or internal fields):
```json
{
  "offers": [
    { "offer_id": "uuid", "order_id": "uuid" }
  ]
}
```

### `POST /api/riders/{id}/offers/{offerId}/accept`
No body required. Response (`200`):
```json
{
  "offer_id": "uuid",
  "order_id": "uuid",
  "rider_id": "uuid",
  "offer_status": "ACCEPTED",
  "order_status": "READY",
  "assigned_rider_id": "uuid",
  "assigned_at": "2026-12-24T12:00:00Z"
}
```
Returns `409` for `OFFER_EXPIRED`, non-pending offer, `RIDER_UNAVAILABLE`, `RIDER_AT_CAPACITY`, `ORDER_ALREADY_ASSIGNED`, `ORDER_NOT_ELIGIBLE`, or `BATCH_INCOMPATIBLE` (when `ROUTE_BATCHING_ENABLED=true` and route revalidation fails under locks).

### `GET /api/orders/{id}/track` (SSE)
- Content-Type: `text/event-stream`.
- Supports `Last-Event-ID: <ms>-<seq>` replay from bounded Redis Streams (resyncs with fresh `snapshot` if cursor was trimmed/expired).
- Event names: `snapshot`, `order.status_updated`, `rider.assigned`, `rider.location_updated`, `rider.location_stale`, `order.completed`, `order.cancelled`, `heartbeat`.
- `TrackingEventPayload` includes optional `stops_ahead: int | null` (populated when active `route_stops` exist and the rider location is fresh; cleared to `null` on stale/terminal events). Sibling order IDs, addresses, coordinates, and route IDs are never included.
- `eta_basis` is always `"haversine_straight_line"` (straight-line distance estimate, not road routing). Returns `404` for nonexistent or non-owned customer orders; `403` for `RIDER`/`RESTAURANT`. Rate-limit headers (`X-RateLimit-*`) are attached to the streaming response headers when evaluated.

### `POST /api/support/ask` *(legacy alias: `POST /api/support/chat`)*
Request (`extra="forbid"`, never accepts `customer_id`):
```json
{ "message": "Where is my order <uuid> and why is it late?", "conversation_id": null }
```
Response (`200`):
```json
{
  "conversation_id": "uuid",
  "answer": "...",
  "sources": [{ "tool": "get_order_tracking", "description": "..." }],
  "escalation_required": false,
  "classification": "LOCATION_UNAVAILABLE",
  "provider": "mock",
  "model": "deterministic-mock-v1",
  "is_mock": true,
  "provider_degraded": false
}
```
Delay classifications: `PAYMENT_PENDING`, `RESTAURANT_PREPARATION_DELAY`, `NO_RIDER_AVAILABLE`, `RIDER_ASSIGNMENT_DELAY`, `LOCATION_UNAVAILABLE`, `RIDER_NOT_MOVING`, `DELIVERY_DELAY`, `UNKNOWN`.
