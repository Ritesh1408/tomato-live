# Tomato Live — Architecture

![Tomato Live Backend Architecture](architecture.svg)

## Design Principles

1. **Layered separation:** Thin FastAPI routers (`app/api/`) delegate strictly to domain services (`app/services/`), which coordinate persistence repositories (`app/repositories/`), SQLAlchemy 2.x ORM models (`app/models/`), and external integrations (`app/integrations/`).
2. **PostgreSQL is authoritative:** Order lifecycle state, payment settlement, rider availability preference, rider capacity, dispatch jobs, and offer records all live in PostgreSQL with database-level `CHECK`, `UNIQUE`, and partial unique constraints.
3. **Redis accelerates ephemeral and real-time work:** High-frequency rider GPS coordinates (`GEO`), freshness timestamps (`ZSET`), dispatch notifications (`Streams`), live order tracking replay/fan-out (`Streams` + `Pub/Sub`), and bounded AI support conversation history live in Redis — all using Redis 5.0+-compatible commands.
4. **Zero synchronous dispatch in HTTP requests:** Transitioning a paid order to `READY` commits a durable `dispatch_jobs` outbox row atomically with the order status update. The API performs a best-effort Redis Stream fast-path publish, while the separate `DispatchWorker` guarantees eventual processing even if Redis is temporarily unreachable.
5. **Single global lock order:** Every lock-acquiring code path follows `orders` → `rider_profiles` → `dispatch_jobs` → `rider_offers` (and `restaurant_profiles` → `orders.id ASC` → `dispatch_jobs` when requeuing after pickup-coordinate updates), preventing deadlocks.

## Module Layout

| Directory | Responsibility |
| --- | --- |
| `app/main.py` | FastAPI app factory, lifespan (DB pool, Redis client, `OrderTrackingHub`, optional embedded worker), `RequestContextMiddleware` (`X-Request-ID`), CORS guardrails |
| `app/api/` | Thin routers: `auth.py`, `orders.py`, `payments.py`, `restaurants.py`, `riders.py`, `support.py`, `eval.py`, `router.py`, `v1/health.py`, `deps.py`, `errors.py` |
| `app/core/` | `config.py` (Pydantic v2 `BaseSettings`), `database.py`, `redis.py`, `security.py` (Argon2id + HS256 JWT), `webhook_signature.py` (HMAC-SHA256), `logging.py` |
| `app/models/` | SQLAlchemy 2.x typed ORM models: `User`, `RiderProfile`, `RestaurantProfile`, `Order`, `PaymentWebhookEvent`, `DispatchJob`, `RiderOffer` |
| `app/schemas/` | Pydantic v2 request/response contracts (including strict `extra="forbid"` schemas for evaluator, support, and tool arguments) |
| `app/repositories/` | PostgreSQL repositories and Redis repositories (`RiderLocationRepository`, `DispatchQueue`, `TrackingEventRepository`, `ConversationRepository`) |
| `app/services/` | Domain logic: `AuthService`, `OrderService`, `order_state_machine.py`, `PaymentService`, `RestaurantService`, `RiderService`, `DispatchService`, `EtaService`, `OrderTrackingService`, `OrderTrackingHub`, `DelayClassifier`, `SupportToolExecutor`, `SupportService`, `EvalService`, `HealthService` |
| `app/workers/` | Standalone async `DispatchWorker` (`python -m app.workers.dispatch_worker`) |
| `app/integrations/` | Provider-independent `LLMProvider` (`OpenAICompatibleLLMProvider` via `httpx` + explicit `DeterministicMockLLMProvider`) |

## End-to-End Request Flows

### Order Creation → Payment → Dispatch → Delivery
1. `POST /api/orders` (JWT `CUSTOMER`, `Idempotency-Key`) inserts an unpaid `PLACED` order using `INSERT ... ON CONFLICT (customer_id, idempotency_key) DO NOTHING`. Identical replays return `200` with `Idempotency-Replayed: true`; conflicting payloads return `409`.
2. `POST /api/payments/webhook` verifies `X-Signature: t=<unix>,v1=<hex>` over the exact raw request body *before* opening a DB session, claims `provider_event_id` idempotently, locks the order row, verifies `Decimal` amount equality, marks `payment_status = PAID`, leaves `status = PLACED`, and commits atomically.
3. Restaurant updates `ACCEPTED`, then `READY` (blocked if unpaid). Setting `READY` atomically inserts a `PENDING` `dispatch_jobs` outbox row.
4. `DispatchWorker` consumes `{prefix}:dispatch:stream`, queries Redis `GEORADIUS` around the **restaurant's pickup coordinates**, filters stale (`> 60s`) riders, verifies availability and active capacity in PostgreSQL, ranks candidates by load (`active + pending`) then distance, and persists one `PENDING` `rider_offers` row with a `30s` DB timestamp expiration.
5. Rider polls `GET /api/riders/{id}/offers` (`{"offers": [{"offer_id", "order_id"}]}`) and calls `POST /api/riders/{id}/offers/{offerId}/accept`. Row locks enforce at-most-one assigned rider per order, availability, capacity, and unexpired status; `order.status` stays `READY` until pickup.
6. Rider transitions `PICKED_UP` → `DELIVERED` via `POST /api/orders/{id}/status`.

### Real-Time Tracking (SSE) & ETA
- `OrderTrackingHub` maintains **at most one** Redis Pub/Sub listener task per FastAPI process on `{prefix}:tracking:events`, routing events strictly to bounded per-order subscriber queues (`64` max, `500` total subscribers).
- `GET /api/orders/{id}/track` authorizes using a short-lived DB session (closed before streaming starts), pre-subscribes before returning HTTP `200` (preventing snapshot/subscription races), supports `Last-Event-ID` replay from bounded `{prefix}:tracking:order:{order_id}` Streams (`MAXLEN ~ 100`, TTL `24h`), sends `15s` heartbeats, emits `rider.location_stale` when rider freshness expires, and clears coordinates/ETA on terminal states.
- `EtaService` computes **straight-line Haversine** distance divided by `ETA_AVG_SPEED_KMH` (default `25.0 km/h`) plus optional `ETA_PREP_BUFFER_MINUTES`. Before `PICKED_UP`: rider→restaurant + restaurant→customer. After `PICKED_UP`: rider→customer. Terminal or stale/missing coords return `eta_minutes = null`.

### AI-Powered Customer Support
- `POST /api/support/ask` (legacy alias `POST /api/support/chat`) derives customer identity exclusively from the verified JWT.
- Only 6 strictly read-only, Pydantic-validated (`extra="forbid"`), ownership-scoped tools exist: `get_customer_orders` (batched restaurant query, no N+1), `get_order_details`, `get_order_tracking`, `get_payment_status`, `classify_delivery_delay`, and `get_restaurant_information`.
- `DelayClassifier` computes deterministic delay classifications from PostgreSQL and Redis facts (the LLM cannot override the returned classification).
- Conversations are stored in Redis (`{prefix}:support:conv:{id}`) with `WATCH`/`MULTI`/`EXEC`, strict owner equality (`404` on mismatch), `20`-message bound, and `24h` TTL.
- Output sanitization strips secret patterns and blocks unsupported mutation claims. When `SUPPORT_LLM_API_KEY` is unset, `DeterministicMockLLMProvider` runs explicitly with `is_mock: true`.

## Key Redis Keyspace

All keys are prefixed with `REDIS_KEY_PREFIX` (default `tomato`):

| Key | Type | Purpose / Bounds |
| --- | --- | --- |
| `{prefix}:riders:locations` | GEO / ZSET | Rider coordinates (`lng, lat`; Web Mercator clamped at `±85.05112878`) |
| `{prefix}:riders:last_seen` | ZSET | Server UTC epoch timestamp per rider (`60s` freshness rule) |
| `{prefix}:riders:meta:{rider_id}` | HASH | Exact WGS-84 `lat`, `lng`, `last_seen`, `recorded_at`, cached flags, optional `accuracy` |
| `{prefix}:dispatch:stream` | STREAM | Consumer group `dispatch-workers`, approximate `MAXLEN ~ 50,000` |
| `{prefix}:tracking:order:{order_id}` | STREAM | Per-order SSE replay stream (`MAXLEN ~ 100`, TTL `86,400s`) |
| `{prefix}:tracking:events` | PUB/SUB | Single multiplexed wakeup channel for all local `OrderTrackingHub`s |
| `{prefix}:support:conv:{conversation_id}` | STRING (JSON) | Owner-bound chat history (max `20` messages, TTL `86,400s`) |
