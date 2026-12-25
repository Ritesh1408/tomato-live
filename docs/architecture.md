# Tomato Live — Architecture

![Tomato Live Backend Architecture](architecture.svg)

*(Note: `architecture.svg` depicts the core Phase 9.1 pipeline. Phases 10A–10C — distributed rate limiting, surge-aware snapshots, and persistent delivery routes — are documented below.)*

## Design Principles

1. **Layered separation:** Thin FastAPI routers (`app/api/`) delegate strictly to domain services (`app/services/`), which coordinate persistence repositories (`app/repositories/`), SQLAlchemy 2.x ORM models (`app/models/`), and external integrations (`app/integrations/`).
2. **PostgreSQL is authoritative:** Order lifecycle state, payment settlement, rider availability preference, rider capacity, dispatch jobs, offer records, and persistent delivery routes/stops all live in PostgreSQL with database-level `CHECK`, `UNIQUE`, and partial unique constraints.
3. **Redis accelerates ephemeral and real-time work:** High-frequency rider GPS coordinates (`GEO`), freshness timestamps (`ZSET`), distributed rate-limit token buckets (`HASH` + Lua), spatial surge snapshots (`HASH`) and rider last-offered fairness scores (`ZSET`), dispatch notifications (`Streams`), live order tracking replay/fan-out (`Streams` + `Pub/Sub`), and bounded AI support conversation history live in Redis — all using Redis 5.0+-compatible commands.
4. **Zero synchronous dispatch in HTTP requests:** Transitioning a paid order to `READY` commits a durable `dispatch_jobs` outbox row atomically with the order status update. The API performs a best-effort Redis Stream fast-path publish, while the separate `DispatchWorker` guarantees eventual processing even if Redis is temporarily unreachable.
5. **Single global lock order:** Every lock-acquiring code path follows `orders (FOR NO KEY UPDATE)` → `rider_profiles` → `dispatch_jobs` → `rider_offers` → `delivery_routes` → `route_stops` (and `restaurant_profiles` → `orders.id ASC` → `dispatch_jobs` when requeuing after pickup-coordinate updates), preventing deadlocks.

## API / Worker Deployment Separation & Redis Communication

- **Web service (API):** runs Uvicorn (`app.main:app`) with `DISPATCH_WORKER_ENABLED=false`. Handles HTTP/SSE traffic, auth, rate limiting, HMAC payment webhooks, outbox inserts, best-effort `XADD` fast-path publishes to `{prefix}:dispatch:stream`, and per-process `OrderTrackingHub` Pub/Sub fan-out on `{prefix}:tracking:events`. Multiple API worker processes (`--workers > 1`) stay consistent because state lives in PostgreSQL and every process subscribes independently to Redis Pub/Sub.
- **Background worker service:** runs `python -m app.workers.dispatch_worker` as a dedicated process sharing the same PostgreSQL and Redis instances. Executes expiry sweeps, `SKIP LOCKED` outbox relay, `XPENDING`/`XCLAIM` crash recovery, `XREADGROUP` dispatch consumption, and periodic spatial surge snapshot refreshes (`SURGE_REFRESH_INTERVAL_SECONDS=10.0` when `SURGE_DISPATCH_ENABLED=true`).
- *(Single-process local development option only: `--workers 1` with `DISPATCH_WORKER_ENABLED=true`. Never combine `--workers > 1` with `DISPATCH_WORKER_ENABLED=true`.)*

## Module Layout

| Directory | Responsibility |
| --- | --- |
| `app/main.py` | FastAPI app factory, lifespan (DB pool, Redis client, `OrderTrackingHub`, optional embedded worker), `RequestContextMiddleware` (`X-Request-ID`), CORS guardrails |
| `app/api/` | Thin routers: `auth.py`, `orders.py`, `payments.py`, `restaurants.py`, `riders.py`, `support.py`, `eval.py`, `router.py`, `v1/health.py`, `deps.py`, `errors.py` |
| `app/core/` | `config.py` (Pydantic v2 `BaseSettings`), `database.py`, `redis.py`, `rate_limiter.py` (atomic Redis 5.0 Lua token bucket), `security.py` (Argon2id + HS256 JWT), `webhook_signature.py` (HMAC-SHA256), `logging.py` |
| `app/models/` | SQLAlchemy 2.x typed ORM models: `User`, `RiderProfile`, `RestaurantProfile`, `Order`, `PaymentWebhookEvent`, `DispatchJob`, `RiderOffer`, `DeliveryRoute`, `RouteStop` |
| `app/schemas/` | Pydantic v2 request/response contracts (including strict `extra="forbid"` schemas for evaluator, support, and tool arguments) |
| `app/repositories/` | PostgreSQL repositories (`OrderRepository`, `DispatchRepository`, `OfferRepository`, `RouteRepository`, etc.) and Redis repositories (`RiderLocationRepository`, `DispatchQueue`, `TrackingEventRepository`, `ConversationRepository`) |
| `app/services/` | Domain logic: `AuthService`, `OrderService`, `order_state_machine.py`, `PaymentService`, `RestaurantService`, `RiderService`, `DispatchService`, `SurgeService`, `route_batching.py`, `EtaService`, `OrderTrackingService`, `OrderTrackingHub`, `DelayClassifier`, `SupportToolExecutor`, `SupportService`, `EvalService`, `HealthService` |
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

### Distributed Rate Limiter (Phase 10A)
- `RedisRateLimiter` (`app/core/rate_limiter.py`) runs an atomic Redis 5.0-compatible Lua token bucket using `redis.replicate_commands()`, Redis server `TIME`, `EVALSHA` with `NOSCRIPT` fallback to `EVAL`, and `PEXPIRE` automatic expiry.
- Subjects are SHA-256-hashed (`24` hex chars) so raw emails, IPs, and user IDs never appear in Redis keys.
- Authenticated endpoints verify JWT, roles, and ownership *before* touching Redis; unauthenticated IP endpoints ignore `X-Forwarded-For` unless `RATE_LIMIT_TRUSTED_PROXY_COUNT > 0`.
- `RATE_LIMIT_FAIL_MODE=open` (default) degrades gracefully without blocking traffic on Redis outages; `closed` raises `503 RATE_LIMITER_UNAVAILABLE`.

### Surge-Aware Snapshots & Baseline Fallback (Phase 10B)
- Feature-gated behind `SURGE_DISPATCH_ENABLED=false` (default). When enabled, `DispatchWorker.refresh_surge_once()` aggregates demand (paid, `READY`, unassigned orders by restaurant pickup cell) and supply (online, fresh, available riders with remaining capacity) onto rounded `0.02°` grid cells every `SURGE_REFRESH_INTERVAL_SECONDS` (`10.0s`) and writes Redis hashes with `SURGE_SNAPSHOT_TTL_SECONDS` (`30s`).
- `SurgeService.resolve_decision()` expands dispatch radius (`NORMAL 1.0x`, `ELEVATED 1.25x`, `HIGH 1.5x`, hard-capped at `SURGE_MAX_RADIUS_KM=10.0`) and enables idle-time fairness (`{prefix}:riders:last_offered`). Any missing, stale, malformed, or unavailable Redis telemetry falls back automatically to baseline dispatch (`DISPATCH_RADIUS_KM=5.0`).

### Persistent Delivery Routes & Route Stops (Phase 10C)
- Feature-gated behind `ROUTE_BATCHING_ENABLED=false` (default). Each accepted assignment persists a `delivery_routes` row (`SINGLE` or `BATCHED`, at most one `ACTIVE` route per rider via partial unique index) and ordered `route_stops` rows (`PICKUP`/`DROPOFF`, contiguous `sequence`).
- Up to `2` compatible active/delivered orders may share a route (`route_batching.py`); cancelled orders release batching capacity while retaining historical `CANCELLED` stop rows, and partial unique index `uq_route_stops_active_order_stop_type` allows safe reassignment without deleting history.
- `EtaService.estimate_batched()` walks remaining ordered `PENDING` stops from the rider's fresh GPS position to compute combined ETA and optional `stops_ahead` without exposing sibling order IDs, addresses, coordinates, or route IDs.

### AI-Powered Customer Support
- `POST /api/support/ask` (legacy alias `POST /api/support/chat`) derives customer identity exclusively from the verified JWT.
- Only 6 strictly read-only, Pydantic-validated (`extra="forbid"`), ownership-scoped tools exist: `get_customer_orders` (batched restaurant query, no N+1), `get_order_details`, `get_order_tracking`, `get_payment_status`, `classify_delivery_delay`, and `get_restaurant_information`.
- `DelayClassifier` computes deterministic delay classifications from PostgreSQL and Redis facts (the LLM cannot override the returned classification).
- Conversations are stored in Redis (`{prefix}:support:conv:{id}`) with `WATCH`/`MULTI`/`EXEC`, strict owner equality (`404` on mismatch), `20`-message bound, and `24h` TTL.
- Output sanitization strips secret patterns and blocks unsupported mutation claims. When `SUPPORT_LLM_API_KEY` is unset, `DeterministicMockLLMProvider` runs explicitly with `is_mock: true` (`OpenAICompatibleLLMProvider` is tested via `httpx.MockTransport`, not a live external API key).

## Key Redis Keyspace

All keys are prefixed with `REDIS_KEY_PREFIX` (default `tomato`):

| Key | Type | Purpose / Bounds |
| --- | --- | --- |
| `{prefix}:riders:locations` | GEO / ZSET | Rider coordinates (`lng, lat`; Web Mercator clamped at `±85.05112878`) |
| `{prefix}:riders:last_seen` | ZSET | Server UTC epoch timestamp per rider (`60s` freshness rule) |
| `{prefix}:riders:meta:{rider_id}` | HASH | Exact WGS-84 `lat`, `lng`, `last_seen`, `recorded_at`, cached flags, optional `accuracy` |
| `{prefix}:riders:last_offered` | ZSET | Rider last-offered UTC epoch for surge fairness (`24h` retention pruned on refresh) |
| `{prefix}:surge:cell:{row}:{col}` | HASH | Spatial demand/supply snapshot (`TTL = SURGE_SNAPSHOT_TTL_SECONDS`, default `30s`) |
| `{prefix}:rl:{policy}:{sha256_24}` | HASH | Token-bucket state (`tokens`, `ts`) with dynamic `PEXPIRE` TTL |
| `{prefix}:dispatch:stream` | STREAM | Consumer group `dispatch-workers`, approximate `MAXLEN ~ 50,000` |
| `{prefix}:tracking:order:{order_id}` | STREAM | Per-order SSE replay stream (`MAXLEN ~ 100`, TTL `86,400s`) |
| `{prefix}:tracking:events` | PUB/SUB | Single multiplexed wakeup channel for all local `OrderTrackingHub`s |
| `{prefix}:support:conv:{conversation_id}` | STRING (JSON) | Owner-bound chat history (max `20` messages, TTL `86,400s`) |
