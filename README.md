# Tomato Live

**A backend-only food delivery dispatch, payment processing, and live tracking platform**, designed for a food delivery system targeting **50,000 orders per day in a single city**.

Tomato Live focuses on reliable order processing, asynchronous rider dispatch, real-time location tracking, payment verification, concurrency control, and AI-powered customer support.

**Repository:** https://github.com/Ritesh1408/tomato-live  
**Live API Documentation:** https://tomato-live-n8q7.onrender.com/docs

---

## Table of Contents

1. Project Overview
2. Implemented Requirements
3. Advanced Features
4. Technology Stack
5. System Architecture
6. Core Workflows
7. Database Design
8. API Endpoint Reference
9. Authentication and Authorization
10. Local Setup
11. Configuration
12. Testing and Workload Benchmarks
13. Security Considerations
14. Evaluator Configuration
15. Production Deployment
16. Known Limitations
17. Future Improvements
18. Author

---

## 1. Project Overview

Tomato Live is a backend system for managing high-volume food delivery operations.

The platform handles:

- Customer authentication and order creation.
- Restaurant order management.
- Payment verification through signed webhooks.
- Real-time rider location updates.
- Geospatial rider discovery.
- Asynchronous order dispatch.
- Rider offer management and assignment.
- Live delivery tracking.
- ETA calculation.
- AI-powered customer support.
- Rate limiting and concurrency protection.
- Surge-aware dispatch and route batching.

### Design Goals

- Support a workload targeting 50,000 orders per day.
- Maintain reliable order state transitions.
- Prevent duplicate order creation and payment processing.
- Avoid duplicate rider assignments.
- Process dispatch jobs asynchronously.
- Recover from worker failures.
- Handle stale rider locations.
- Maintain transactional consistency.
- Provide real-time delivery updates.

---

## 2. Implemented Requirements

### Authentication and Role-Based Access Control

- Four roles: `CUSTOMER`, `RESTAURANT`, `RIDER`, `ADMIN`.
- Argon2id password hashing.
- Password verification off the event loop.
- Startup-warmed password hashing.
- HS256-locked JWT authentication.
- Strict resource ownership enforcement.
- Unified JSON error responses.
- Request ID propagation through `X-Request-ID`.

### Order Management and State Machine

Supported order lifecycle:

`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`

Additional capabilities:

- Role-scoped cancellation rules.
- Payment confirmation required before restaurant acceptance.
- Customer ownership validation.
- Idempotent order creation using `Idempotency-Key`.
- SHA-256 request fingerprinting.
- Duplicate requests return the original order.
- Conflicting idempotency key reuse returns HTTP `409`.

Idempotency behavior:

| Scenario | Response |
|---|---|
| New order | `201 Created` |
| Same request replay | `200 OK` |
| Same key with different payload | `409 Conflict` |

### Rider Location Management

- Redis GEO-based location storage.
- Rider location freshness tracking using sorted sets.
- Metadata stored in Redis hashes.
- Atomic location updates using `WATCH`, `MULTI`, and `EXEC`.
- Server-generated UTC timestamps.
- Riders become offline after 60 seconds without updates.
- Routine GPS updates avoid PostgreSQL writes.

### Asynchronous Dispatch Engine

- PostgreSQL transactional outbox.
- Redis Streams for asynchronous job delivery.
- Redis consumer groups.
- Pending-message recovery using `XPENDING` and `XCLAIM`.
- Bounded stream retention using `MAXLEN ~`.
- Geospatial rider discovery using escalating `GEORADIUS` searches.
- Rider eligibility and load-aware candidate ranking.
- 30-second rider offer expiration.
- Database lock ordering.
- Partial unique indexes to enforce assignment constraints.
- Retry handling with exponential backoff.
- Maximum dispatch attempts and terminal failure handling.

### Live Tracking and ETA

- Server-Sent Events (SSE).
- Endpoint: `GET /api/orders/{id}/track`.
- One shared Redis Pub/Sub listener per application process.
- `Last-Event-ID` support for stream replay.
- Protection against subscription race conditions.
- Stale rider location invalidation.
- 15-second SSE heartbeats.
- Haversine-based straight-line ETA calculation.

### Payment Webhooks

- HMAC-SHA256 signature verification.
- Exact raw-body signature validation.
- Signature format: `X-Signature: t=<unix>,v1=<hex>`.
- Constant-time comparison using `hmac.compare_digest`.
- 300-second timestamp tolerance.
- Maximum request body size of 64 KiB.
- Decimal-based JSON parsing.
- PostgreSQL-backed webhook idempotency.
- Duplicate payment event protection.

### AI Customer Support

- `POST /api/support/ask`.
- Legacy alias: `POST /api/support/chat`.
- Six strictly read-only tools.
- SQL-level resource ownership checks.
- Batched restaurant lookup.
- Deterministic eight-state delay classification.
- Provider-independent LLM client.
- Explicit mock fallback with `is_mock: true`.
- Prompt injection protection.
- Output sanitization.
- Tool-call limits and mutation-claim blocking.

The OpenAI-compatible external LLM client has been tested using `httpx.MockTransport`; a live external API key has not been used for verification.

---

## 3. Advanced Features

### Distributed Rate Limiting

- Atomic Redis Lua token bucket.
- Redis 5.0+ compatibility.
- `redis.replicate_commands()`.
- Redis server-side `TIME`.
- `EVALSHA` with `NOSCRIPT` fallback.
- SHA-256-hashed rate-limit subjects.
- HTTP `429 RATE_LIMITED` responses.
- `X-RateLimit-*` response headers.
- `Retry-After` support.
- Configurable fail-open behavior.
- Trusted proxy handling through `RATE_LIMIT_TRUSTED_PROXY_COUNT`.

Configuration:

```env
RATE_LIMIT_ENABLED=true
RATE_LIMIT_FAIL_MODE=open
RATE_LIMIT_TRUSTED_PROXY_COUNT=0
```

### Surge-Aware Dispatch

- Spatial grid-based demand and supply snapshots.
- Grid cell size: `0.02°`.
- Snapshot TTL: 30 seconds.
- Refresh interval: 10 seconds.
- Surge levels: `NORMAL`, `ELEVATED`, `HIGH`.
- Rider search radius expansion capped at 10 km.
- Rider idle-time fairness bonus capped at 0.75 km.
- Waiting-order age priority boost capped at 5.0.
- Safe baseline fallback when Redis data is unavailable, stale, malformed, or incomplete.

Configuration:

```env
SURGE_DISPATCH_ENABLED=false
```

### Route Batching

- Persistent `delivery_routes` and `route_stops` tables.
- Maximum two orders per route.
- Pickup-before-dropoff sequencing.
- Combined ETA calculation.
- Optional `stops_ahead` tracking information.
- Partial cancellation and capacity release.
- Historical route stop preservation.
- Sibling order tracking privacy.
- Partial unique index: `uq_route_stops_active_order_stop_type`.

Configuration:

```env
ROUTE_BATCHING_ENABLED=false
```

Both surge-aware dispatch and route batching are configurable and disabled by default.

---

## 4. Technology Stack

| Category | Technology |
|---|---|
| Runtime | Python 3.12+ |
| API Framework | FastAPI |
| ASGI Server | Uvicorn |
| Validation | Pydantic v2 |
| Configuration | pydantic-settings |
| Database | PostgreSQL 17 |
| ORM | SQLAlchemy 2.x Async |
| Database Driver | asyncpg |
| Migrations | Alembic |
| Cache | Redis |
| Geospatial | Redis GEO |
| Messaging | Redis Streams |
| Realtime | Redis Pub/Sub, SSE |
| Authentication | PyJWT, HS256 |
| Password Hashing | Argon2id |
| Webhook Security | HMAC-SHA256 |
| HTTP Client | HTTPX |
| Testing | Pytest, pytest-asyncio |

---

## 5. System Architecture

PostgreSQL is the primary source of truth for business-critical data.

Redis supports high-speed operations, geospatial discovery, asynchronous messaging, caching, and real-time event distribution.

### Architecture Diagram

![Tomato Live Backend Architecture](docs/architecture.svg)

### Main Components

**API Layer**
- FastAPI application.
- Authentication and authorization.
- Request validation.
- Order and payment APIs.
- Tracking and support APIs.

**Service Layer**
- Order service.
- Payment webhook service.
- Dispatch service.
- Rider location service.
- Tracking service.
- AI support service.

**Persistence Layer**
- PostgreSQL.
- SQLAlchemy asynchronous sessions.
- Alembic migrations.
- Transactional outbox.
- Database constraints and indexes.

**Redis Layer**
- GEO location indexes.
- Rider availability metadata.
- Dispatch Streams.
- Consumer groups.
- Pub/Sub tracking updates.
- Rate limiting.

**Background Processing**
- Asynchronous dispatch worker.
- Message acknowledgement.
- Pending-message recovery.
- Retry scheduling.
- Rider offer expiration.

### Detailed Documentation

- `docs/architecture.md` — Application layers, request flows, rate limiting, surge snapshots, persistent routes, and Redis keyspace.
- `docs/dispatch.md` — Transactional outbox, worker recovery, lock ordering, rider assignment, route batching, and workload benchmarks.
- `docs/database.md` — Database schema, constraints, partial indexes, composite indexes, and migration history.
- `docs/api.md` — API contracts, request schemas, response codes, rate-limit policies, and error envelopes.
- `docs/deployment.md` — Hosting, environment variables, database connectivity, Redis configuration, and production smoke checks.

---

## 6. Core Workflows

### Order Creation

1. Customer authenticates using JWT.
2. Customer submits an order with an `Idempotency-Key`.
3. Backend validates the restaurant and request.
4. Idempotency fingerprint is checked.
5. Order is persisted in PostgreSQL.
6. Existing order is returned for duplicate requests.

### Payment Processing

1. Payment provider sends a webhook.
2. Backend receives the exact raw request body.
3. HMAC-SHA256 signature is verified.
4. Timestamp tolerance is checked.
5. Event ID is checked for duplicate processing.
6. Payment status is updated transactionally.
7. The order becomes eligible for restaurant acceptance.

### Rider Dispatch

1. Restaurant accepts the paid order.
2. Restaurant marks it as READY.
3. Dispatch job is persisted in PostgreSQL.
4. Job is published to Redis Streams.
5. Dispatch worker consumes the message.
6. Nearby riders are discovered using Redis GEO.
7. Availability, freshness, and capacity are checked.
8. Eligible riders are ranked.
9. A rider offer is created.
10. Rider accepts or the offer expires.
11. Dispatch retries when necessary.

### Live Tracking

1. Rider sends GPS updates.
2. Backend updates Redis location data.
3. Tracking events are distributed through Redis Pub/Sub.
4. Tracking hub forwards updates to connected customers.
5. Customers receive updates through SSE.
6. ETA is recalculated using rider location.

---

## 7. Database Design

Major entities:

| Entity | Responsibility |
|---|---|
| Users | Authentication, roles, and account information |
| Restaurants | Restaurant profiles and pickup locations |
| Riders | Rider profiles and availability |
| Orders | Order state and delivery information |
| Payments | Payment transaction state |
| Webhook Events | Payment event idempotency |
| Rider Locations | Location-related data |
| Dispatch Jobs | Durable dispatch execution |
| Rider Offers | Delivery offer lifecycle |
| Delivery Routes | Grouped delivery routes |
| Route Stops | Pickup and dropoff sequencing |

### Important Database Guarantees

- Unique order idempotency constraints.
- Unique dispatch job per order.
- Partial unique indexes for active assignments.
- Partial unique indexes for active route stops.
- Transactional state updates.
- Row-level locking for critical operations.
- `FOR UPDATE SKIP LOCKED` for concurrent outbox processing.
- Consistent database lock ordering.

---

## 8. API Endpoint Reference

The following endpoints form the core API contract.

| Method | Endpoint | Authentication |
|---|---|---|
| POST | `/api/auth/register` | Public |
| POST | `/api/auth/login` | Public |
| GET | `/api/auth/me` | Bearer JWT |
| POST | `/api/eval/actors` | Evaluator flag enabled |
| POST | `/api/orders` | CUSTOMER + Idempotency-Key |
| GET | `/api/orders/{id}` | Owner / Restaurant / Assigned Rider / ADMIN |
| POST | `/api/orders/{id}/status` | Role and ownership checks |
| GET | `/api/orders/{id}/track` | CUSTOMER / ADMIN — SSE |
| POST | `/api/payments/webhook` | HMAC signature |
| PUT | `/api/restaurants/{id}/location` | Restaurant / ADMIN |
| POST | `/api/riders/{id}/location` | Rider / ADMIN |
| GET | `/api/riders/{id}/offers` | Rider / ADMIN |
| POST | `/api/riders/{id}/offers/{offerId}/accept` | Owning Rider |
| POST | `/api/support/ask` | CUSTOMER / ADMIN |
| POST | `/api/support/chat` | CUSTOMER / ADMIN |
| GET | `/health` | Public |
| GET | `/api/v1/health/live` | Public |
| GET | `/api/v1/health/ready` | Public |

### Evaluator Actor Creation

`POST /api/eval/actors`

Example request:

```json
{
  "riders": 3,
  "restaurants": 2,
  "customers": 3,
  "near": {
    "lat": 17.385,
    "lng": 78.4867
  },
  "rider_capacity": 2
}
```

This endpoint is enabled only when `EVAL_ACTORS_ENABLED=true`.

### Rider Offers Response

`GET /api/riders/{id}/offers`

```json
{
  "offers": [
    {
      "offer_id": "UUID",
      "order_id": "UUID"
    }
  ]
}
```

### Payment Webhook

`POST /api/payments/webhook`

Required header:

```text
X-Signature: t=<unix_timestamp>,v1=<hex_signature>
```

Example request:

```json
{
  "id": "evt_demo_1",
  "type": "payment.succeeded",
  "data": {
    "order_id": "ORDER_UUID",
    "amount": 499
  }
}
```

See `docs/api.md` for complete endpoint contracts and schemas.

---

## 9. Authentication and Authorization

The platform uses four roles:

| Role | Permissions |
|---|---|
| CUSTOMER | Create orders, cancel eligible orders, view and track own orders, access AI support |
| RESTAURANT | Update own restaurant location, accept and prepare own orders |
| RIDER | Update own GPS location, list and accept offers, update assigned orders |
| ADMIN | Administrative access to supported resources |

### Ownership Rules

- Customers can cancel orders only in `PLACED`.
- Restaurants can transition their own orders to `ACCEPTED` and `READY`.
- Riders can transition only assigned orders from `PICKED_UP` to `DELIVERED`.
- Riders cannot access unrelated customer orders.
- Admin cannot self-register through the public registration endpoint.

---

## 10. Local Setup

The project supports native Windows development using PowerShell.

**Docker and Docker Compose are not required.**

### Prerequisites

- Python 3.12+
- PostgreSQL 17
- Redis 5.0+
- Windows PowerShell 5.1 or newer

### Step 1: Clone Repository

```powershell
git clone https://github.com/Ritesh1408/tomato-live.git
cd tomato-live
```

### Step 2: Create Virtual Environment

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

If PowerShell blocks script activation:

```powershell
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope Process
.\.venv\Scripts\Activate.ps1
```

### Step 3: Configure Environment

```powershell
Copy-Item .env.example .env
```

Configure your local database, Redis, and security credentials.

Generate a JWT secret:

```powershell
.\.venv\Scripts\python.exe -c "import secrets; print(secrets.token_urlsafe(48))"
```

Never commit `.env` or expose production credentials.

### Step 4: Start PostgreSQL and Redis

Verify PostgreSQL:

```powershell
Get-Service *postgres*
```

Create the database if needed:

```powershell
psql -U postgres -c "CREATE DATABASE tomato_live;"
```

Start Redis using your local Redis installation:

```powershell
Set-Location D:\tools\redis
.\redis-server.exe .\redis.windows.conf
```

In another terminal:

```powershell
& D:\tools\redis\redis-cli.exe -h 127.0.0.1 -p 6379 PING
```

Expected response:

```text
PONG
```

### Step 5: Run Migrations

```powershell
cd D:\tomato-live
.\.venv\Scripts\alembic upgrade head
.\.venv\Scripts\alembic current
```

### Step 6: Start API

```powershell
.\.venv\Scripts\uvicorn.exe app.main:app --host 127.0.0.1 --port 8000 --reload
```

Open:

http://127.0.0.1:8000/docs

### Step 7: Start Dispatch Worker

For a separate local worker process:

```powershell
cd D:\tomato-live
.\.venv\Scripts\python.exe -m app.workers.dispatch_worker
```

Alternatively, for single-process local testing, enable `DISPATCH_WORKER_ENABLED=true` and run Uvicorn with one worker.

---

## 11. Configuration

Important environment variables:

| Variable | Purpose |
|---|---|
| `DATABASE_URL` | PostgreSQL connection |
| `REDIS_URL` | Redis connection |
| `JWT_SECRET_KEY` | JWT signing secret |
| `PAYMENT_WEBHOOK_SECRET` | HMAC webhook secret |
| `EVAL_ACTORS_ENABLED` | Evaluator actor endpoint |
| `DISPATCH_WORKER_ENABLED` | Embedded dispatch worker |
| `RATE_LIMIT_ENABLED` | Distributed rate limiting |
| `RATE_LIMIT_FAIL_MODE` | Redis failure behavior |
| `RATE_LIMIT_TRUSTED_PROXY_COUNT` | Trusted proxy configuration |
| `SURGE_DISPATCH_ENABLED` | Surge-aware dispatch |
| `ROUTE_BATCHING_ENABLED` | Route batching |
| `SUPPORT_LLM_API_KEY` | Optional external LLM API key |

Default behavior:

- Rate limiting is enabled.
- Rate limiting uses fail-open behavior.
- Surge-aware dispatch is disabled.
- Route batching is disabled.
- AI support uses the deterministic mock provider when no external API key is configured.
- Evaluator actor creation is disabled by default.

See `.env.example` for the complete configuration.

---

## 12. Testing and Workload Benchmarks

The project uses Pytest, pytest-asyncio, and HTTPX for automated testing.

### Run Full Test Suite

```powershell
.\.venv\Scripts\python.exe -m pytest -v
```

### Run Workload Simulator

```powershell
.\.venv\Scripts\python.exe -m pytest tests/test_eval_workload.py -v -s --log-cli-level=WARNING
```

### Compile Checks

```powershell
.\.venv\Scripts\python.exe -m compileall -q app alembic tests
```

### Migration Checks

```powershell
.\.venv\Scripts\alembic check
```

### Recorded Automated Test Results

The latest recorded regression suite contained:

**139 tests passed, 0 failed, 0 skipped.**

These results were recorded on the working tree immediately before commit `e54a0d4`.

### Historical Workload Benchmarks

Environment: Local Windows, PostgreSQL 17, Redis 5.0.14.1.

**100 riders / 300 orders — Batching disabled**

| Metric | Result |
|---|---:|
| Orders delivered | 300/300 |
| Dispatch duration | 31.75 seconds |
| Wall-clock duration | 56.73 seconds |
| Failed jobs | 0 |
| Duplicate acceptances | 0 |
| Maximum rider load | 2 |
| Routes | 0 |

**100 riders / 300 orders — Batching enabled**

| Metric | Result |
|---|---:|
| Orders delivered | 300/300 |
| Dispatch duration | 39.17 seconds |
| Wall-clock duration | 59.81 seconds |
| Failed jobs | 0 |
| Duplicate acceptances | 0 |
| Maximum rider load | 2 |
| Total routes | 236 |
| Batched routes | 64 |
| Batched orders | 128 |
| Total stops | 600 |
| Maximum orders per route | 2 |
| Average orders per route | 1.27 |

**Dedicated batching workload — 10 riders / 20 orders**

| Metric | Result |
|---|---:|
| Orders accepted | 20 |
| Routes created | 10 |
| Batched routes | 10 |
| Orders in batched routes | 20 |
| Total stops | 40 |
| Completed routes | 10 |
| Average orders per route | 2.00 |
| Elapsed time | 6.63 seconds |

These are historical local workload results, not sustained production load-test results.

---

## 13. Security Considerations

- No hardcoded production secrets.
- Production and staging environments fail fast when required secrets are missing.
- Passwords use Argon2id hashing.
- JWT authentication uses HS256.
- Webhook signatures are verified over exact raw request bytes.
- Constant-time signature comparison using `hmac.compare_digest`.
- Webhook verification occurs before acquiring a database session.
- Secrets, raw webhook bodies, and signatures are never logged.
- SQLAlchemy parameterized queries are used throughout.
- AI support uses a read-only tool allowlist.
- SQL-level ownership checks protect customer data.
- Strict Pydantic schemas reject unexpected input.
- AI outputs include secret redaction and mutation-claim protection.
- Redis-backed distributed rate limiting protects sensitive endpoints.
- Trusted proxy configuration prevents untrusted forwarded headers from controlling client identity.
- Evaluator actor creation is opt-in through configuration.

---

## 14. Evaluator Configuration

Required production configuration:

```env
APP_ENV=production
LOG_FORMAT=json
EVAL_ACTORS_ENABLED=true
```

Additional requirements:

- Configure `PAYMENT_WEBHOOK_SECRET` to match the evaluator's required signing secret.
- Configure a strong random `JWT_SECRET_KEY`.
- Configure the PostgreSQL `DATABASE_URL`.
- Configure the Redis `REDIS_URL`.
- Keep evaluator actor creation enabled during evaluation.
- Disable `EVAL_ACTORS_ENABLED` after evaluation is complete.

Never commit production credentials to the repository.

---

## 15. Production Deployment

### Live Deployment

**API Documentation:**

https://tomato-live-n8q7.onrender.com/docs

**Health Check:**

https://tomato-live-n8q7.onrender.com/health

### Hosting Architecture

| Component | Service |
|---|---|
| FastAPI application | Render |
| PostgreSQL | Neon |
| Redis | Upstash |
| API documentation | FastAPI Swagger UI |

### Deployment Notes

- Python 3.12.7 runtime.
- Native Python dependency installation.
- PostgreSQL through asyncpg.
- Redis native TLS connection.
- Single Uvicorn worker for embedded worker mode.
- Environment variables configured through the hosting platform.
- No Docker requirement.

See `docs/deployment.md` for deployment instructions, connection configuration, SSL settings, environment variables, and post-deployment smoke checks.

---

## 16. Known Limitations

- Evaluator actor creation uses best-effort compensating cleanup across PostgreSQL and Redis; it does not provide distributed two-phase commit against a hard process termination during compensation.
- Rider load-aware dispatch checks active and pending counts before insertion. Concurrent workers may briefly offer the same rider simultaneously; acceptance is protected by locks and database uniqueness.
- Redis rider location and metadata keys currently have no TTL or pruning mechanism.
- AI support conversations are stored in Redis with a 24-hour TTL and can be lost after Redis eviction or restart.
- The external OpenAI-compatible LLM provider was verified using `httpx.MockTransport`, not a live external API key.
- Distributed rate limiting defaults to fail-open behavior when Redis is unavailable.
- Some read endpoints do not currently attach rate-limit dependencies.
- Surge-aware dispatch and route batching are disabled by default and should be enabled only after validating thresholds for the target fleet.
- Dependencies use version ranges without a fully pinned lockfile.
- Ruff and pip-audit are not installed in the local development environment.
- Historical single-host benchmark results do not replace sustained multi-instance peak-load testing at 50,000 orders per day.
- The current embedded worker deployment is not an ideal architecture for uninterrupted production processing on a free-tier service that can sleep.

---

## 17. Future Improvements

- Deploy API and dispatch workers independently.
- Introduce dedicated observability and distributed tracing.
- Improve dispatch monitoring and automatic recovery.
- Add more advanced ETA prediction.
- Implement Redis key expiration and location cleanup.
- Introduce sustained multi-instance load testing.
- Improve worker health monitoring.
- Explore dedicated message brokers for larger-scale deployments.
- Improve production-grade deployment and availability.

---

## 18. Author

**Ritesh Roushan Kumar**

Software Engineer | Backend Developer

- GitHub: https://github.com/Ritesh1408
- Repository: https://github.com/Ritesh1408/tomato-live
- Live API: https://tomato-live-n8q7.onrender.com/docs

**Designed, engineered, and developed by Ritesh Roushan Kumar.**