# Tomato Live

Backend-only food delivery dispatch, live tracking, payment webhook, and AI customer support system built for the Tomato Live Round 2 engineering evaluation. Designed for **50,000 orders/day** in a single city with strong PostgreSQL concurrency guarantees, Redis GEO/Streams/Pub-Sub performance, and zero Docker dependencies.

> **Project Status:** Phases 1–8, Phase 9.1 hardening, and Phases 10A–10C (distributed rate limiting, surge-aware dispatch, and route batching) are committed at `e54a0d4`. Latest recorded pre-commit verification on the identical working tree immediately before `e54a0d4`: **`139` pytest tests passing** (`0` failed, `0` skipped); `300/300` orders delivered with batching off (`31.75s` dispatch) and on (`39.17s` dispatch, `64` batched routes), plus `20/20` orders across `10` batched routes in the dedicated batching workload. No live hosted deployment URL exists yet — see [Deployment Guide](docs/deployment.md).

---

## Implemented Requirements (M1–M7)

| Milestone | Summary |
| --- | --- |
| **M1 — Auth & RBAC** | `CUSTOMER`, `RESTAURANT`, `RIDER`, `ADMIN` roles; Argon2id hashing off-loop with startup-warmed timing equalization; HS256-locked JWTs; strict ownership enforcement; unified JSON error envelope with `X-Request-ID` |
| **M2 — Order State Machine** | `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` + role-scoped cancellation windows; `PAID` gate before `ACCEPTED`; per-customer `Idempotency-Key` with SHA-256 fingerprint (`201` create / `200` replay / `409` conflict) |
| **M3 — Rider Locations** | High-frequency Redis GEO (`lng, lat`) + ZSET `last_seen` + metadata hash updated atomically via `WATCH`/`MULTI`/`EXEC`; server UTC timestamps; `60s` offline rule; zero DB writes on routine GPS pings |
| **M4 — Dispatch & Concurrency** | Durable PostgreSQL transactional outbox + Redis 5.0+ Streams consumer group (`XPENDING`/`XCLAIM` crash recovery, bounded `MAXLEN ~`); escalating `GEORADIUS` from restaurant pickup coordinates; load-aware candidate ranking; `30s` offer expiry; global lock order; partial unique DB indexes |
| **M5 — Live Tracking & ETA** | Multiplexed SSE (`GET /api/orders/{id}/track`, 1 shared Pub/Sub listener per process); `Last-Event-ID` Stream replay; pre-subscribe race protection; stale-location invalidation; `15s` heartbeats; straight-line Haversine ETA |
| **M6 — Payment Webhooks** | Exact raw-body HMAC-SHA256 (`X-Signature: t=<unix>,v1=<hex>`) verified before DB access; `hmac.compare_digest`; `±300s` tolerance; `64 KiB` body cap; `Decimal` JSON parsing; durable PostgreSQL idempotency |
| **M7 — AI Customer Support** | `POST /api/support/ask` (alias `/api/support/chat`); 6 strictly read-only, ownership-checked tools; batched restaurant lookup; deterministic 8-state `DelayClassifier`; provider-independent LLM client with explicit mock fallback (`is_mock: true`); prompt-injection & output sanitization *(external OpenAI-compatible client verified via `httpx.MockTransport`, not a live API key)* |

### Bonus Features (Phases 10A–10C)

| Phase | Feature | Default Flag | Summary |
| --- | --- | --- | --- |
| **10A** | **Distributed Rate Limiting** | `RATE_LIMIT_ENABLED=true` | Atomic Redis 5.0+ Lua token bucket (`redis.replicate_commands()`, server `TIME`, `EVALSHA`/`NOSCRIPT`, `PEXPIRE`); SHA-256-hashed subjects; `429 RATE_LIMITED` with `X-RateLimit-*` and `Retry-After` headers; `RATE_LIMIT_FAIL_MODE=open` default; spoof-resistant proxy handling via `RATE_LIMIT_TRUSTED_PROXY_COUNT=0` |
| **10B** | **Surge-Aware Assignment** | `SURGE_DISPATCH_ENABLED=false` | Spatial `0.02°` grid demand/supply snapshots (`30s` TTL, `10s` refresh); `NORMAL`/`ELEVATED`/`HIGH` radius expansion capped at `10.0 km`; rider idle-time fairness bonus (capped at `0.75 km`); waiting-order age boost (capped at `5.0`); safe baseline fallback on missing/stale/malformed/unavailable Redis |
| **10C** | **Route Batching** | `ROUTE_BATCHING_ENABLED=false` | Persistent `delivery_routes` and `route_stops` (max `2` orders per route, `uq_route_stops_active_order_stop_type` partial unique index); pickup-before-dropoff sequencing; combined ETA (`stops_ahead` optional field); partial-cancel capacity release preserving historical stops; sibling tracking privacy |

---

## Technology Stack

- **Runtime:** Python 3.12+ (verified local: `3.12.7`)
- **API:** FastAPI, Uvicorn, Pydantic v2, `pydantic-settings`, `httpx`
- **Database:** PostgreSQL 17, SQLAlchemy 2.x async (`asyncpg`), Alembic
- **Realtime & Queues:** Redis 5.0.14.1+ (`redis.asyncio`, GEO, Streams, Pub/Sub)
- **Security:** `argon2-cffi` (Argon2id), `PyJWT` (HS256), stdlib `hmac`/`hashlib` (HMAC-SHA256)
- **Testing:** Pytest, `pytest-asyncio`, HTTPX

---

## Architecture Overview

![Tomato Live Backend Architecture](docs/architecture.svg)

Detailed documentation:
- [docs/architecture.md](docs/architecture.md) — layers, request flows, rate limiter, surge snapshots, persistent routes, Redis keyspace *(note: `docs/architecture.svg` shows the core Phase 9.1 pipeline)*
- [docs/dispatch.md](docs/dispatch.md) — outbox, worker recovery, lock ordering, surge-aware assignment, route batching, workload benchmarks
- [docs/database.md](docs/database.md) — schema, constraints, partial/composite indexes, migration chain through `9c35d54a4a41`
- [docs/api.md](docs/api.md) — OpenAPI-verified endpoint contracts, rate-limit policies, `429` headers, and schemas
- [docs/deployment.md](docs/deployment.md) — non-Docker hosting guide, proxy/SSL/Redis config, env vars, smoke checks

---

## Local Setup (Windows PowerShell 5.1, No Docker)

### Prerequisites
- Python **3.12+**
- Local **PostgreSQL** service running (tested with PostgreSQL 17)
- Local **Redis 5.0+** binary or service (tested with Redis `5.0.14.1`)

### 1. Create virtual environment & install dependencies

```powershell
cd D:\tomato-live
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

If PowerShell blocks activation scripts in your current session:

```powershell
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope Process
.\.venv\Scripts\Activate.ps1
```

### 2. Configure environment variables

Copy `.env.example` to `.env` and fill in your local values (never commit `.env`):

```powershell
Copy-Item .env.example .env
```

Generate a random 32+ character JWT secret:

```powershell
.\.venv\Scripts\python.exe -c "import secrets; print(secrets.token_urlsafe(48))"
```

Key variables (see `.env.example` for the full list):
- `DATABASE_URL`: `postgresql+asyncpg://DB_USER:DB_PASSWORD@localhost:5432/tomato_live`
- `REDIS_URL`: `redis://localhost:6379/0` *(tip: on Windows, use `127.0.0.1` if local Redis binds IPv4 only to avoid ~2s IPv6 fallback timeouts)*
- `JWT_SECRET_KEY`: random string, minimum 32 characters
- `PAYMENT_WEBHOOK_SECRET`: HMAC-SHA256 signing secret
- `EVAL_ACTORS_ENABLED`: `false` by default (`true` enables `POST /api/eval/actors`)
- `DISPATCH_WORKER_ENABLED`: `false` when running the standalone worker process
- `RATE_LIMIT_ENABLED`: `true` by default (`RATE_LIMIT_FAIL_MODE=open`, `RATE_LIMIT_TRUSTED_PROXY_COUNT=0`)
- `SURGE_DISPATCH_ENABLED`: `false` by default (Phase 10B surge-aware assignment)
- `ROUTE_BATCHING_ENABLED`: `false` by default (Phase 10C 2-order route batching)
- `SUPPORT_LLM_API_KEY`: optional (when unset, AI support uses `DeterministicMockLLMProvider` with `is_mock: true`)

### 3. Verify PostgreSQL and Redis

```powershell
# Confirm PostgreSQL service is running and create database if needed
Get-Service *postgres*
psql -U postgres -c "CREATE DATABASE tomato_live;"

# Start local Redis (adjust path to your installation; run from Redis folder so dump.rdb stays there)
Set-Location D:\tools\redis
.\redis-server.exe .\redis.windows.conf

# In a second PowerShell window, verify Redis responds
& D:\tools\redis\redis-cli.exe -h 127.0.0.1 -p 6379 PING
```

### 4. Run database migrations

```powershell
cd D:\tomato-live
.\.venv\Scripts\alembic upgrade head
.\.venv\Scripts\alembic current
```

### 5. Start the API server

```powershell
.\.venv\Scripts\uvicorn.exe app.main:app --host 127.0.0.1 --port 8000 --reload
```

Interactive OpenAPI docs: `http://127.0.0.1:8000/docs`

### 6. Start the async dispatch worker (separate PowerShell window)

```powershell
cd D:\tomato-live
.\.venv\Scripts\python.exe -m app.workers.dispatch_worker
```

*(Alternatively, for single-process local testing only, set `DISPATCH_WORKER_ENABLED=true` with a single Uvicorn worker.)*

---

## API Endpoint Reference

See [docs/api.md](docs/api.md) for complete schemas, status codes, and error envelopes.

| Method | Path | Auth |
| --- | --- | --- |
| `POST` | `/api/auth/register` | Public |
| `POST` | `/api/auth/login` | Public |
| `GET` | `/api/auth/me` | Bearer JWT |
| `POST` | `/api/eval/actors` | `EVAL_ACTORS_ENABLED=true` |
| `POST` | `/api/orders` | JWT (`CUSTOMER`) + `Idempotency-Key` |
| `GET` | `/api/orders/{id}` | JWT (owner / restaurant / assigned rider / `ADMIN`) |
| `POST` | `/api/orders/{id}/status` | JWT (role + ownership + assignment) |
| `GET` | `/api/orders/{id}/track` | JWT (owning `CUSTOMER` / `ADMIN`) — SSE |
| `POST` | `/api/payments/webhook` | HMAC `X-Signature: t=<unix>,v1=<hex>` |
| `PUT` | `/api/restaurants/{id}/location` | JWT (owning `RESTAURANT` / `ADMIN`) |
| `POST` | `/api/riders/{id}/location` | JWT (owning `RIDER` / `ADMIN`) |
| `GET` | `/api/riders/{id}/offers` | JWT (owning `RIDER` / `ADMIN`) — `{"offers": [{"offer_id", "order_id"}]}` |
| `POST` | `/api/riders/{id}/offers/{offerId}/accept` | JWT (owning `RIDER`) |
| `POST` | `/api/support/ask` | JWT (`CUSTOMER` / `ADMIN`) |
| `POST` | `/api/support/chat` | JWT (`CUSTOMER` / `ADMIN`) *(legacy alias)* |
| `GET` | `/health` | Public |
| `GET` | `/api/v1/health/live` | Public |
| `GET` | `/api/v1/health/ready` | Public |

### Roles & Ownership
- **`CUSTOMER`:** creates orders, cancels only in `PLACED`, views/tracks/asks AI support only for own orders.
- **`RESTAURANT`:** sets own pickup coordinates, transitions own orders `ACCEPTED`/`READY`, cancels before pickup.
- **`RIDER`:** updates own GPS location, lists/accepts own offers, views and transitions only assigned orders (`PICKED_UP` → `DELIVERED`).
- **`ADMIN`:** read/cancel/location management across resources; cannot self-register via `/api/auth/register`.

---

## Integration Examples

### Payment Webhook Signing (PowerShell + Python)

```powershell
.\.venv\Scripts\python.exe -c "import hashlib, hmac, json, time, urllib.request; secret = 'YOUR_CONFIGURED_WEBHOOK_SECRET'; body = json.dumps({'id':'evt_demo_1','type':'payment.succeeded','data':{'order_id':'ORDER_UUID','amount':499.0}}, separators=(',',':')).encode(); ts = int(time.time()); sig = hmac.new(secret.encode(), f'{ts}.'.encode() + body, hashlib.sha256).hexdigest(); req = urllib.request.Request('http://127.0.0.1:8000/api/payments/webhook', data=body, headers={'Content-Type':'application/json','X-Signature':f't={ts},v1={sig}'}); print(urllib.request.urlopen(req).read().decode())"
```

### SSE Live Tracking

```powershell
curl.exe -N -H "Authorization: Bearer YOUR_CUSTOMER_JWT" -H "Last-Event-ID: 0-0" http://127.0.0.1:8000/api/orders/ORDER_UUID/track
```

### AI Customer Support

```powershell
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/api/support/ask `
  -Headers @{ Authorization = "Bearer YOUR_CUSTOMER_JWT" } `
  -ContentType "application/json" `
  -Body '{"message": "Where is my order ORDER_UUID and why is it late?"}'
```

---

## Testing & Workload Simulator

Ensure local PostgreSQL and Redis are running before executing integration tests:

```powershell
# Full test suite (139 unit, API, concurrency, SSE, AI support, rate-limit, surge, batching & stress tests)
.\.venv\Scripts\python.exe -m pytest -v

# Reproducible 100-rider / 300-order / <=120s async dispatch workload with metrics output
.\.venv\Scripts\python.exe -m pytest tests/test_eval_workload.py -v -s --log-cli-level=WARNING

# Compile and migration checks
.\.venv\Scripts\python.exe -m compileall -q app alembic tests
.\.venv\Scripts\alembic check
```

### Historical Benchmark Results (Pre-Commit Tree for `e54a0d4`, Local Windows PG 17 + Redis 5.0.14.1)

The runs below executed against the identical working tree immediately before committing `e54a0d4` (not re-executed after committing):

- **Full regression suite:** **`139 passed in 383.10s (0:06:23)`** (`0` failed, `0` skipped).
- **100-rider / 300-order isolated workload — batching disabled (`ROUTE_BATCHING_ENABLED=false`):**
  - `disp_s = 31.75s`, `wall_s = 56.73s`, `delivered = 300/300`, `failed_jobs = 0`, `dup_acc = 0`, `max_peak_rider = 2`, `routes = 0`, `errors = []`.
- **100-rider / 300-order isolated workload — batching enabled (`ROUTE_BATCHING_ENABLED=true`):**
  - `disp_s = 39.17s`, `wall_s = 59.81s`, `delivered = 300/300`, `failed_jobs = 0`, `dup_acc = 0`, `max_peak_rider = 2`, `routes = 236` (`solo = 172`, `batched = 64`, `batched_orders = 128`), `stops = 600`, `max_orders_per_route = 2`, `avg = 1.27`, `errors = []`.
- **Dedicated 10-rider / 20-order batching workload (`ROUTE_BATCHING_ENABLED=true`):**
  - `elapsed_s = 6.63s`, `accepted = 20`, `routes = 10`, `batched = 10`, `orders_in_batched = 20`, `stops = 40`, `completed = 10`, `avg = 2.00`, `orders_with_eta_events = 20`.

---

## Security Considerations

- Zero hardcoded secrets in code or `.env.example`; `staging`/`production` fail fast if `DATABASE_URL`, `REDIS_URL`, `JWT_SECRET_KEY`, or `PAYMENT_WEBHOOK_SECRET` are missing.
- `CORS_ORIGINS=*` is rejected in `staging`/`production` and disables `allow_credentials` in local dev.
- Passwords hashed with Argon2id; dummy verification equalizes missing-email login timing.
- Webhooks verified over exact raw bytes with `hmac.compare_digest` **before** acquiring a DB session; secrets, raw bodies, and signatures are never logged.
- Parameterized SQLAlchemy queries throughout (no string-interpolated SQL).
- AI support enforces read-only tool allowlisting, SQL-level ownership predicates, `extra="forbid"`, tool-call caps, output secret redaction, and mutation-claim blocking.
- Distributed Redis-backed rate limiting (`RATE_LIMIT_ENABLED=true`, `RATE_LIMIT_FAIL_MODE=open`) protects sensitive and high-cost endpoints without blocking evaluator bursts; `RATE_LIMIT_TRUSTED_PROXY_COUNT` defaults to `0` so spoofed `X-Forwarded-For` headers are ignored unless explicitly enabled behind trusted reverse proxies.
- `POST /api/eval/actors` is strictly opt-in via `EVAL_ACTORS_ENABLED=false` (default).

---

## Evaluator Configuration

Set these environment variables on your evaluator deployment (never commit secret values):
- `APP_ENV=production`
- `LOG_FORMAT=json`
- `EVAL_ACTORS_ENABLED=true` *(disable after evaluation completes)*
- `PAYMENT_WEBHOOK_SECRET` *(configure to match the Round 2 evaluator signing secret)*
- `JWT_SECRET_KEY` *(random 32+ character string)*
- `DATABASE_URL` (`postgresql+asyncpg://...`), `REDIS_URL` (`redis://...` or `rediss://...`)

---

## Deployment

See [docs/deployment.md](docs/deployment.md) for non-Docker native Python deployment instructions (Railway, Render, Linux VM), URL/SSL gotchas, DB pool sizing, persistent TCP Redis requirements, and post-deploy smoke checks.

---

## Known Limitations

- `POST /api/eval/actors` uses best-effort compensating cleanup across PostgreSQL and Redis (not distributed 2PC against a hard `SIGKILL` mid-compensation) and is intentionally non-idempotent.
- Load-aware dispatch checks active/pending counts prior to insert; concurrent workers may briefly offer the same rider simultaneously (strictly enforced at acceptance by locks and DB uniqueness).
- Redis rider location/metadata keys have no TTL/pruning (negligible for single-city active fleets).
- AI support conversations live in Redis (`24h` TTL; lost on Redis eviction/restart); `OpenAICompatibleLLMProvider` is tested via `httpx.MockTransport` without a live external key.
- Distributed rate limiting defaults to `RATE_LIMIT_FAIL_MODE=open` (prioritizes availability if Redis drops, leaving endpoints temporarily unthrottled); `GET /api/auth/me`, `GET /api/orders/{id}`, and `PUT /api/restaurants/{id}/location` do not currently attach rate-limit dependencies.
- `SURGE_DISPATCH_ENABLED` and `ROUTE_BATCHING_ENABLED` default to `false`; enable explicitly after validating thresholds for your fleet.
- `requirements.txt` uses version ranges without a pinned lockfile; `ruff` / `pip-audit` are not installed in the local `.venv`.
- Single-host historical benchmark results do not replace sustained multi-host peak load testing at 50,000 orders/day.
