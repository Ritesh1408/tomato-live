# Tomato Live — Deployment Guide (No Docker)

Tomato Live runs as a standard native Python 3.12+ backend (FastAPI + async SQLAlchemy 2.x + PostgreSQL + Redis 5.0+) with **no Docker or Docker Compose**.

> **Status note:** No live production deployment URL is configured yet. Follow the checklist below to deploy to your chosen host.

## Recommended Architecture

Run four cleanly separated components on private networking:

1. **Managed PostgreSQL** (14–17; run `alembic upgrade head` before starting traffic).
2. **Persistent TCP Redis / Valkey** (Redis 5.0+ compatible, with AOF/RDB persistence enabled so dispatch streams and tracking history survive restarts; **avoid command-capped serverless free tiers**, because `dispatch_worker` polls Redis every `DISPATCH_POLL_INTERVAL_SECONDS` continuously — approximately `259,200` commands/day even while idle at 1-second polling and 3 Redis commands per tick, plus surge snapshot refreshes every `10s` when `SURGE_DISPATCH_ENABLED=true` and 1 Lua call per rate-limited check, or 2 on `POST /api/auth/login`: `auth_login_ip` + `auth_login_email`).
3. **Web Service (API)** — always-on (sleeping free tiers drop SSE connections and delay evaluator calls); set `DISPATCH_WORKER_ENABLED=false` so only the dedicated worker polls the outbox:
   ```bash
   uvicorn app.main:app --host 0.0.0.0 --port $PORT --proxy-headers --timeout-graceful-shutdown 15
   ```
   *(Multiple API workers `--workers > 1` are safe when `DISPATCH_WORKER_ENABLED=false`, because each process runs its own Redis Pub/Sub `OrderTrackingHub` listener.)*
4. **Background Worker Service** — separate process sharing the same env vars:
   ```bash
   python -m app.workers.dispatch_worker
   ```

*(Budget single-process option: `--workers 1` with `DISPATCH_WORKER_ENABLED=true`. Never run `--workers > 1` with `DISPATCH_WORKER_ENABLED=true`, as each worker spawns its own polling loop and DB pool.)*

## Platform Options

| Platform | Fit | Notes |
| --- | --- | --- |
| **Railway** (Railpack/Nixpacks) | Recommended | Native Python web + worker + managed PG + persistent TCP Redis in one project |
| **Render** (native Python Starter+) | Recommended | Always-on web + background worker + Render Postgres + Render Key Value; avoid sleeping Free tier |
| **Linux VM** (EC2 / DigitalOcean / Lightsail) | Good | `systemd` units for `uvicorn` and `dispatch_worker` behind Nginx/Caddy (`proxy_buffering off` for SSE) |

*Note on Cloudflare Python Workers:* Not recommended without a rewrite — `SQLAlchemy[asyncio]` relies on `greenlet` (unsupported in Pyodide/WASM), global `app.state` pools violate isolate request isolation, Argon2id defaults consume 64 MiB of the 128 MiB isolate ceiling, and continuous worker loops cannot run inside request-driven Workers. Cloudflare DNS/WAF/CDN/Tunnel works great **in front** of a native Python host.

## Pre-Deploy Database Migration

```bash
alembic upgrade head
alembic current   # expect 9c35d54a4a41 (head)
```

> **Downgrade warning:** Do not run `alembic downgrade` against a populated production database without reviewing [docs/database.md](database.md#current-head--downgrade-warnings) (`b78a6a63379d` drops route tables, and `9c35d54a4a41` downgrade fails if historical `CANCELLED` stops coexist with reassigned stops).

### Critical Managed PostgreSQL URL Gotchas
- `DATABASE_URL` **must** start with `postgresql+asyncpg://` (convert `postgres://` or `postgresql://` provided by your host).
- `asyncpg` uses `?ssl=require` (not `?sslmode=require`). There is no separate `DB_SSL` environment variable.
- Size `DB_POOL_SIZE` (default `10`) + `DB_MAX_OVERFLOW` (default `20`) to stay below your Postgres plan's `max_connections` across API + worker processes (e.g., `DB_POOL_SIZE=5`, `DB_MAX_OVERFLOW=5` on small hobby DBs).

## Required Environment Variables (Names Only)

When `APP_ENV=production` or `APP_ENV=staging`, startup fails fast if any of these four are missing:

| Variable | Notes |
| --- | --- |
| `DATABASE_URL` | `postgresql+asyncpg://...` (`?ssl=require` if SSL-enforced) |
| `REDIS_URL` | `redis://...` or `rediss://...` (persistent TCP Redis/Valkey) |
| `JWT_SECRET_KEY` | Random secret, **minimum 32 characters** |
| `PAYMENT_WEBHOOK_SECRET` | HMAC-SHA256 webhook secret (no 32-char minimum) |

### Recommended Production / Evaluator Flags

| Variable | Value | Purpose |
| --- | --- | --- |
| `APP_ENV` | `production` | Enables strict secret/URL validation and forbids wildcard `CORS_ORIGINS=*` |
| `DEBUG` | `false` | Disables debug mode |
| `LOG_FORMAT` | `json` | Single-line structured JSON logs with `request_id` |
| `DISPATCH_WORKER_ENABLED` | `false` on API | Run dedicated `python -m app.workers.dispatch_worker` |
| `EVAL_ACTORS_ENABLED` | `true` *(eval only)* | Enables `POST /api/eval/actors`; set `false` after evaluation |
| `CORS_ORIGINS` | explicit origins or empty | `*` is rejected in `staging`/`production` |
| `RATE_LIMIT_ENABLED` | `true` *(default)* | Enables Redis 5.0 Lua token-bucket limiting |
| `RATE_LIMIT_FAIL_MODE` | `open` *(default)* or `closed` | `open` allows requests if Redis drops; `closed` returns `503 RATE_LIMITER_UNAVAILABLE` |
| `RATE_LIMIT_TRUSTED_PROXY_COUNT` | exact hop count (`0` default) | Number of trusted reverse proxies appending to `X-Forwarded-For` (see below) |
| `SURGE_DISPATCH_ENABLED` | `false` *(default)* | Opt-in Phase 10B surge-aware dispatch (`0.02°` grid, `30s` TTL) |
| `ROUTE_BATCHING_ENABLED` | `false` *(default)* | Opt-in Phase 10C 2-order route batching |
| `SUPPORT_LLM_API_KEY` | optional | Unset → explicit mock provider (`is_mock: true`); set → OpenAI-compatible HTTP provider *(tested locally via `httpx.MockTransport`, not a live key)* |

### Configuring `RATE_LIMIT_TRUSTED_PROXY_COUNT`

`extract_client_ip()` (`app/core/rate_limiter.py`) ignores `X-Forwarded-For` when `RATE_LIMIT_TRUSTED_PROXY_COUNT=0` (default) to prevent IP spoofing. When positive (`1..10`), it takes the `trusted_proxy_count`-th entry from the **right** of the combined `X-Forwarded-For` header chain (falling back to the direct socket host if the chain is shorter or not a valid IP):

- **`0`:** Direct client connection (local dev, no reverse proxy).
- **`1`:** Single trusted reverse proxy in front of Uvicorn (e.g., Railway edge, Render edge, or a single Nginx/Caddy server).
- **`2`:** Two trusted hops (e.g., Cloudflare CDN → Nginx/platform load balancer → Uvicorn).

> Leaving `RATE_LIMIT_TRUSTED_PROXY_COUNT=0` behind a proxy groups **all** external users under the proxy's IP for IP-keyed buckets (`auth_login_ip`, `auth_register`, `payment_webhook`, `payment_webhook_invalid`, `eval_actors`). Setting it **higher** than your real trusted hop count lets clients spoof their rate-limit IP.

### Rate-Limit Failure Mode (`RATE_LIMIT_FAIL_MODE`)

- **`open` (default):** Prioritizes API availability during a Redis outage (requests pass through without `X-RateLimit-*` headers and warnings are logged).
- **`closed`:** Prioritizes strict throttling protection during a Redis outage (`503 SERVICE_UNAVAILABLE`, `code = "RATE_LIMITER_UNAVAILABLE"`).

For Round 2 evaluation deployments, configure `PAYMENT_WEBHOOK_SECRET` in the platform secret manager to match the evaluator's signing secret (never commit it to Git).

## Health & Post-Deploy Smoke Checklist

1. `GET /health` → `200 {"status": "ok"}` (liveness).
2. `GET /api/v1/health/ready` → `200` with `database: up` and `redis: up`.
3. `GET /docs` and `GET /openapi.json` → `200`.
4. Confirm worker logs `dispatch_worker_started`.
5. Run one evaluator smoke cycle (actors → order → webhook → `READY` → offers → accept → SSE `/track` → `DELIVERED` → `/api/support/ask`).
6. Disable `EVAL_ACTORS_ENABLED=false` once evaluation ends.

## Python Version & Dependencies

- Target **Python 3.12** (tested locally on `3.12.7`).
- Install via `pip install -r requirements.txt` (includes `httpx`, required at runtime by `app/integrations/llm_provider.py`). Note that `requirements.txt` uses version ranges without a pinned lockfile; run a dependency audit before exposing publicly.
- Configure platform health check path to `/api/v1/health/ready` (or `/health` for fast liveness checks).
- **No Docker or Docker Compose** is used for local or documented deployments.
