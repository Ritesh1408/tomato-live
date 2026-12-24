# Tomato Live — Deployment Guide (No Docker)

Tomato Live runs as a standard native Python 3.12+ backend (FastAPI + async SQLAlchemy 2.x + PostgreSQL + Redis 5.0+) with **no Docker or Docker Compose**.

> **Status note:** No live production deployment URL is configured yet. Follow the checklist below to deploy to your chosen host.

## Recommended Architecture

Run four cleanly separated components on private networking:

1. **Managed PostgreSQL** (14–17; run `alembic upgrade head` before starting traffic).
2. **Persistent TCP Redis / Valkey** (Redis 5.0+ compatible; **avoid command-capped serverless free tiers**, because `dispatch_worker` polls Redis every `DISPATCH_POLL_INTERVAL_SECONDS` continuously — approximately 259,200 commands/day even while idle at 1-second polling and 3 Redis commands per tick).
3. **Web Service (API)** — always-on (sleeping free tiers drop SSE connections and delay evaluator calls):
   ```bash
   uvicorn app.main:app --host 0.0.0.0 --port $PORT --proxy-headers --timeout-graceful-shutdown 15
   ```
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
alembic current
```

### Critical Managed PostgreSQL URL Gotchas
- `DATABASE_URL` **must** start with `postgresql+asyncpg://` (convert `postgres://` or `postgresql://` provided by your host).
- `asyncpg` uses `?ssl=require` (not `?sslmode=require`).
- Size `DB_POOL_SIZE` + `DB_MAX_OVERFLOW` to stay below your Postgres plan's `max_connections` across API + worker (e.g., `DB_POOL_SIZE=5`, `DB_MAX_OVERFLOW=5` on small hobby DBs).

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
| `SUPPORT_LLM_API_KEY` | optional | Unset → explicit mock provider (`is_mock: true`); set → OpenAI-compatible HTTP provider |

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
- Install via `pip install -r requirements.txt` (includes `httpx`, which is required at runtime by `app/integrations/llm_provider.py`).
- Configure platform health check path to `/api/v1/health/ready` (or `/health` for fast liveness checks).
