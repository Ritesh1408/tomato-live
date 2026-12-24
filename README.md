# Tomato Live

Backend-only food delivery dispatch and live tracking system built with **FastAPI**, **PostgreSQL** (`SQLAlchemy 2.x async` + `asyncpg`), **Redis** (`redis.asyncio`), **Alembic**, and **Pydantic v2**.

> **Current Phase:** Project Foundation only. Dispatch, payments, and AI support are intentionally not implemented yet.

---

## Project Structure

```text
D:\tomato-live\
├── app\
│   ├── main.py                  # FastAPI app factory, lifespan, middleware, router wiring
│   ├── api\
│   │   ├── deps.py              # Shared async FastAPI dependencies (DB session, Redis, services)
│   │   ├── errors.py            # AppError hierarchy and unified JSON error handlers
│   │   ├── router.py            # Root router (/health + versioned API prefix)
│   │   └── v1\
│   │       ├── router.py        # v1 router aggregator
│   │       └── health.py        # /api/v1/health/live and /api/v1/health/ready
│   ├── core\
│   │   ├── config.py            # Pydantic v2 BaseSettings (no hardcoded credentials)
│   │   ├── database.py          # SQLAlchemy 2.x async engine and session factory
│   │   ├── logging.py           # Text/JSON logging with request-ID correlation
│   │   └── redis.py             # Async Redis client factory and ping helper
│   ├── models\
│   │   └── base.py              # DeclarativeBase (naming conventions) and TimestampMixin
│   ├── schemas\
│   │   ├── common.py            # ErrorResponse, ErrorBody, ErrorDetail
│   │   └── health.py            # LivenessResponse, ReadinessResponse, DependencyHealth
│   ├── repositories\            # Persistence layer boundary (upcoming phases)
│   ├── services\
│   │   └── health_service.py    # Liveness and concurrent readiness probe logic
│   ├── workers\                 # Background workers boundary (upcoming phases)
│   └── integrations\            # External service clients boundary (upcoming phases)
├── alembic\
│   ├── env.py                   # Async Alembic environment reading Settings + Base.metadata
│   ├── script.py.mako
│   └── versions\
├── tests\
│   ├── conftest.py
│   ├── test_config.py
│   ├── test_errors.py
│   └── test_health.py
├── alembic.ini
├── pyproject.toml
├── requirements.txt
├── .env.example
└── .gitignore
```

---

## Prerequisites (Windows)

- **Python 3.12+** (verified workspace venv: Python 3.12.7)
- **PostgreSQL** installed locally as a Windows service (no Docker)
- **Redis** installed locally (e.g., native Windows build or local Redis service; no Docker)

---

## Local Setup (Windows PowerShell)

### 1. Open the repository and activate the virtual environment

```powershell
cd D:\tomato-live
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

If PowerShell blocks script execution for the current session:

```powershell
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope Process
.\.venv\Scripts\Activate.ps1
```

### 2. Upgrade `pip` and install dependencies

```powershell
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### 3. Configure environment variables

Copy `.env.example` to `.env` and fill in your local PostgreSQL and Redis connection details:

```powershell
Copy-Item .env.example .env
```

Key variables in `.env`:

- `DATABASE_URL`: must use `postgresql+asyncpg://...` (no credentials are hardcoded in source code).
- `REDIS_URL`: must use `redis://...` or `rediss://...`.
- `LOG_LEVEL`: `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL`.
- `LOG_FORMAT`: `text` (recommended locally) or `json` (structured logs).
- `CORS_ORIGINS`: comma-separated origins (or JSON array); leave empty to disable CORS.

### 4. Verify local PostgreSQL and Redis services

Check running services (run in an elevated PowerShell window if access is denied):

```powershell
Get-Service *postgres*, *redis*
```

Ensure a database matching `DATABASE_URL` exists in PostgreSQL, e.g.:

```powershell
psql -U postgres -c "CREATE DATABASE tomato_live;"
```

Verify Redis responds:

```powershell
redis-cli ping
```

*(If `psql` or `redis-cli` are not on your `PATH`, invoke them from their installation `bin` directory or add them to your Windows `PATH`.)*

---

## Running the API

Start the development server with auto-reload:

```powershell
uvicorn app.main:app --host 127.0.0.1 --port 8000 --reload
```

Endpoints available in this foundation phase:

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/health` | Lightweight top-level liveness check |
| `GET` | `/api/v1/health/live` | Liveness probe (no external I/O) |
| `GET` | `/api/v1/health/ready` | Readiness probe (checks PostgreSQL & Redis; returns `200` or `503`) |
| `GET` | `/docs` | Interactive OpenAPI (Swagger) UI |
| `GET` | `/redoc` | ReDoc API documentation |

---

## Database Migrations (Alembic)

`alembic.ini` intentionally contains no credentials. `alembic\env.py` reads `DATABASE_URL` from `.env` / environment variables and runs asynchronously via `asyncpg`.

```powershell
# Inspect current migration state
alembic current

# Create a new autogenerated migration once ORM models are added
alembic revision --autogenerate -m "describe change"

# Apply migrations
alembic upgrade head
```

---

## Running Tests

```powershell
pytest
```

The foundation test suite uses `httpx.AsyncClient` with `ASGITransport` and does not require live PostgreSQL or Redis instances.

---

## Error Response Contract

All error responses (`AppError`, HTTP errors such as `404`/`405`, `422` validation errors, and unexpected `500` errors) share a single JSON envelope and include an `X-Request-ID` header:

```json
{
  "error": {
    "code": "VALIDATION_ERROR",
    "message": "Request validation failed.",
    "details": [
      {
        "field": "body.count",
        "message": "Input should be a valid integer, unable to parse string as an integer",
        "type": "int_parsing"
      }
    ],
    "request_id": "a1b2c3d4e5f6..."
  }
}
```
