# Tomato Live — Database Schema & Migrations

PostgreSQL 17 is the authoritative source of truth. Schema changes are managed exclusively through async Alembic (`alembic/env.py`, `NullPool`).

## Migration History (Linear Chain)

| Revision | Down Revision | Summary |
| --- | --- | --- |
| `adab66b78364` | `None` | Create `users` and `orders` tables with role, status, payment, coordinate, and idempotency constraints |
| `7334715df573` | `adab66b78364` | Create `payment_webhook_events` table for durable webhook idempotency & auditing |
| `aa01e33319db` | `7334715df573` | Create `rider_profiles` table (`is_available`, `capacity` default `2`) |
| `0fd7a06b4313` | `aa01e33319db` | Create `dispatch_jobs` (outbox), `rider_offers`, and add `orders.assigned_rider_id` / `assigned_at` |
| `e04f019ef0a7` | `0fd7a06b4313` | Create `restaurant_profiles` (nullable pickup coordinates, backfilled honestly without fabricated coords) |
| `4e2dde8fceeb` *(head)* | `e04f019ef0a7` | Add composite `ix_orders_customer_created_at` and partial `ix_orders_restaurant_ready_unassigned` indexes |

## Entity Relationship Summary

```text
users (1) ──── (0..1) rider_profiles      [ON DELETE CASCADE]
users (1) ──── (0..1) restaurant_profiles [ON DELETE CASCADE]
users (1) ──── (0..N) orders              [customer_id, restaurant_id, assigned_rider_id: RESTRICT; cancelled_by_id: SET NULL]
orders (1) ─── (0..N) payment_webhook_events [order_id nullable: RESTRICT]
orders (1) ─── (0..1) dispatch_jobs       [order_id UNIQUE: CASCADE]
dispatch_jobs (1) ─── (0..N) rider_offers [dispatch_job_id, order_id: CASCADE; rider_id: RESTRICT]
```

All tables include `created_at` and `updated_at` (`TIMESTAMPTZ`, server-defaulted via `TimestampMixin`).

## Tables & Constraints

### `users`
- **PK:** `id` (`UUID`, `gen_random_uuid()`)
- **Columns:** `email` (`VARCHAR(320)`, unique, indexed), `full_name` (`VARCHAR(120)`), `password_hash` (`VARCHAR(255)`, Argon2id), `role` (`CUSTOMER | RESTAURANT | RIDER | ADMIN`, indexed), `is_active` (`BOOLEAN`, default `true`)
- **Checks:** non-blank `email`, non-blank `full_name`

### `rider_profiles`
- **PK / FK:** `user_id` → `users.id` (`ON DELETE CASCADE`)
- **Columns:** `is_available` (`BOOLEAN`, default `true`, indexed), `capacity` (`INTEGER`, default `2`)
- **Checks:** `capacity >= 1 AND capacity <= 20`
- **Note:** Represents availability *preference*. Effective online status requires `is_available = true` **and** a Redis location no older than `60s`.

### `restaurant_profiles`
- **PK / FK:** `user_id` → `users.id` (`ON DELETE CASCADE`)
- **Columns:** `pickup_latitude` (`NUMERIC(9,6)`, nullable), `pickup_longitude` (`NUMERIC(9,6)`, nullable), `pickup_address` (`VARCHAR(500)`, nullable)
- **Checks:** lat in `[-90, 90]`, lng in `[-180, 180]`, `(pickup_latitude IS NULL) = (pickup_longitude IS NULL)`, non-blank `pickup_address` if set

### `orders`
- **PK:** `id` (`UUID`, `gen_random_uuid()`)
- **Columns:** `customer_id`, `restaurant_id`, `assigned_rider_id` (nullable), `assigned_at` (nullable), `status` (`PLACED | ACCEPTED | READY | PICKED_UP | DELIVERED | CANCELLED`), `total` (`NUMERIC(12,2)`), `currency` (`CHAR(3)`, default `INR`), `payment_status` (`UNPAID | PAID | FAILED | REFUNDED`), `delivery_address` (`VARCHAR(500)`), `delivery_latitude` (`NUMERIC(9,6)`), `delivery_longitude` (`NUMERIC(9,6)`), `idempotency_key` (`VARCHAR(128)`), `request_fingerprint` (`VARCHAR(64)` SHA-256), `cancelled_by_id`, `cancellation_reason`
- **Unique:** `uq_orders_customer_idempotency_key (customer_id, idempotency_key)`
- **Checks:** `total > 0`, 3-letter uppercase `currency`, non-blank `delivery_address` & `idempotency_key`, WGS-84 lat/lng ranges
- **Indexes:**
  - Single-column: `customer_id`, `restaurant_id`, `assigned_rider_id`, `status`, `payment_status`, `created_at`
  - Composite: `ix_orders_customer_created_at (customer_id, created_at)` (recent customer order lookups)
  - Partial: `ix_orders_active_rider_assignments (assigned_rider_id) WHERE assigned_rider_id IS NOT NULL AND status IN ('READY', 'PICKED_UP')` (authoritative capacity counting)
  - Partial: `ix_orders_restaurant_ready_unassigned (restaurant_id, id) WHERE status = 'READY' AND payment_status = 'PAID' AND assigned_rider_id IS NULL` (requeue lookup when restaurant configures pickup coords)

### `payment_webhook_events`
- **PK:** `id` (`UUID`)
- **Columns:** `provider_event_id` (`VARCHAR(255)`), `event_type` (`VARCHAR(100)`, indexed), `order_id` (nullable FK → `orders.id`, indexed), `amount` (`NUMERIC(12,2)`, nullable), `payload_sha256` (`VARCHAR(64)`), `outcome` (`PROCESSED | IGNORED_ALREADY_PAID | IGNORED_UNSUPPORTED`, indexed), `provider_timestamp` (`BIGINT`)
- **Unique:** `uq_payment_webhook_events_provider_event_id (provider_event_id)`
- **Checks:** non-blank `provider_event_id`/`event_type`, `amount IS NULL OR amount > 0`, `char_length(payload_sha256) = 64`, `provider_timestamp > 0`
- **Indexes:** `ix_payment_webhook_events_created_at (created_at)`
- **Privacy:** Never stores raw webhook bodies, secrets, or signatures.

### `dispatch_jobs`
- **PK:** `id` (`UUID`)
- **Columns:** `order_id` (FK → `orders.id`, unique), `status` (`PENDING | AWAITING_OFFER | ASSIGNED | NO_RIDER_AVAILABLE | MISSING_RESTAURANT_LOCATION | CANCELLED`), `attempt_count` (`INT`, default `0`), `max_attempts` (`INT`, default `5`), `next_run_at` (`TIMESTAMPTZ`), `published_at` (`TIMESTAMPTZ`, nullable), `last_error` (`VARCHAR(255)`, nullable)
- **Unique:** `uq_dispatch_jobs_order_id (order_id)`
- **Checks:** `attempt_count >= 0`, `max_attempts >= 1`
- **Partial Indexes:**
  - `ix_dispatch_jobs_outbox_pending (next_run_at) WHERE status = 'PENDING' AND published_at IS NULL`
  - `ix_dispatch_jobs_active_next_run (status, next_run_at) WHERE status IN ('PENDING', 'AWAITING_OFFER')`

### `rider_offers`
- **PK:** `id` (`UUID`)
- **Columns:** `dispatch_job_id` (FK → `dispatch_jobs.id`, indexed), `order_id` (FK → `orders.id`, indexed), `rider_id` (FK → `users.id`), `status` (`PENDING | ACCEPTED | EXPIRED | REJECTED | CANCELLED`), `distance_km` (`NUMERIC(8,3)`), `expires_at` (`TIMESTAMPTZ`), `responded_at` (`TIMESTAMPTZ`, nullable)
- **Unique:** `uq_rider_offers_order_rider (order_id, rider_id)` (prevents repeatedly offering the same order to the same rider)
- **Partial Unique Indexes:**
  - `uq_rider_offers_one_pending_per_order (order_id) WHERE status = 'PENDING'`
  - `uq_rider_offers_one_accepted_per_order (order_id) WHERE status = 'ACCEPTED'`
- **Indexes:**
  - `ix_rider_offers_pending_expires_at (expires_at) WHERE status = 'PENDING'`
  - `ix_rider_offers_rider_status_created (rider_id, status, created_at)`

## Alembic Commands

```powershell
# Apply all migrations
.\.venv\Scripts\alembic upgrade head

# Check current revision
.\.venv\Scripts\alembic current

# Verify ORM models match database schema
.\.venv\Scripts\alembic check

# Revert one step (testing only)
.\.venv\Scripts\alembic downgrade -1
```
