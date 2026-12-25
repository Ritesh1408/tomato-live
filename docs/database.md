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
| `4e2dde8fceeb` | `e04f019ef0a7` | Add composite `ix_orders_customer_created_at` and partial `ix_orders_restaurant_ready_unassigned` indexes |
| `b78a6a63379d` | `4e2dde8fceeb` | Create `delivery_routes` and `route_stops` tables with status, range, sequence, and active-route constraints |
| `9c35d54a4a41` *(head)* | `b78a6a63379d` | Replace full `uq_route_stops_order_stop_type` unique constraint with partial unique index `uq_route_stops_active_order_stop_type` |

## Entity Relationship Summary

```text
users (1) ──── (0..1) rider_profiles      [ON DELETE CASCADE]
users (1) ──── (0..1) restaurant_profiles [ON DELETE CASCADE]
users (1) ──── (0..N) orders              [customer_id, restaurant_id, assigned_rider_id: RESTRICT; cancelled_by_id: SET NULL]
users (1) ──── (0..N) delivery_routes     [rider_id: RESTRICT]
orders (1) ─── (0..N) payment_webhook_events [order_id nullable: RESTRICT]
orders (1) ─── (0..1) dispatch_jobs       [order_id UNIQUE: CASCADE]
dispatch_jobs (1) ─── (0..N) rider_offers [dispatch_job_id, order_id: CASCADE; rider_id: RESTRICT]
delivery_routes (1) ─── (0..N) route_stops [route_id: CASCADE]
orders (1) ─── (0..N) route_stops         [order_id: CASCADE]
```

All tables except `route_stops` include `created_at` and `updated_at` (`TIMESTAMPTZ`, server-defaulted via `TimestampMixin`). `route_stops` records `created_at` and nullable `completed_at`.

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

### `delivery_routes` *(migration `b78a6a63379d`)*
- **PK:** `id` (`UUID`, `gen_random_uuid()`)
- **Columns:** `rider_id` (FK → `users.id`, `ON DELETE RESTRICT`), `status` (`ACTIVE | COMPLETED | CANCELLED`, default `ACTIVE`), `origin_mode` (`SINGLE | BATCHED`, default `SINGLE`), `completed_at` (`TIMESTAMPTZ`, nullable), `created_at`, `updated_at`
- **Checks:** `ck_delivery_routes_completed_at_matches_status` (`status = 'ACTIVE' AND completed_at IS NULL` OR `status IN ('COMPLETED', 'CANCELLED') AND completed_at IS NOT NULL`)
- **Partial Unique Index:** `uq_delivery_routes_one_active_per_rider (rider_id) WHERE status = 'ACTIVE'`
- **Index:** `ix_delivery_routes_rider_status (rider_id, status)`

### `route_stops` *(migrations `b78a6a63379d`, `9c35d54a4a41`)*
- **PK:** `id` (`UUID`, `gen_random_uuid()`)
- **Columns:** `route_id` (FK → `delivery_routes.id`, `ON DELETE CASCADE`), `order_id` (FK → `orders.id`, `ON DELETE CASCADE`), `stop_type` (`PICKUP | DROPOFF`), `sequence` (`INTEGER`), `status` (`PENDING | COMPLETED | CANCELLED`, default `PENDING`), `latitude` (`NUMERIC(9,6)`), `longitude` (`NUMERIC(9,6)`), `created_at`, `completed_at` (`TIMESTAMPTZ`, nullable)
- **Unique Constraint:** `uq_route_stops_route_sequence (route_id, sequence)`
- **Partial Unique Index (`9c35d54a4a41`):** `uq_route_stops_active_order_stop_type (order_id, stop_type) WHERE status IN ('PENDING', 'COMPLETED')`
  - Replaces the original full `UniqueConstraint("order_id", "stop_type")` (`uq_route_stops_order_stop_type`) so cancelled historical stops remain preserved while allowing reassignment to insert fresh `PENDING` stops.
  - Because `PICKUP` + `COMPLETED` remains inside the partial index, a post-pickup cancelled order still cannot record a second `PICKUP` stop, while application capacity checks (`status = 'PENDING'` OR `(stop_type = 'DROPOFF' AND status = 'COMPLETED')`) release route batching capacity cleanly.
- **Checks:**
  - `ck_route_stops_sequence_positive` (`sequence >= 1`)
  - `ck_route_stops_latitude_range` (`latitude >= -90 AND latitude <= 90`)
  - `ck_route_stops_longitude_range` (`longitude >= -180 AND longitude <= 180`)
  - `ck_route_stops_completed_at_matches_status` (`PENDING` ↔ `completed_at IS NULL`; `COMPLETED`/`CANCELLED` ↔ `completed_at IS NOT NULL`)
- **Indexes:**
  - `ix_route_stops_route_status_seq (route_id, status, sequence)`
  - `ix_route_stops_order_id (order_id)`

## Current Head & Downgrade Warnings

Current Alembic head: **`9c35d54a4a41 (head)`**.

> **Warning — Do not downgrade a populated database without understanding constraint and data-loss impacts:**
> - Downgrading `9c35d54a4a41` re-creates the full unique constraint `uq_route_stops_order_stop_type` and will **fail** if historical `CANCELLED` stops coexist with reassigned stops for the same `(order_id, stop_type)`.
> - Downgrading `b78a6a63379d` executes `DROP TABLE route_stops` and `DROP TABLE delivery_routes`, permanently destroying all route and stop history.
> - Downgrading `e04f019ef0a7` rewrites `MISSING_RESTAURANT_LOCATION` dispatch jobs to `NO_RIDER_AVAILABLE` and drops `restaurant_profiles`.

## Alembic Commands

```powershell
# Apply all migrations (reaches 9c35d54a4a41 head)
.\.venv\Scripts\alembic upgrade head

# Check current revision
.\.venv\Scripts\alembic current

# Verify ORM models match database schema
.\.venv\Scripts\alembic check

# Revert one step (disposable/empty test databases only — see warning above)
.\.venv\Scripts\alembic downgrade -1
```
