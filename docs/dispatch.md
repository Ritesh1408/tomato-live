# Tomato Live — Dispatch, Concurrency & Recovery Walkthrough

This guide covers the concurrency, locking, expiration, recovery, surge-aware assignment, and route-batching mechanisms implemented in `app/services/dispatch_service.py`, `app/services/surge_service.py`, `app/services/route_batching.py`, `app/repositories/dispatch_repository.py`, `app/repositories/route_repository.py`, `app/repositories/dispatch_queue.py`, `app/repositories/rider_location_repository.py`, and `app/workers/dispatch_worker.py`.

## 1. Transactional Outbox (Zero Lost Dispatches)

1. When a paid order transitions to `READY` in `OrderService.update_order_status()`, the `dispatch_jobs` row (`status = PENDING, published_at = NULL`) is inserted **inside the exact same PostgreSQL transaction** via `ON CONFLICT (order_id) DO NOTHING`.
2. Duplicate `READY` transitions cannot create duplicate dispatch jobs (`uq_dispatch_jobs_order_id`).
3. After commit, the API attempts a best-effort `XADD` fast-path publish to `{prefix}:dispatch:stream`. If the API crashes or Redis is temporarily down, `published_at` remains `NULL` and the worker's `relay_pending_jobs()` (`SELECT ... FOR UPDATE SKIP LOCKED` over `ix_dispatch_jobs_outbox_pending`) reliably republishes it.
4. `{prefix}:dispatch:stream` uses approximate `MAXLEN ~ 50,000` (`DISPATCH_STREAM_MAXLEN`) so Redis memory stays bounded at 50k+ orders/day while PostgreSQL remains durable.

## 2. Worker Cycle & Crash Recovery

`DispatchWorker.run_once()` executes four steps per cycle:
1. **`sweep_expired_offers()`:** Locks orders with overdue `PENDING` offers (`expires_at <= db_now`), marks them `EXPIRED`, resets `dispatch_jobs` to `PENDING` (`published_at = NULL`), and schedules immediate redispatch. Worker restarts never strand expired offers.
2. **`relay_pending_jobs()`:** Publishes due unpublished outbox rows using `SKIP LOCKED`.
3. **`reclaim_idle_messages()`:** Uses Redis 5.0-compatible `XPENDING` + `XCLAIM` to reclaim unacknowledged messages idle for `>= DISPATCH_STREAM_CLAIM_IDLE_MS` (`30,000ms` default) after a consumer crash.
4. **`read_batch()`:** Reads new consumer-group messages (`XREADGROUP`), processes each idempotently inside `DispatchService.process_dispatch_job()`, and sends `XACK` only after DB commit succeeds.

## 3. Redis GEO & 60-Second Freshness

- Riders send updates to `POST /api/riders/{id}/location`. `RiderLocationRepository.update_location()` uses `WATCH meta_key` + `MULTI/EXEC` to update three keys atomically:
  - `{prefix}:riders:locations` (`GEOADD` with **longitude first, latitude second**; polar latitudes clamped to `±85.05112878`)
  - `{prefix}:riders:last_seen` (`ZADD` with server UTC epoch float)
  - `{prefix}:riders:meta:{rider_id}` (`HSET` with exact WGS-84 coordinates; deletes `accuracy` if omitted)
- Strictly older timestamps are ignored (monotonic out-of-order protection).
- Riders silent for **> 60 seconds** (`RIDER_LOCATION_FRESHNESS_SECONDS`) are effectively offline and excluded from dispatch.
- Dispatch searches around the **restaurant's pickup coordinates** (`restaurant_profiles`), never delivery coordinates. If pickup coordinates are missing, the job moves to `MISSING_RESTAURANT_LOCATION`; when the restaurant later saves coordinates via `PUT /api/restaurants/{id}/location`, eligible `READY` paid unassigned jobs are atomically requeued to `PENDING`.

## 4. Escalating Candidate Selection & Load Awareness

Because Redis 5.0 `GEORADIUS` has no `OFFSET`, `iter_nearby_fresh_rider_batches()` expands `COUNT` iteratively (`50 → 200 → 800 → 3200 → 5000 cap`) and deduplicates previously seen members so closer stale/unavailable/full riders never hide eligible riders farther away within `DISPATCH_RADIUS_KM` (`5.0 km`).

For each batch:
1. Already-offered riders (`uq_rider_offers_order_rider`) are skipped so no rider is repeatedly offered the same order.
2. Availability, active `RIDER` role, and capacity are confirmed in **PostgreSQL** (never trusting cached Redis flags).
3. Active assignments (`READY` + `PICKED_UP`) and unexpired `PENDING` offers are batch-counted.
4. Eligible candidates (`active_count < effective_cap`, where `effective_cap = max_batch_size(profile.capacity, route_max_orders)` if `ROUTE_BATCHING_ENABLED=true`, else `profile.capacity`) are ranked by `(total_load, same_rest_penalty, fair_distance, distance_km, str(rider_id))` where `total_load = active_count + pending_count`.
   - `same_rest_penalty` is `0` for solo riders and same-restaurant batches, `1` for nearby-restaurant batches.
   - `fair_distance` equals `distance_km` when surge ranking is inactive, or `distance_km - idle_bonus_km` (floored at `0.0`) when `SURGE_DISPATCH_ENABLED=true` with a valid snapshot.
   - Idle/under-loaded riders (`total_load < effective_cap`) are preferred immediately, eliminating head-of-line blocking during bursts (e.g., 300 simultaneous orders at 1 restaurant across 100 riders).
   - If all eligible riders within the radius already have pending offers saturating remaining capacity, dispatch falls back to an eligible rider with `active_count < effective_cap`.

## 5. Double-Assignment & Capacity Guarantees

Global deadlock-free lock order:
```text
orders (FOR NO KEY UPDATE)  →  rider_profiles  →  dispatch_jobs  →  rider_offers  →  delivery_routes  →  route_stops
```

`OrderRepository.get_by_id_for_update()` uses PostgreSQL `FOR NO KEY UPDATE` (safe because `orders.id` is never mutated). This still serializes all mutations on the order row while allowing child `route_stops` foreign-key validation checks during concurrent route resequencing without deadlocking.

`DispatchService.accept_offer()` atomically:
1. Resolves `(order_id, rider_id)` via non-locking scalar query (never pollutes the ORM identity map) and fetches the rider GPS snapshot best-effort *before* acquiring DB locks.
2. Locks `orders` (`FOR NO KEY UPDATE`), `rider_profiles`, `dispatch_jobs`, and `rider_offers` (`FOR UPDATE`, `populate_existing=True`).
3. Re-reads PostgreSQL server time (`SELECT now()`).
4. Revalidates: offer is `PENDING`, `expires_at > db_now` (else marks `EXPIRED`, requeues job, returns `409 OFFER_EXPIRED`), order is `READY` and `PAID` and unassigned, rider is active & `is_available = true`.
5. When `ROUTE_BATCHING_ENABLED=true`, locks `delivery_routes` → `route_stops` (if active), checks `active_count < effective_cap` and non-cancelled route order count, reads active orders non-locking to avoid sibling deadlocks, and revalidates batch compatibility (raising `409 BATCH_INCOMPATIBLE` and requeuing without route writes if incompatible).
6. Assigns `order.assigned_rider_id`, sets `offer.status = ACCEPTED`, cancels any competing `PENDING` offers, marks `dispatch_jobs.status = ASSIGNED`, persists route/stop changes in the same transaction, and commits.

Defense-in-depth PostgreSQL constraints enforce invariants even under arbitrary concurrency:
- `uq_rider_offers_one_pending_per_order`
- `uq_rider_offers_one_accepted_per_order`
- `uq_rider_offers_order_rider`
- `uq_dispatch_jobs_order_id`
- `uq_delivery_routes_one_active_per_rider`
- `uq_route_stops_route_sequence`
- `uq_route_stops_active_order_stop_type` (`WHERE status IN ('PENDING', 'COMPLETED')`)

Acceptance deliberately keeps `order.status == READY` so physical pickup (`PICKED_UP`) remains a distinct step.

## 6. 30-Second Offer Expiration & Late Acceptance

- Offers expire `DISPATCH_OFFER_TIMEOUT_SECONDS` (`30s` default) after PostgreSQL `now()`.
- Late acceptance returns `409 OFFER_EXPIRED`, transitions the offer to `EXPIRED`, resets `dispatch_jobs` to `PENDING`, and triggers fast-path redispatch to the next eligible rider.
- If no eligible riders remain after `DISPATCH_MAX_ATTEMPTS` (`5`), the job reaches terminal `NO_RIDER_AVAILABLE` (surfaced cleanly by AI delay classification).
- Cancelling a `READY` order cancels `PENDING`, `AWAITING_OFFER`, or `MISSING_RESTAURANT_LOCATION` dispatch jobs and cancels pending offers.

## 7. Surge-Aware Assignment (Phase 10B)

Disabled by default (`SURGE_DISPATCH_ENABLED=false`). When enabled, `DispatchWorker.refresh_surge_once()` computes local spatial demand (paid, `READY`, unassigned orders by restaurant pickup cell) vs. supply (fresh, available riders with remaining capacity) every `SURGE_REFRESH_INTERVAL_SECONDS` (`10.0s`) and writes Redis hash snapshots (`{prefix}:surge:cell:{row}:{col}`) with `TTL = SURGE_SNAPSHOT_TTL_SECONDS` (`30s`).

- **Tiers & radius expansion:** `ratio = demand / max(supply, 1)` (`0.0` when `demand == 0`):
  - `NORMAL`: `ratio < 1.0` → multiplier `1.0`
  - `ELEVATED`: `ratio >= 1.0` → multiplier `1.25`
  - `HIGH`: `ratio >= 2.0` → multiplier `1.5`
  - Effective search radius = `min(SURGE_MAX_RADIUS_KM, DISPATCH_RADIUS_KM * multiplier)` (default cap `10.0 km`).
- **Rider fairness:** after each offer commits, `{prefix}:riders:last_offered` records the UTC epoch best-effort (Redis failure never fails offer persistence). During ranking, `compute_fair_distance_km()` subtracts `min(SURGE_IDLE_BONUS_CAP_KM, idle_minutes * SURGE_IDLE_BONUS_KM_PER_MIN)` (never negative); riders with no previous timestamp receive the full bonus cap (`0.75 km`).
- **Waiting-order priority (starvation prevention):** outbox relay scores `age_boost + surge_boost`, where `age_boost = min(SURGE_ORDER_AGE_BOOST_CAP, wait_minutes * SURGE_ORDER_AGE_BOOST_PER_MIN)` (`cap 5.0`) and `surge_boost` is `0.0` (`NORMAL`), `1.0` (`ELEVATED`), or `2.0` (`HIGH`).
- **Fallback behavior:** missing, stale, malformed, unconfigured, or failing Redis snapshots fall back automatically to baseline dispatch (`DISPATCH_RADIUS_KM=5.0`, `ranking_mode="baseline"`).
- **Known minor nuance:** `SurgeService.refresh_snapshots()` checks `active_count >= profile.capacity` rather than `min(profile.capacity, route_max_orders)` when `ROUTE_BATCHING_ENABLED=true` and `rider.capacity > 2`.

| Setting | Default |
| --- | --- |
| `SURGE_DISPATCH_ENABLED` | `false` |
| `SURGE_CELL_SIZE_DEG` | `0.02` |
| `SURGE_SNAPSHOT_TTL_SECONDS` | `30` |
| `SURGE_REFRESH_INTERVAL_SECONDS` | `10.0` |
| `SURGE_ELEVATED_RATIO_THRESHOLD` / `SURGE_HIGH_RATIO_THRESHOLD` | `1.0` / `2.0` |
| `SURGE_ELEVATED_MULTIPLIER` / `SURGE_HIGH_MULTIPLIER` | `1.25` / `1.5` |
| `SURGE_MAX_RADIUS_KM` | `10.0` |
| `SURGE_IDLE_BONUS_KM_PER_MIN` / `SURGE_IDLE_BONUS_CAP_KM` | `0.05` / `0.75` |
| `SURGE_ORDER_AGE_BOOST_PER_MIN` / `SURGE_ORDER_AGE_BOOST_CAP` | `1.0` / `5.0` |

## 8. Route Batching (Phase 10C)

Disabled by default (`ROUTE_BATCHING_ENABLED=false`). Allows one rider to carry up to **`2` compatible orders** on a persistent `delivery_routes` record with ordered `route_stops` (`PICKUP` and `DROPOFF`).

- **Capacity cap:** `max_batch_size(rider_capacity, ROUTE_MAX_ORDERS) = max(0, min(rider_capacity, configured_max, 2))` (hard-capped at `2`).
- **Eligibility rules (`evaluate_batch_compatibility()`):**
  - Candidate must be `READY`, `PAID`, unassigned, with valid pickup and delivery coordinates.
  - Existing order must be `READY` or `PICKED_UP`, `PAID`, with valid coordinates; if already `PICKED_UP`, age since pickup must be `<= ROUTE_MAX_PICKED_UP_AGE_SECONDS` (`600s`; falls back to `Order.updated_at` only if no completed `PICKUP` stop timestamp exists).
  - For different restaurants (`same_restaurant=False`): pickup distance `<= ROUTE_MAX_PICKUP_DISTANCE_KM` (`0.5 km`) and drop-off separation `<= ROUTE_MAX_DROPOFF_SEPARATION_KM` (`2.5 km`). *(When `same_restaurant=True`, drop-off separation is skipped, though detour caps still apply.)*
  - Both orders' detour distance must be `<= ROUTE_MAX_DETOUR_KM` (`1.5 km`), and the existing order's detour time (including `ROUTE_INTERMEDIATE_DWELL_MINUTES=2.0` per added stop ahead) must be `<= ROUTE_MAX_DETOUR_MINUTES` (`6.0 min`).
- **Sequencing:** Evaluates all valid stop permutations where each order's `PICKUP` precedes its `DROPOFF`, minimizing `(total_dist, detour_km, detour_minutes)`. When adding a second order to an active route, `RouteRepository.add_order_stops_and_resequence()` shifts `PENDING` sequences to `max_existing_sequence + 1000 + idx` before assigning contiguous final sequence numbers starting after fixed (`COMPLETED`/`CANCELLED`) stops to satisfy `uq_route_stops_route_sequence`.
- **Cancellation & route lifecycle:** Cancelled orders (both pre-pickup and post-pickup) preserve historical stop rows and release batching capacity because capacity queries count only orders with `status == PENDING` OR `(stop_type == DROPOFF AND status == COMPLETED)`. Delivered orders remain counted so a route cannot roll a third active order onto a half-served route. When cancelling one order of a batched pair leaves one active order, `origin_mode` demotes back to `SINGLE`; when no pending stops remain, the route closes as `COMPLETED` if another order completed drop-off, otherwise `CANCELLED`.
- **Combined ETA & tracking privacy:** `EtaService.estimate_batched()` walks remaining ordered `PENDING` stops from the rider's fresh GPS position (adding `ROUTE_INTERMEDIATE_DWELL_MINUTES` per stop ahead and `ETA_PREP_BUFFER_MINUTES` if any pickup remains) and emits optional `stops_ahead`. Sibling order IDs, addresses, coordinates, and route IDs are never serialized into another customer's tracking stream.

| Setting | Default |
| --- | --- |
| `ROUTE_BATCHING_ENABLED` | `false` |
| `ROUTE_MAX_ORDERS` | `2` (`1..2`) |
| `ROUTE_MAX_PICKUP_DISTANCE_KM` | `0.5` |
| `ROUTE_MAX_DETOUR_KM` | `1.5` |
| `ROUTE_MAX_DETOUR_MINUTES` | `6.0` |
| `ROUTE_MAX_DROPOFF_SEPARATION_KM` | `2.5` |
| `ROUTE_MAX_PICKED_UP_AGE_SECONDS` | `600` |
| `ROUTE_INTERMEDIATE_DWELL_MINUTES` | `2.0` |

## 9. Historical Workload Performance (Pre-Commit Tree for `e54a0d4`)

Reproducible workloads executed via a standalone inline driver mirroring `tests/test_eval_workload.py` on local Windows PostgreSQL 17 + Redis 5.0.14.1 (`ASGITransport`, pooled engine, isolated Redis prefixes, and test-only `scoped_order_ids` worker isolation; 2 workers for the 300-order runs, 1 worker for the dedicated 20-order batching run). `tests/test_eval_workload.py` directly exercises the `ROUTE_BATCHING_ENABLED=false` default. These results ran against the identical working tree immediately before committing `e54a0d4` (not re-executed after committing):

| Workload | Dispatch / Elapsed | Delivered | Routes / Batching | Max Rider Load | Duplicates / Failed Jobs |
| --- | --- | --- | --- | --- | --- |
| 100 riders / 300 orders (`ROUTE_BATCHING_ENABLED=false`) | `31.75s` dispatch (`56.73s` wall) | `300/300` | `0` routes (`stops = 0`) | `2` | `0` / `0` |
| 100 riders / 300 orders (`ROUTE_BATCHING_ENABLED=true`) | `39.17s` dispatch (`59.81s` wall) | `300/300` | `236` routes (`172` solo, `64` batched / `128` orders, `600` stops, avg `1.27`) | `2` *(max `2`/route)* | `0` / `0` |
| Dedicated 10 riders / 20 orders (`ROUTE_BATCHING_ENABLED=true`) | `6.63s` total | `20/20` | `10` routes (`10` batched, `40` stops, avg `2.00`, `20/20` ETA events) | `2` | `0` / `0` |

*(Sustained multi-host peak load at 50,000 orders/day has not been separately load-tested.)*
