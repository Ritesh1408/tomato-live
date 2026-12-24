# Tomato Live — Dispatch, Concurrency & Recovery Walkthrough

This guide covers the concurrency, locking, expiration, and recovery mechanisms implemented in `app/services/dispatch_service.py`, `app/repositories/dispatch_repository.py`, `app/repositories/dispatch_queue.py`, `app/repositories/rider_location_repository.py`, and `app/workers/dispatch_worker.py`.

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
4. Eligible candidates (`active_count < capacity`) are ranked by `(total_load, distance_km, str(rider_id))` where `total_load = active_count + pending_count`.
   - Idle/under-loaded riders (`total_load < capacity`) are preferred immediately, eliminating head-of-line blocking during bursts (e.g., 300 simultaneous orders at 1 restaurant across 100 riders).
   - If all riders within the radius already have `pending_count >= remaining_capacity`, dispatch falls back to an eligible rider with `active_count < capacity`.

## 5. Double-Assignment & Capacity Guarantees

Global deadlock-free lock order:
```text
orders  →  rider_profiles  →  dispatch_jobs  →  rider_offers
```

`DispatchService.accept_offer()` atomically:
1. Resolves `(order_id, rider_id)` via non-locking scalar query (never pollutes the ORM identity map).
2. Locks `orders`, `rider_profiles`, `dispatch_jobs`, and `rider_offers` `FOR UPDATE` (`populate_existing=True`).
3. Re-reads PostgreSQL server time (`SELECT now()`).
4. Revalidates: offer is `PENDING`, `expires_at > db_now` (else marks `EXPIRED`, requeues job, returns `409 OFFER_EXPIRED`), order is `READY` and `PAID` and unassigned, rider is active & `is_available = true`, and `active_count < rider_profile.capacity`.
5. Assigns `order.assigned_rider_id`, sets `offer.status = ACCEPTED`, cancels any competing `PENDING` offers, marks `dispatch_jobs.status = ASSIGNED`, and commits.

Defense-in-depth PostgreSQL constraints enforce invariants even under arbitrary concurrency:
- `uq_rider_offers_one_pending_per_order`
- `uq_rider_offers_one_accepted_per_order`
- `uq_rider_offers_order_rider`
- `uq_dispatch_jobs_order_id`

Acceptance deliberately keeps `order.status == READY` so physical pickup (`PICKED_UP`) remains a distinct step.

## 6. 30-Second Offer Expiration & Late Acceptance

- Offers expire `DISPATCH_OFFER_TIMEOUT_SECONDS` (`30s` default) after PostgreSQL `now()`.
- Late acceptance returns `409 OFFER_EXPIRED`, transitions the offer to `EXPIRED`, resets `dispatch_jobs` to `PENDING`, and triggers fast-path redispatch to the next eligible rider.
- If no eligible riders remain after `DISPATCH_MAX_ATTEMPTS` (`5`), the job reaches terminal `NO_RIDER_AVAILABLE` (surfaced cleanly by AI delay classification).
- Cancelling a `READY` order cancels `PENDING`, `AWAITING_OFFER`, or `MISSING_RESTAURANT_LOCATION` dispatch jobs and cancels pending offers.

## 7. Measured Workload Performance

Reproducible test: `tests/test_eval_workload.py` (real local PostgreSQL 17 + Redis 5.0.14.1, pooled engine `pool_size=15, max_overflow=20`, isolated Redis prefix, 2 concurrent `DispatchWorker`s, periodic 20s rider GPS heartbeats):

| Metric | Measured Result |
| --- | --- |
| Provisioning (`100` riders, `1` restaurant, `300` customers, `401` JWTs + Redis GEO) | `0.58s` |
| Order setup (`300` orders + `300` HMAC webhooks + `300` `ACCEPTED` + `300` `READY`) | `22.08s` |
| Async dispatch + accept + pickup + delivery (`300` orders) | **`38.65s`** *(budget: `120s`)* |
| Assigned / Delivered / Pending / Failed / Expired | `300` / `300` / `0` / `0` / `0` |
| Max concurrent active orders per rider | **`2`** *(configured capacity: `2`)* |
| Duplicate assignments | **`0`** |

*(Measured on a single local Windows machine via `ASGITransport`; sustained multi-host peak load at 50,000 orders/day has not been separately load-tested.)*
