"""Deterministic, evidence-backed delivery delay classifier.

Thresholds are configurable via `Settings`. The LLM may explain these results
in natural language, but must never override the returned classification.
"""

from dataclasses import dataclass
from datetime import datetime, timezone

from app.models.dispatch import DispatchJob, DispatchJobStatus
from app.models.order import Order, OrderStatus, PaymentStatus
from app.repositories.rider_location_repository import StoredRiderLocation, haversine_km
from app.schemas.support import DelayClassification, DelayClassificationOutput


@dataclass(frozen=True, slots=True)
class LocationSample:
    """Timestamped rider GPS sample extracted from bounded tracking history."""

    lat: float
    lng: float
    timestamp: datetime


@dataclass(frozen=True, slots=True)
class DelayClassifierConfig:
    """Configurable thresholds for deterministic delay classification."""

    acceptance_threshold_seconds: int = 300
    prep_threshold_seconds: int = 900
    assignment_threshold_seconds: int = 180
    freshness_seconds: int = 60
    stationary_window_seconds: int = 180
    stationary_distance_meters: float = 50.0
    eta_grace_minutes: float = 10.0


class DelayClassifier:
    """Classifies order delays strictly from PostgreSQL and Redis facts."""

    def __init__(self, config: DelayClassifierConfig) -> None:
        self._cfg = config

    def classify(
        self,
        *,
        order: Order,
        dispatch_job: DispatchJob | None,
        rider_snapshot: StoredRiderLocation | None,
        location_samples: list[LocationSample],
        picked_up_at: datetime | None,
        current_eta_minutes: float | None,
        now: datetime,
    ) -> DelayClassificationOutput:
        """Compute deterministic delay classification, evidence, timestamps, and escalation."""
        now_utc = now.astimezone(timezone.utc)
        timestamps: dict[str, str] = {
            "evaluated_at": now_utc.isoformat(),
            "order_created_at": _to_iso(order.created_at),
            "order_updated_at": _to_iso(order.updated_at),
        }
        if order.assigned_at is not None:
            timestamps["assigned_at"] = _to_iso(order.assigned_at)
        if dispatch_job is not None:
            timestamps["dispatch_created_at"] = _to_iso(dispatch_job.created_at)
            timestamps["dispatch_updated_at"] = _to_iso(dispatch_job.updated_at)
        if picked_up_at is not None:
            timestamps["picked_up_at"] = _to_iso(picked_up_at)

        # Terminal orders are never actively delayed.
        if order.status in {OrderStatus.DELIVERED, OrderStatus.CANCELLED}:
            return DelayClassificationOutput(
                order_id=order.id,
                classification=DelayClassification.UNKNOWN,
                evidence=[f"Order is already in terminal status '{order.status.value}'."],
                timestamps=timestamps,
                confidence="HIGH",
                escalation_required=False,
            )

        # 1. Unpaid / non-settled payment blocks progression.
        if order.payment_status != PaymentStatus.PAID:
            return DelayClassificationOutput(
                order_id=order.id,
                classification=DelayClassification.PAYMENT_PENDING,
                evidence=[
                    f"Order payment_status is '{order.payment_status.value}'; "
                    "orders cannot proceed to restaurant acceptance until payment is PAID."
                ],
                timestamps=timestamps,
                confidence="HIGH",
                escalation_required=order.payment_status in {PaymentStatus.FAILED, PaymentStatus.REFUNDED},
            )

        # 2. Paid order waiting for restaurant acceptance or preparation.
        if order.status == OrderStatus.PLACED:
            age_s = max(0.0, (now_utc - _as_utc(order.created_at)).total_seconds())
            if age_s >= float(self._cfg.acceptance_threshold_seconds):
                return DelayClassificationOutput(
                    order_id=order.id,
                    classification=DelayClassification.RESTAURANT_PREPARATION_DELAY,
                    evidence=[
                        f"Paid order has remained in PLACED for {int(age_s)}s "
                        f"(threshold: {self._cfg.acceptance_threshold_seconds}s) awaiting restaurant acceptance."
                    ],
                    timestamps=timestamps,
                    confidence="HIGH",
                    escalation_required=True,
                )
            return DelayClassificationOutput(
                order_id=order.id,
                classification=DelayClassification.UNKNOWN,
                evidence=[
                    f"Paid order was placed {int(age_s)}s ago, within the "
                    f"{self._cfg.acceptance_threshold_seconds}s acceptance threshold."
                ],
                timestamps=timestamps,
                confidence="MEDIUM",
                escalation_required=False,
            )

        if order.status == OrderStatus.ACCEPTED:
            age_s = max(0.0, (now_utc - _as_utc(order.updated_at)).total_seconds())
            if age_s >= float(self._cfg.prep_threshold_seconds):
                return DelayClassificationOutput(
                    order_id=order.id,
                    classification=DelayClassification.RESTAURANT_PREPARATION_DELAY,
                    evidence=[
                        f"Order has remained in ACCEPTED (preparing) for {int(age_s)}s "
                        f"(threshold: {self._cfg.prep_threshold_seconds}s)."
                    ],
                    timestamps=timestamps,
                    confidence="HIGH",
                    escalation_required=True,
                )
            return DelayClassificationOutput(
                order_id=order.id,
                classification=DelayClassification.UNKNOWN,
                evidence=[
                    f"Order is being prepared ({int(age_s)}s elapsed in ACCEPTED, "
                    f"threshold: {self._cfg.prep_threshold_seconds}s)."
                ],
                timestamps=timestamps,
                confidence="MEDIUM",
                escalation_required=False,
            )

        # 3. READY without assigned rider -> dispatch evidence.
        if order.status == OrderStatus.READY and order.assigned_rider_id is None:
            if dispatch_job is None:
                return DelayClassificationOutput(
                    order_id=order.id,
                    classification=DelayClassification.RIDER_ASSIGNMENT_DELAY,
                    evidence=[
                        "Order is READY without an assigned rider and no dispatch job record was found."
                    ],
                    timestamps=timestamps,
                    confidence="MEDIUM",
                    escalation_required=True,
                )
            if dispatch_job.status == DispatchJobStatus.NO_RIDER_AVAILABLE:
                return DelayClassificationOutput(
                    order_id=order.id,
                    classification=DelayClassification.NO_RIDER_AVAILABLE,
                    evidence=[
                        f"Dispatch job reached terminal status NO_RIDER_AVAILABLE after "
                        f"{dispatch_job.attempt_count} attempts (last_error={dispatch_job.last_error})."
                    ],
                    timestamps=timestamps,
                    confidence="HIGH",
                    escalation_required=True,
                )
            if dispatch_job.status == DispatchJobStatus.MISSING_RESTAURANT_LOCATION:
                return DelayClassificationOutput(
                    order_id=order.id,
                    classification=DelayClassification.RIDER_ASSIGNMENT_DELAY,
                    evidence=[
                        "Dispatch is blocked because the restaurant pickup coordinates are not configured "
                        "(dispatch job status: MISSING_RESTAURANT_LOCATION)."
                    ],
                    timestamps=timestamps,
                    confidence="HIGH",
                    escalation_required=True,
                )
            wait_s = max(0.0, (now_utc - _as_utc(dispatch_job.created_at)).total_seconds())
            if wait_s >= float(self._cfg.assignment_threshold_seconds) or dispatch_job.attempt_count > 1:
                return DelayClassificationOutput(
                    order_id=order.id,
                    classification=DelayClassification.RIDER_ASSIGNMENT_DELAY,
                    evidence=[
                        f"Order is READY and unassigned for {int(wait_s)}s "
                        f"(threshold: {self._cfg.assignment_threshold_seconds}s); "
                        f"dispatch status={dispatch_job.status.value}, attempts={dispatch_job.attempt_count}."
                    ],
                    timestamps=timestamps,
                    confidence="HIGH",
                    escalation_required=True,
                )
            return DelayClassificationOutput(
                order_id=order.id,
                classification=DelayClassification.UNKNOWN,
                evidence=[
                    f"Order is READY and dispatch is actively searching "
                    f"({int(wait_s)}s elapsed, status={dispatch_job.status.value})."
                ],
                timestamps=timestamps,
                confidence="MEDIUM",
                escalation_required=False,
            )

        # 4. Rider assigned (READY or PICKED_UP): check location freshness first.
        now_epoch = now_utc.timestamp()
        is_fresh = False
        if rider_snapshot is not None:
            age_s = now_epoch - rider_snapshot.last_seen_epoch
            timestamps["rider_last_seen_at"] = datetime.fromtimestamp(
                rider_snapshot.last_seen_epoch, tz=timezone.utc
            ).isoformat()
            is_fresh = -5.0 <= age_s <= float(self._cfg.freshness_seconds)

        if not is_fresh:
            reason = (
                "No live location is stored for the assigned rider."
                if rider_snapshot is None
                else (
                    f"Assigned rider location is stale ({int(now_epoch - rider_snapshot.last_seen_epoch)}s old; "
                    f"freshness window: {self._cfg.freshness_seconds}s)."
                )
            )
            return DelayClassificationOutput(
                order_id=order.id,
                classification=DelayClassification.LOCATION_UNAVAILABLE,
                evidence=[reason],
                timestamps=timestamps,
                confidence="HIGH",
                escalation_required=True,
            )

        # 5. Check stationary movement across timestamped tracking samples.
        stationary = self._evaluate_stationary_evidence(location_samples)
        if stationary is not None:
            span_s, moved_m, sample_count = stationary
            return DelayClassificationOutput(
                order_id=order.id,
                classification=DelayClassification.RIDER_NOT_MOVING,
                evidence=[
                    f"Assigned rider moved only {moved_m:.1f}m over {int(span_s)}s "
                    f"across {sample_count} location updates "
                    f"(thresholds: >= {self._cfg.stationary_window_seconds}s and < {self._cfg.stationary_distance_meters:.0f}m)."
                ],
                timestamps=timestamps,
                confidence="HIGH",
                escalation_required=True,
            )

        # 6. Check elapsed PICKED_UP time relative to straight-line ETA + grace.
        if order.status == OrderStatus.PICKED_UP and current_eta_minutes is not None:
            anchor_ts = _as_utc(picked_up_at or order.updated_at)
            elapsed_min = max(0.0, (now_utc - anchor_ts).total_seconds() / 60.0)
            allowed_min = current_eta_minutes + self._cfg.eta_grace_minutes
            if elapsed_min > allowed_min:
                return DelayClassificationOutput(
                    order_id=order.id,
                    classification=DelayClassification.DELIVERY_DELAY,
                    evidence=[
                        f"Order has been in PICKED_UP for {elapsed_min:.1f} min, exceeding "
                        f"straight-line ETA ({current_eta_minutes:.1f} min) plus "
                        f"{self._cfg.eta_grace_minutes:.1f} min grace period."
                    ],
                    timestamps=timestamps,
                    confidence="MEDIUM",
                    escalation_required=True,
                )

        return DelayClassificationOutput(
            order_id=order.id,
            classification=DelayClassification.UNKNOWN,
            evidence=[
                f"Order is in '{order.status.value}' with a fresh rider location; "
                "no configured delay threshold has been exceeded."
            ],
            timestamps=timestamps,
            confidence="MEDIUM",
            escalation_required=False,
        )

    def _evaluate_stationary_evidence(
        self,
        samples: list[LocationSample],
    ) -> tuple[float, float, int] | None:
        if len(samples) < 2:
            return None
        ordered = sorted(samples, key=lambda s: s.timestamp)
        newest = ordered[-1]
        window_samples = [
            s
            for s in ordered
            if (newest.timestamp - s.timestamp).total_seconds()
            >= float(self._cfg.stationary_window_seconds)
        ]
        if not window_samples:
            return None
        baseline = window_samples[-1]
        span_s = (newest.timestamp - baseline.timestamp).total_seconds()
        relevant = [s for s in ordered if s.timestamp >= baseline.timestamp]
        max_displacement_m = max(
            haversine_km(baseline.lat, baseline.lng, s.lat, s.lng) * 1000.0
            for s in relevant
        )
        if max_displacement_m < self._cfg.stationary_distance_meters:
            return span_s, max_displacement_m, len(relevant)
        return None


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _to_iso(value: datetime) -> str:
    return _as_utc(value).isoformat()
