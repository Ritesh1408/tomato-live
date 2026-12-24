"""Pure order lifecycle state machine and role authorization rules."""

from app.api.errors import ConflictError, ForbiddenError
from app.models.order import Order, OrderStatus, PaymentStatus
from app.models.user import User, UserRole

ALLOWED_TRANSITIONS: dict[OrderStatus, frozenset[OrderStatus]] = {
    OrderStatus.PLACED: frozenset({OrderStatus.ACCEPTED, OrderStatus.CANCELLED}),
    OrderStatus.ACCEPTED: frozenset({OrderStatus.READY, OrderStatus.CANCELLED}),
    OrderStatus.READY: frozenset({OrderStatus.PICKED_UP, OrderStatus.CANCELLED}),
    OrderStatus.PICKED_UP: frozenset({OrderStatus.DELIVERED, OrderStatus.CANCELLED}),
    OrderStatus.DELIVERED: frozenset(),
    OrderStatus.CANCELLED: frozenset(),
}

ALLOWED_ROLES_FOR_TARGET: dict[OrderStatus, frozenset[UserRole]] = {
    OrderStatus.ACCEPTED: frozenset({UserRole.RESTAURANT, UserRole.ADMIN}),
    OrderStatus.READY: frozenset({UserRole.RESTAURANT, UserRole.ADMIN}),
    OrderStatus.PICKED_UP: frozenset({UserRole.RIDER, UserRole.ADMIN}),
    OrderStatus.DELIVERED: frozenset({UserRole.RIDER, UserRole.ADMIN}),
    OrderStatus.CANCELLED: frozenset({UserRole.CUSTOMER, UserRole.RESTAURANT, UserRole.ADMIN}),
}

CANCELLABLE_STATES_BY_ROLE: dict[UserRole, frozenset[OrderStatus]] = {
    # Customers can cancel only before restaurant acceptance.
    UserRole.CUSTOMER: frozenset({OrderStatus.PLACED}),
    # Restaurants can cancel only before rider pickup.
    UserRole.RESTAURANT: frozenset({
        OrderStatus.PLACED,
        OrderStatus.ACCEPTED,
        OrderStatus.READY,
    }),
    # Admins can cancel any non-terminal order.
    UserRole.ADMIN: frozenset({
        OrderStatus.PLACED,
        OrderStatus.ACCEPTED,
        OrderStatus.READY,
        OrderStatus.PICKED_UP,
    }),
}

def can_view_order(order: Order, actor: User) -> bool:
    """Return True if the authenticated actor is permitted to read the order."""
    if actor.role == UserRole.ADMIN:
        return True
    if actor.role == UserRole.CUSTOMER:
        return order.customer_id == actor.id
    if actor.role == UserRole.RESTAURANT:
        return order.restaurant_id == actor.id
    if actor.role == UserRole.RIDER:
        return order.assigned_rider_id is not None and order.assigned_rider_id == actor.id
    return False


def assert_can_view_order(order: Order, actor: User) -> None:
    """Raise ForbiddenError if the actor cannot read the given order."""
    if not can_view_order(order, actor):
        raise ForbiddenError(
            message="You do not have access to this order.",
            code="ORDER_ACCESS_DENIED",
        )


def validate_order_transition(
    *,
    order: Order,
    target_status: OrderStatus,
    actor: User,
) -> None:
    """Validate ownership/assignment, role authority, transition graph, cancellation window, and payment gate."""
    if actor.role == UserRole.CUSTOMER and order.customer_id != actor.id:
        raise ForbiddenError(
            message="You do not have access to this order.",
            code="ORDER_ACCESS_DENIED",
        )
    if actor.role == UserRole.RESTAURANT and order.restaurant_id != actor.id:
        raise ForbiddenError(
            message="You do not have access to this order.",
            code="ORDER_ACCESS_DENIED",
        )
    if actor.role == UserRole.RIDER and (
        order.assigned_rider_id is None or order.assigned_rider_id != actor.id
    ):
        raise ForbiddenError(
            message="You are not assigned to this order.",
            code="ORDER_ACCESS_DENIED",
        )

    allowed_roles = ALLOWED_ROLES_FOR_TARGET.get(target_status, frozenset())
    if actor.role not in allowed_roles:
        raise ForbiddenError(
            message=f"Role '{actor.role.value}' cannot transition an order to '{target_status.value}'.",
            code="ROLE_TRANSITION_FORBIDDEN",
        )

    allowed_targets = ALLOWED_TRANSITIONS.get(order.status, frozenset())
    if target_status not in allowed_targets:
        raise ConflictError(
            message=(
                f"Illegal order status transition from '{order.status.value}' "
                f"to '{target_status.value}'."
            ),
            code="INVALID_ORDER_TRANSITION",
        )

    if target_status == OrderStatus.CANCELLED:
        allowed_sources = CANCELLABLE_STATES_BY_ROLE.get(actor.role, frozenset())
        if order.status not in allowed_sources:
            raise ConflictError(
                message=(
                    f"Role '{actor.role.value}' cannot cancel an order in "
                    f"'{order.status.value}' state."
                ),
                code="CANCELLATION_NOT_ALLOWED",
            )

    if target_status == OrderStatus.ACCEPTED and order.payment_status != PaymentStatus.PAID:
        raise ConflictError(
            message="Unpaid orders cannot transition to ACCEPTED.",
            code="PAYMENT_REQUIRED",
        )
