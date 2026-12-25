"""Thin HTTP route for the env-gated Round 2 evaluator actor provisioning hook."""

from typing import Annotated

from fastapi import APIRouter, Depends

from app.api.deps import get_eval_service, rate_limit_ip, require_eval_actors_enabled
from app.api.errors import default_error_responses
from app.schemas.eval import EvalActorsRequest, EvalActorsResponse
from app.services.eval_service import EvalService

router = APIRouter(prefix="/api/eval", tags=["Evaluator"])


@router.post(
    "/actors",
    response_model=EvalActorsResponse,
    dependencies=[
        Depends(require_eval_actors_enabled),
        Depends(rate_limit_ip("eval_actors")),
    ],
    responses=default_error_responses(404, 422, 429, 503),
    summary="Provision evaluator actors (disabled unless EVAL_ACTORS_ENABLED=true)",
    description=(
        "Creates batches of riders (with `RiderProfile` capacity and nearby Redis GEO "
        "locations), restaurants (with `RestaurantProfile` pickup coordinates at `near`), "
        "and customers in a single PostgreSQL transaction and returns their IDs and signed "
        "JWT bearer tokens. Disabled by default (`EVAL_ACTORS_ENABLED=false`, returning "
        "`404 EVAL_ACTORS_DISABLED`). Repeated calls are not idempotent; each invocation "
        "creates a new actor batch. Never exposes passwords or internal credentials."
    ),
)
async def provision_eval_actors(
    payload: EvalActorsRequest,
    eval_service: Annotated[EvalService, Depends(get_eval_service)],
) -> EvalActorsResponse:
    """Delegate evaluator actor provisioning to EvalService."""
    return await eval_service.provision_actors(payload)
