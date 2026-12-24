"""Pydantic v2 request and response schemas for `POST /api/eval/actors`."""

from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator


class EvalCoordinates(BaseModel):
    """WGS-84 anchor coordinates supplied by the evaluator."""

    model_config = ConfigDict(extra="forbid")

    lat: float = Field(ge=-90.0, le=90.0, allow_inf_nan=False)
    lng: float = Field(ge=-180.0, le=180.0, allow_inf_nan=False)

    @field_validator("lat", "lng", mode="before")
    @classmethod
    def _reject_booleans(cls, value: object) -> object:
        """Disallow boolean values that Python otherwise treats as numeric."""
        if isinstance(value, bool):
            raise ValueError("Coordinate fields must be numeric, not boolean.")
        return value


class EvalActorsRequest(BaseModel):
    """Payload accepted by `POST /api/eval/actors` when enabled."""

    model_config = ConfigDict(extra="forbid")

    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=100)
    customers: int = Field(default=0, ge=0, le=1000)
    near: EvalCoordinates
    rider_capacity: int = Field(default=2, ge=1, le=20)

    @field_validator("riders", "restaurants", "customers", "rider_capacity", mode="before")
    @classmethod
    def _reject_bool_counts(cls, value: object) -> object:
        """Disallow boolean values for integer count and capacity fields."""
        if isinstance(value, bool):
            raise ValueError("Count and capacity fields must be integers, not boolean.")
        return value


class EvalRiderActor(BaseModel):
    """Provisioned rider actor entry returned by `POST /api/eval/actors`."""

    id: UUID
    token: str
    capacity: int


class EvalActorWithToken(BaseModel):
    """Provisioned restaurant or customer actor entry returned by `POST /api/eval/actors`."""

    id: UUID
    token: str


class EvalActorsResponse(BaseModel):
    """Exact response structure required by `POST /api/eval/actors`."""

    riders: list[EvalRiderActor]
    restaurants: list[EvalActorWithToken]
    customers: list[EvalActorWithToken]
