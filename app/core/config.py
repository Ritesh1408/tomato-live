"""Application settings managed via Pydantic v2 BaseSettings."""

from functools import lru_cache
import json
from typing import Annotated, Literal

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

AppEnvironment = Literal["development", "test", "staging", "production"]
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
LogFormat = Literal["text", "json"]

_POSTGRES_ASYNC_PREFIX = "postgresql+asyncpg://"
_REDIS_PREFIXES = ("redis://", "rediss://")


class Settings(BaseSettings):
    """Typed runtime configuration loaded from environment variables and `.env`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        hide_input_in_errors=True,
    )

    app_name: str = "Tomato Live"
    app_env: AppEnvironment = "development"
    app_version: str = "0.1.0"
    debug: bool = False
    api_v1_prefix: str = "/api/v1"

    log_level: LogLevel = "INFO"
    log_format: LogFormat = "text"

    # Empty disables cross-origin requests by default.
    cors_origins: Annotated[list[str], NoDecode] = Field(default_factory=list)

    # Required in staging/production.
    database_url: SecretStr | None = None
    db_echo: bool = False
    db_pool_size: int = Field(default=10, ge=1, le=100)
    db_max_overflow: int = Field(default=20, ge=0, le=200)
    db_pool_recycle_seconds: int = Field(default=1800, ge=60)
    db_connect_timeout_seconds: float = Field(default=5.0, gt=0.0, le=60.0)

    # Required in staging/production.
    redis_url: SecretStr | None = None
    redis_key_prefix: str = Field(default="tomato", min_length=1, max_length=64)
    redis_max_connections: int = Field(default=20, ge=1, le=500)
    redis_socket_timeout_seconds: float = Field(default=3.0, gt=0.0, le=60.0)

    rider_location_freshness_seconds: int = Field(default=60, ge=1, le=3600)
    default_rider_capacity: int = Field(default=2, ge=1, le=20)

    dispatch_radius_km: float = Field(default=5.0, gt=0.0, le=100.0)
    dispatch_offer_timeout_seconds: int = Field(default=30, ge=5, le=600)
    dispatch_max_attempts: int = Field(default=5, ge=1, le=100)
    dispatch_poll_interval_seconds: float = Field(default=1.0, gt=0.05, le=30.0)
    dispatch_stream_claim_idle_ms: int = Field(default=30_000, ge=1_000, le=600_000)
    dispatch_stream_maxlen: int = Field(default=50_000, ge=100, le=1_000_000)
    dispatch_worker_enabled: bool = False

    # Surge-aware dispatch (disabled by default; Redis snapshots fall back to baseline).
    surge_dispatch_enabled: bool = False
    surge_cell_size_deg: float = Field(default=0.02, gt=0.0, le=1.0)
    surge_snapshot_ttl_seconds: int = Field(default=30, ge=5, le=300)
    surge_refresh_interval_seconds: float = Field(default=10.0, gt=0.1, le=120.0)
    surge_elevated_ratio_threshold: float = Field(default=1.0, gt=0.0, le=100.0)
    surge_high_ratio_threshold: float = Field(default=2.0, gt=0.0, le=100.0)
    surge_elevated_multiplier: float = Field(default=1.25, ge=1.0, le=5.0)
    surge_high_multiplier: float = Field(default=1.5, ge=1.0, le=5.0)
    surge_max_radius_km: float = Field(default=10.0, gt=0.0, le=100.0)
    surge_idle_bonus_km_per_min: float = Field(default=0.05, ge=0.0, le=5.0)
    surge_idle_bonus_cap_km: float = Field(default=0.75, ge=0.0, le=10.0)
    surge_order_age_boost_per_min: float = Field(default=1.0, ge=0.0, le=10.0)
    surge_order_age_boost_cap: float = Field(default=5.0, ge=0.0, le=50.0)

    # Route batching (disabled by default; hard-capped at 2 orders per route).
    route_batching_enabled: bool = False
    route_max_orders: int = Field(default=2, ge=1, le=2)
    route_max_pickup_distance_km: float = Field(default=0.5, ge=0.0, le=50.0)
    route_max_detour_km: float = Field(default=1.5, ge=0.0, le=50.0)
    route_max_detour_minutes: float = Field(default=6.0, ge=0.0, le=60.0)
    route_max_dropoff_separation_km: float = Field(default=2.5, ge=0.0, le=50.0)
    route_max_picked_up_age_seconds: int = Field(default=600, ge=0, le=7200)
    route_intermediate_dwell_minutes: float = Field(default=2.0, ge=0.0, le=30.0)

    eta_avg_speed_kmh: float = Field(default=25.0, gt=0.0, le=200.0)
    eta_prep_buffer_minutes: float = Field(default=0.0, ge=0.0, le=120.0)
    tracking_heartbeat_seconds: float = Field(default=15.0, gt=0.05, le=120.0)
    tracking_stream_maxlen: int = Field(default=100, ge=10, le=10_000)
    tracking_stream_ttl_seconds: int = Field(default=86_400, ge=60, le=604_800)
    tracking_subscriber_queue_size: int = Field(default=64, ge=4, le=1024)
    tracking_max_subscribers: int = Field(default=500, ge=1, le=100_000)
    tracking_max_connection_seconds: float = Field(default=1800.0, gt=0.1, le=86_400.0)

    support_llm_provider: Literal["auto", "mock", "openai_compatible"] = "auto"
    support_llm_api_key: SecretStr | None = None
    support_llm_base_url: str = "https://api.openai.com/v1"
    support_llm_model: str = Field(default="gpt-4o-mini", min_length=1, max_length=128)
    support_llm_timeout_seconds: float = Field(default=10.0, gt=0.1, le=60.0)
    support_max_output_tokens: int = Field(default=512, ge=32, le=4096)
    support_max_message_chars: int = Field(default=1000, ge=1, le=4000)
    support_max_answer_chars: int = Field(default=2000, ge=100, le=8000)
    support_max_tool_calls: int = Field(default=5, ge=1, le=15)
    support_tool_timeout_seconds: float = Field(default=3.0, gt=0.1, le=30.0)
    support_max_history_messages: int = Field(default=20, ge=2, le=100)
    support_conversation_ttl_seconds: int = Field(default=86_400, ge=60, le=604_800)

    delay_acceptance_threshold_seconds: int = Field(default=300, ge=30, le=7200)
    delay_prep_threshold_seconds: int = Field(default=900, ge=60, le=14400)
    delay_assignment_threshold_seconds: int = Field(default=180, ge=30, le=7200)
    delay_stationary_window_seconds: int = Field(default=180, ge=30, le=3600)
    delay_stationary_distance_meters: float = Field(default=50.0, gt=0.0, le=5000.0)
    delay_eta_grace_minutes: float = Field(default=10.0, ge=0.0, le=120.0)

    health_check_timeout_seconds: float = Field(default=2.0, gt=0.0, le=30.0)

    # Disabled by default; enable only for evaluator/test runs.
    eval_actors_enabled: bool = False

    # Required in staging/production.
    jwt_secret_key: SecretStr | None = None
    jwt_algorithm: Literal["HS256"] = "HS256"
    jwt_access_token_expire_minutes: int = Field(default=60, ge=1, le=10080)
    jwt_issuer: str = Field(default="tomato-live", min_length=1, max_length=128)

    # Required in staging/production; no 32-char minimum for provider/evaluator secrets.
    payment_webhook_secret: SecretStr | None = None
    payment_webhook_tolerance_seconds: int = Field(default=300, ge=1, le=3600)

    # Distributed rate limiting (fail_mode="open" avoids outages if Redis drops).
    rate_limit_enabled: bool = True
    rate_limit_fail_mode: Literal["open", "closed"] = "open"
    rate_limit_trusted_proxy_count: int = Field(default=0, ge=0, le=10)
    rate_limit_auth_login_ip_rpm: int = Field(default=60, ge=1, le=100_000)
    rate_limit_auth_login_ip_burst: int = Field(default=20, ge=1, le=10_000)
    rate_limit_auth_login_email_rpm: int = Field(default=10, ge=1, le=100_000)
    rate_limit_auth_login_email_burst: int = Field(default=5, ge=1, le=10_000)
    rate_limit_auth_register_rpm: int = Field(default=30, ge=1, le=100_000)
    rate_limit_auth_register_burst: int = Field(default=15, ge=1, le=10_000)
    rate_limit_support_rpm: int = Field(default=30, ge=1, le=100_000)
    rate_limit_support_burst: int = Field(default=10, ge=1, le=10_000)
    rate_limit_rider_location_rpm: int = Field(default=60, ge=1, le=100_000)
    rate_limit_rider_location_burst: int = Field(default=30, ge=1, le=10_000)
    rate_limit_orders_create_rpm: int = Field(default=60, ge=1, le=100_000)
    rate_limit_orders_create_burst: int = Field(default=30, ge=1, le=10_000)
    rate_limit_orders_status_rpm: int = Field(default=1800, ge=1, le=100_000)
    rate_limit_orders_status_burst: int = Field(default=400, ge=1, le=10_000)
    rate_limit_rider_offers_list_rpm: int = Field(default=180, ge=1, le=100_000)
    rate_limit_rider_offers_list_burst: int = Field(default=60, ge=1, le=10_000)
    rate_limit_rider_offer_accept_rpm: int = Field(default=120, ge=1, le=100_000)
    rate_limit_rider_offer_accept_burst: int = Field(default=30, ge=1, le=10_000)
    rate_limit_order_track_rpm: int = Field(default=30, ge=1, le=100_000)
    rate_limit_order_track_burst: int = Field(default=15, ge=1, le=10_000)
    rate_limit_payment_webhook_rpm: int = Field(default=1800, ge=1, le=100_000)
    rate_limit_payment_webhook_burst: int = Field(default=400, ge=1, le=10_000)
    rate_limit_payment_webhook_invalid_rpm: int = Field(default=60, ge=1, le=100_000)
    rate_limit_payment_webhook_invalid_burst: int = Field(default=20, ge=1, le=10_000)
    rate_limit_eval_actors_rpm: int = Field(default=15, ge=1, le=100_000)
    rate_limit_eval_actors_burst: int = Field(default=10, ge=1, le=10_000)

    @field_validator("api_v1_prefix")
    @classmethod
    def _validate_api_prefix(cls, value: str) -> str:
        """Ensure API prefix starts with `/` and has no trailing slash."""
        cleaned = value.strip()
        if not cleaned.startswith("/"):
            raise ValueError("API_V1_PREFIX must start with '/'.")
        return cleaned.rstrip("/") or "/"

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalize_log_level(cls, value: object) -> object:
        """Accept case-insensitive log level names."""
        return value.strip().upper() if isinstance(value, str) else value

    @field_validator("log_format", mode="before")
    @classmethod
    def _normalize_log_format(cls, value: object) -> object:
        """Accept case-insensitive log format names."""
        return value.strip().lower() if isinstance(value, str) else value

    @field_validator("cors_origins", mode="before")
    @classmethod
    def _parse_cors_origins(cls, value: object) -> list[str]:
        """Parse comma-separated strings or JSON arrays into origin lists."""
        if value is None:
            return []
        if isinstance(value, list):
            return [str(item).strip() for item in value if str(item).strip()]
        if isinstance(value, str):
            raw = value.strip()
            if not raw:
                return []
            if raw.startswith("["):
                parsed = json.loads(raw)
                if not isinstance(parsed, list):
                    raise ValueError("CORS_ORIGINS JSON value must be a list of strings.")
                return [str(item).strip() for item in parsed if str(item).strip()]
            return [origin.strip() for origin in raw.split(",") if origin.strip()]
        raise ValueError("CORS_ORIGINS must be a list or comma-separated string.")

    @field_validator("database_url", mode="before")
    @classmethod
    def _validate_database_url(cls, value: object) -> object:
        """Normalize empty values to None and enforce asyncpg scheme without echoing secrets."""
        if value is None:
            return None
        raw = value.get_secret_value() if isinstance(value, SecretStr) else value
        if not isinstance(raw, str):
            raise ValueError("DATABASE_URL must be a string.")
        cleaned = raw.strip()
        if not cleaned:
            return None
        if not cleaned.startswith(_POSTGRES_ASYNC_PREFIX):
            raise ValueError(
                f"DATABASE_URL must use the '{_POSTGRES_ASYNC_PREFIX}' scheme."
            )
        return cleaned

    @field_validator("redis_url", mode="before")
    @classmethod
    def _validate_redis_url(cls, value: object) -> object:
        """Normalize empty values to None and enforce redis scheme without echoing secrets."""
        if value is None:
            return None
        raw = value.get_secret_value() if isinstance(value, SecretStr) else value
        if not isinstance(raw, str):
            raise ValueError("REDIS_URL must be a string.")
        cleaned = raw.strip()
        if not cleaned:
            return None
        if not cleaned.startswith(_REDIS_PREFIXES):
            raise ValueError("REDIS_URL must use the 'redis://' or 'rediss://' scheme.")
        return cleaned

    @field_validator("redis_key_prefix")
    @classmethod
    def _validate_redis_key_prefix(cls, value: str) -> str:
        """Trim trailing colons and reject blank Redis key prefixes."""
        cleaned = value.strip().rstrip(":")
        if not cleaned:
            raise ValueError("REDIS_KEY_PREFIX must not be blank.")
        if any(ord(ch) < 33 or ord(ch) > 126 for ch in cleaned):
            raise ValueError(
                "REDIS_KEY_PREFIX must contain only printable non-whitespace ASCII characters."
            )
        return cleaned

    @field_validator("jwt_issuer")
    @classmethod
    def _validate_jwt_issuer(cls, value: str) -> str:
        """Trim JWT issuer and reject blank whitespace-only values."""
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("JWT_ISSUER must not be blank.")
        return cleaned

    @field_validator("jwt_secret_key", mode="after")
    @classmethod
    def _validate_jwt_secret_key(cls, value: SecretStr | None) -> SecretStr | None:
        """Normalize blank values to None and enforce minimum key length on SecretStr."""
        if value is None:
            return None
        cleaned = value.get_secret_value().strip()
        if not cleaned:
            return None
        if len(cleaned) < 32:
            raise ValueError("JWT_SECRET_KEY must be at least 32 characters long.")
        return SecretStr(cleaned)

    @field_validator("payment_webhook_secret", mode="after")
    @classmethod
    def _validate_payment_webhook_secret(cls, value: SecretStr | None) -> SecretStr | None:
        """Normalize blank webhook secret values to None without enforcing a 32-char minimum."""
        if value is None:
            return None
        cleaned = value.get_secret_value().strip()
        if not cleaned:
            return None
        return SecretStr(cleaned)

    @field_validator("support_llm_api_key", mode="after")
    @classmethod
    def _validate_support_llm_api_key(cls, value: SecretStr | None) -> SecretStr | None:
        """Normalize blank LLM API key values to None."""
        if value is None:
            return None
        cleaned = value.get_secret_value().strip()
        if not cleaned:
            return None
        return SecretStr(cleaned)

    @field_validator("support_llm_base_url")
    @classmethod
    def _validate_support_llm_base_url(cls, value: str) -> str:
        """Require HTTP(S) scheme for configurable LLM endpoints."""
        cleaned = value.strip().rstrip("/")
        if not cleaned.startswith(("https://", "http://")):
            raise ValueError("SUPPORT_LLM_BASE_URL must use 'https://' or 'http://'.")
        return cleaned

    @model_validator(mode="after")
    def _validate_surge_thresholds(self) -> "Settings":
        """Ensure HIGH surge thresholds and multipliers are never below ELEVATED."""
        if self.surge_high_ratio_threshold < self.surge_elevated_ratio_threshold:
            raise ValueError(
                "SURGE_HIGH_RATIO_THRESHOLD must be >= SURGE_ELEVATED_RATIO_THRESHOLD."
            )
        if self.surge_high_multiplier < self.surge_elevated_multiplier:
            raise ValueError(
                "SURGE_HIGH_MULTIPLIER must be >= SURGE_ELEVATED_MULTIPLIER."
            )
        return self

    @model_validator(mode="after")
    def _validate_required_services(self) -> "Settings":
        """Require external connection URLs and secrets in staging and production."""
        if self.app_env in {"staging", "production"}:
            missing: list[str] = []
            if self.database_url is None:
                missing.append("DATABASE_URL")
            if self.redis_url is None:
                missing.append("REDIS_URL")
            if self.jwt_secret_key is None:
                missing.append("JWT_SECRET_KEY")
            if self.payment_webhook_secret is None:
                missing.append("PAYMENT_WEBHOOK_SECRET")
            if missing:
                raise ValueError(
                    f"Missing required settings for '{self.app_env}': {', '.join(missing)}."
                )
            if "*" in self.cors_origins:
                raise ValueError(
                    f"Wildcard '*' is not allowed in CORS_ORIGINS for '{self.app_env}'."
                )
        return self

    def require_database_url(self) -> str:
        """Return the raw PostgreSQL async URL or raise if unconfigured."""
        if self.database_url is None:
            raise RuntimeError("DATABASE_URL is not configured.")
        return self.database_url.get_secret_value()

    def require_redis_url(self) -> str:
        """Return the raw Redis URL or raise if unconfigured."""
        if self.redis_url is None:
            raise RuntimeError("REDIS_URL is not configured.")
        return self.redis_url.get_secret_value()

    def require_jwt_secret_key(self) -> str:
        """Return the raw JWT signing secret or raise if unconfigured."""
        if self.jwt_secret_key is None:
            raise RuntimeError("JWT_SECRET_KEY is not configured.")
        return self.jwt_secret_key.get_secret_value()

    def require_payment_webhook_secret(self) -> str:
        """Return the raw payment webhook HMAC secret or raise if unconfigured."""
        if self.payment_webhook_secret is None:
            raise RuntimeError("PAYMENT_WEBHOOK_SECRET is not configured.")
        return self.payment_webhook_secret.get_secret_value()


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached Settings instance loaded from the current environment."""
    return Settings()
