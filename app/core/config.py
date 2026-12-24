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
    )

    # Application
    app_name: str = "Tomato Live"
    app_env: AppEnvironment = "development"
    app_version: str = "0.1.0"
    debug: bool = False
    api_v1_prefix: str = "/api/v1"

    # Logging
    log_level: LogLevel = "INFO"
    log_format: LogFormat = "text"

    # CORS (empty disables cross-origin requests by default)
    cors_origins: Annotated[list[str], NoDecode] = Field(default_factory=list)

    # PostgreSQL (no hardcoded credentials; required in staging/production)
    database_url: SecretStr | None = None
    db_echo: bool = False
    db_pool_size: int = Field(default=10, ge=1, le=100)
    db_max_overflow: int = Field(default=20, ge=0, le=200)
    db_pool_recycle_seconds: int = Field(default=1800, ge=60)
    db_connect_timeout_seconds: float = Field(default=5.0, gt=0.0, le=60.0)

    # Redis (no hardcoded credentials; required in staging/production)
    redis_url: SecretStr | None = None
    redis_max_connections: int = Field(default=20, ge=1, le=500)
    redis_socket_timeout_seconds: float = Field(default=3.0, gt=0.0, le=60.0)

    # Health check probes
    health_check_timeout_seconds: float = Field(default=2.0, gt=0.0, le=30.0)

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

    @model_validator(mode="after")
    def _validate_required_services(self) -> "Settings":
        """Require external connection URLs in staging and production environments."""
        if self.app_env in {"staging", "production"}:
            missing: list[str] = []
            if self.database_url is None:
                missing.append("DATABASE_URL")
            if self.redis_url is None:
                missing.append("REDIS_URL")
            if missing:
                raise ValueError(
                    f"Missing required settings for '{self.app_env}': {', '.join(missing)}."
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


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached Settings instance loaded from the current environment."""
    return Settings()
