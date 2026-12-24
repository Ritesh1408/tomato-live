"""Unit tests for Pydantic v2 settings validation."""

from pydantic import ValidationError
import pytest

from app.core.config import Settings


def test_defaults_do_not_hardcode_credentials() -> None:
    """Ensure database and Redis URLs default to None instead of hardcoded credentials."""
    settings = Settings(_env_file=None)
    assert settings.database_url is None
    assert settings.redis_url is None
    assert settings.cors_origins == []


def test_invalid_database_url_scheme_does_not_leak_secret() -> None:
    """Reject sync SQLAlchemy URLs without echoing embedded credentials."""
    secret = "super-secret-db-token"
    with pytest.raises(ValidationError) as exc_info:
        Settings(
            _env_file=None,
            database_url=f"postgresql://user:{secret}@localhost:5432/tomato_live",
        )
    assert secret not in str(exc_info.value)


def test_invalid_redis_url_scheme_does_not_leak_secret() -> None:
    """Reject unsupported Redis URL schemes without echoing embedded credentials."""
    secret = "super-secret-redis-token"
    with pytest.raises(ValidationError) as exc_info:
        Settings(
            _env_file=None,
            redis_url=f"http://:{secret}@localhost:6379/0",
        )
    assert secret not in str(exc_info.value)


@pytest.mark.parametrize("env_name", ["staging", "production"])
def test_non_local_environments_require_backing_urls(env_name: str) -> None:
    """Fail fast when staging or production omits DATABASE_URL or REDIS_URL."""
    with pytest.raises(ValidationError) as exc_info:
        Settings(_env_file=None, app_env=env_name)
    message = str(exc_info.value)
    assert "DATABASE_URL" in message
    assert "REDIS_URL" in message


def test_cors_and_normalization_parsing() -> None:
    """Verify comma-separated/JSON CORS parsing and prefix/log normalization."""
    csv_settings = Settings(
        _env_file=None,
        cors_origins="http://localhost:3000, https://example.com ",
        api_v1_prefix="/api/v1/",
        log_level="debug",
        log_format="JSON",
    )
    assert csv_settings.cors_origins == ["http://localhost:3000", "https://example.com"]
    assert csv_settings.api_v1_prefix == "/api/v1"
    assert csv_settings.log_level == "DEBUG"
    assert csv_settings.log_format == "json"

    json_settings = Settings(
        _env_file=None,
        cors_origins='["http://127.0.0.1:5173"]',
    )
    assert json_settings.cors_origins == ["http://127.0.0.1:5173"]


@pytest.mark.parametrize("env_name", ["staging", "production"])
def test_wildcard_cors_rejected_in_non_local_environments(env_name: str) -> None:
    """Reject wildcard '*' CORS origins in staging and production."""
    with pytest.raises(ValidationError, match="CORS_ORIGINS"):
        Settings(
            _env_file=None,
            app_env=env_name,
            database_url="postgresql+asyncpg://u:p@db.example.com:5432/app",
            redis_url="rediss://redis.example.com:6379/0",
            jwt_secret_key="a" * 40,
            payment_webhook_secret="whsec_placeholder_test",
            cors_origins="*",
        )


def test_wildcard_cors_disables_credentials_in_dev_middleware() -> None:
    """Defense-in-depth: never enable allow_credentials with wildcard '*' origins."""
    from app.main import create_app

    dev_app = create_app(Settings(_env_file=None, app_env="development", cors_origins="*"))
    cors_mw = next(m for m in dev_app.user_middleware if m.cls.__name__ == "CORSMiddleware")
    assert cors_mw.kwargs["allow_credentials"] is False

    explicit_app = create_app(
        Settings(_env_file=None, app_env="development", cors_origins="https://app.example.com")
    )
    explicit_mw = next(
        m for m in explicit_app.user_middleware if m.cls.__name__ == "CORSMiddleware"
    )
    assert explicit_mw.kwargs["allow_credentials"] is True
