"""Application logging configuration with request-ID correlation."""

from contextvars import ContextVar
from datetime import datetime, timezone
import json
import logging
import sys
from typing import Literal

request_id_var: ContextVar[str] = ContextVar("request_id", default="-")

_HANDLER_TAG = "_tomato_live_handler"
_TEXT_FORMAT = (
    "%(asctime)s | %(levelname)-8s | %(name)s | request_id=%(request_id)s | %(message)s"
)


class RequestIdFilter(logging.Filter):
    """Attach the active request ID from ContextVar to every log record."""

    def filter(self, record: logging.LogRecord) -> bool:
        """Populate `record.request_id` without dropping any log records."""
        record.request_id = request_id_var.get()
        return True


class JsonFormatter(logging.Formatter):
    """Minimal structured JSON log formatter using the Python standard library."""

    def format(self, record: logging.LogRecord) -> str:
        """Serialize a log record as a single JSON line."""
        payload: dict[str, object] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "request_id": getattr(record, "request_id", "-"),
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def _build_formatter(log_format: Literal["text", "json"]) -> logging.Formatter:
    """Construct the configured formatter instance."""
    if log_format == "json":
        return JsonFormatter()
    return logging.Formatter(fmt=_TEXT_FORMAT, datefmt="%Y-%m-%dT%H:%M:%S%z")


def configure_logging(
    log_level: str = "INFO",
    log_format: Literal["text", "json"] = "text",
) -> None:
    """Configure root logging idempotently without removing external handlers (e.g., pytest)."""
    numeric_level = getattr(logging, log_level.upper(), logging.INFO)
    root_logger = logging.getLogger()
    root_logger.setLevel(numeric_level)

    formatter = _build_formatter(log_format)
    existing_handler: logging.Handler | None = next(
        (handler for handler in root_logger.handlers if getattr(handler, _HANDLER_TAG, False)),
        None,
    )

    if existing_handler is None:
        handler = logging.StreamHandler(sys.stdout)
        handler.setLevel(numeric_level)
        handler.setFormatter(formatter)
        handler.addFilter(RequestIdFilter())
        setattr(handler, _HANDLER_TAG, True)
        root_logger.addHandler(handler)
    else:
        existing_handler.setLevel(numeric_level)
        existing_handler.setFormatter(formatter)

    for logger_name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        logging.getLogger(logger_name).setLevel(numeric_level)

    # Never emit SQL statements or bound parameters (emails, password hashes, addresses) at INFO/DEBUG.
    logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)
