"""Runtime configuration (environment variables) and JSON logging setup."""

import json
import logging
import os
import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime


@dataclass(frozen=True)
class Settings:
    upstream_base_url: str = "https://hospital-directory.onrender.com"
    concurrency: int = 5
    connect_timeout_seconds: float = 5.0
    read_timeout_seconds: float = 30.0
    max_attempts: int = 3
    backoff_base_seconds: float = 0.5
    backoff_max_seconds: float = 8.0
    max_rows: int = 20
    max_file_bytes: int = 100 * 1024
    max_stored_batches: int = 1000
    log_level: str = "INFO"
    # Redis (Upstash REST API). When both are set, batch state lives in Redis instead of memory.
    redis_rest_url: str | None = None
    redis_rest_token: str | None = field(default=None, repr=False)
    batch_ttl_seconds: int = 7 * 24 * 3600
    # A serverless function cannot keep working after it has answered, so background mode is off there.
    background_enabled: bool = True
    # Stop a run after this long and return what is done, so the answer beats the platform's time limit.
    run_deadline_seconds: float | None = None

    def __post_init__(self) -> None:
        if self.concurrency < 1:
            raise ValueError("CONCURRENCY must be at least 1")
        if self.max_attempts < 1:
            raise ValueError("MAX_ATTEMPTS must be at least 1")

    @property
    def uses_redis(self) -> bool:
        return bool(self.redis_rest_url and self.redis_rest_token)

    @classmethod
    def from_env(cls) -> "Settings":
        env = os.environ
        serverless = bool(env.get("VERCEL"))  # Vercel sets VERCEL=1 in its functions
        background = env.get("ALLOW_BACKGROUND", "false" if serverless else "true")
        deadline = env.get("RUN_DEADLINE_SECONDS", "270" if serverless else "")
        return cls(
            upstream_base_url=env.get("UPSTREAM_BASE_URL", cls.upstream_base_url).rstrip("/"),
            concurrency=int(env.get("CONCURRENCY", cls.concurrency)),
            connect_timeout_seconds=float(env.get("CONNECT_TIMEOUT_SECONDS", cls.connect_timeout_seconds)),
            read_timeout_seconds=float(env.get("READ_TIMEOUT_SECONDS", cls.read_timeout_seconds)),
            max_attempts=int(env.get("MAX_ATTEMPTS", cls.max_attempts)),
            backoff_base_seconds=float(env.get("BACKOFF_BASE_SECONDS", cls.backoff_base_seconds)),
            backoff_max_seconds=float(env.get("BACKOFF_MAX_SECONDS", cls.backoff_max_seconds)),
            max_rows=int(env.get("MAX_ROWS", cls.max_rows)),
            max_file_bytes=int(env.get("MAX_FILE_BYTES", cls.max_file_bytes)),
            max_stored_batches=int(env.get("MAX_STORED_BATCHES", cls.max_stored_batches)),
            log_level=env.get("LOG_LEVEL", cls.log_level).upper(),
            # The Vercel Marketplace integration for Upstash uses the KV_* names.
            redis_rest_url=env.get("UPSTASH_REDIS_REST_URL") or env.get("KV_REST_API_URL"),
            redis_rest_token=env.get("UPSTASH_REDIS_REST_TOKEN") or env.get("KV_REST_API_TOKEN"),
            batch_ttl_seconds=int(env.get("BATCH_TTL_SECONDS", cls.batch_ttl_seconds)),
            background_enabled=background.strip().lower() in ("1", "true", "yes"),
            run_deadline_seconds=float(deadline) if deadline else None,
        )


# Attributes every LogRecord has; anything else was passed via `extra=` and is logged as a field.
# (color_message is uvicorn's ANSI-coloured copy of the message.)
_STANDARD_LOG_ATTRS = set(logging.LogRecord("", 0, "", 0, "", (), None).__dict__) | {
    "message",
    "asctime",
    "color_message",
}


class JsonFormatter(logging.Formatter):
    """One JSON object per line, so batch_id and row are searchable fields."""

    def format(self, record: logging.LogRecord) -> str:
        entry: dict[str, object] = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        entry.update({k: v for k, v in record.__dict__.items() if k not in _STANDARD_LOG_ATTRS})
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, default=str)


def configure_logging(level: str) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=level, handlers=[handler], force=True)
    # httpx logs every request at INFO without a batch_id; our own client logs cover it.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    # Route uvicorn's own lines through the same JSON handler, so the output is one format.
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):
        uvicorn_logger = logging.getLogger(name)
        uvicorn_logger.handlers.clear()
        uvicorn_logger.propagate = True
