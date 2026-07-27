"""Application configuration.

Every value comes from the environment. There is no config file and no default
for anything secret: if UPTIME_DATABASE_URL is missing the process refuses to
start rather than falling back to something that happens to work locally.
"""

from functools import lru_cache
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="UPTIME_",
        env_file=None,
        extra="ignore",
    )

    # --- Database -----------------------------------------------------------
    # Must use the asyncpg driver; the sync driver would silently block the
    # event loop. Validated below rather than left as a runtime surprise.
    database_url: str

    db_pool_size: int = 5
    db_max_overflow: int = 5

    # --- Probe / incident behaviour -----------------------------------------
    # Consecutive failed checks required before an incident is opened.
    failure_threshold: int = Field(default=3, ge=1)

    # Open a tls_expiry incident when the leaf certificate has fewer than this
    # many days remaining.
    tls_expiry_warning_days: int = Field(default=14, ge=1)

    # --- Worker -------------------------------------------------------------
    # How long the worker waits for the database to become reachable at startup
    # before giving up and exiting non-zero.
    worker_db_startup_timeout_seconds: float = Field(default=30.0, gt=0)

    # Sleep between cycles when running with --loop. Irrelevant for --once.
    worker_loop_interval_seconds: float = Field(default=15.0, gt=0)

    # Maximum monitors probed concurrently within a single cycle.
    worker_max_concurrency: int = Field(default=10, ge=1)

    # Multiplier applied to a monitor's own timeout to derive the hard
    # backstop deadline for a single probe. Guards against a probe that hangs
    # somewhere httpx's timeout does not cover (e.g. a pathological DNS or TLS
    # handshake path).
    probe_hard_timeout_multiplier: float = Field(default=2.0, ge=1.0)

    # --- Alerting -----------------------------------------------------------
    # Optional: with no URL configured, alerting is a no-op and says so once.
    alert_webhook_url: str | None = None
    alert_webhook_timeout_seconds: float = Field(default=5.0, gt=0)

    # --- Logging ------------------------------------------------------------
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    @field_validator("database_url")
    @classmethod
    def _require_async_driver(cls, v: str) -> str:
        if not v.startswith("postgresql+asyncpg://"):
            raise ValueError(
                "UPTIME_DATABASE_URL must use the asyncpg driver, "
                "e.g. postgresql+asyncpg://user:pass@host:5432/dbname"
            )
        return v


@lru_cache
def get_settings() -> Settings:
    """Process-wide settings singleton.

    Cached so that FastAPI dependencies and the worker read identical values
    and so a missing variable fails once, loudly, at first access.
    """
    return Settings()  # type: ignore[call-arg]
