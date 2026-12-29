"""Ingestion-specific configuration."""

from __future__ import annotations

import tomllib
from enum import StrEnum
from typing import Annotated, Any, Literal, Self
from urllib.parse import urlsplit

import structlog
from nexus_common.config import (
    StrList,
    check_url_encoding,
    loggable_name,
    resolve_config_path,
    warn_unknown_toml_keys,
)
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    StringConstraints,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict

logger = structlog.get_logger()

# TOML section -> key -> IngestionConfig field. Keys not listed here are reported as unknown.
_TOML_FIELDS: dict[str, dict[str, str]] = {
    "exchange": {
        "id": "exchange_id",
        "sandbox": "exchange_sandbox",
        "subscribed_assets": "subscribed_assets",
    },
    "redis": {
        "url": "redis_url",
        "buffer_max": "redis_buffer_max",
        "market_events_stream": "market_events_stream",
        "news_events_stream": "news_events_stream",
        "health_events_stream": "health_events_stream",
        "market_events_maxlen": "market_events_maxlen",
        "news_events_maxlen": "news_events_maxlen",
        "health_events_maxlen": "health_events_maxlen",
    },
    "timescaledb": {
        "dsn": "timescaledb_dsn",
        "batch_size": "batch_size",
        "flush_interval": "flush_interval",
        "queue_maxsize": "queue_maxsize",
    },
    "news": {
        "poll_interval": "news_poll_interval",
        "sources": "news_sources",
    },
    "monitoring": {
        "health_host": "health_host",
        "health_port": "health_port",
        "gap_threshold": "gap_threshold",
        "timestamp_tolerance": "timestamp_tolerance",
        "malformed_rate_threshold": "malformed_rate_threshold",
        "log_env": "log_env",
    },
    "supervisor": {
        "max_restart_attempts": "max_restart_attempts",
        "restart_backoff_base": "restart_backoff_base",
        "restart_backoff_max": "restart_backoff_max",
        "restart_reset_after": "restart_reset_after",
    },
}
# Recognised in [exchange] only to say that they are ignored.
_TOML_CREDENTIAL_KEYS = frozenset({"api_key", "api_secret"})


class NewsSourceType(StrEnum):
    """Supported news source types."""

    RSS = "rss"


# Surrounding whitespace is removed before the length check.
_NonBlankStr = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class NewsSourceConfig(BaseModel):
    """Configuration for a single news source."""

    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    name: _NonBlankStr
    type: NewsSourceType = NewsSourceType.RSS
    url: _NonBlankStr = Field(repr=False)  # can carry credentials or an API token

    # Checked here because the error of `extra="forbid"` quotes the key, whatever was typed there.
    @model_validator(mode="before")
    @classmethod
    def _check_keys(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        unknown = [loggable_name(str(key)) for key in data if key not in cls.model_fields]
        if unknown:
            raise ValueError(
                f"unknown key in a news source: {', '.join(unknown)} "
                f"(allowed: {', '.join(cls.model_fields)})"
            )
        return data

    @field_validator("url")
    @classmethod
    def _check_url(cls, value: str) -> str:
        # The URL is never repeated in an error: it can carry credentials or an API token.
        message = "url must be an http:// or https:// URL with a host"
        try:
            parts = urlsplit(value)
            port = parts.port  # raises on a port that is not a number from 0 to 65535
        except ValueError:
            # The message of urllib can contain the netloc, credentials included.
            raise ValueError(message) from None
        if parts.scheme not in ("http", "https") or not parts.hostname or port == 0:
            raise ValueError(message)
        return value


class IngestionConfig(BaseSettings):
    """Configuration for the nexus-ingestion service."""

    model_config = SettingsConfigDict(
        env_prefix="NEXUS_",
        env_nested_delimiter="__",
        # A startup traceback must not show credentials or feed URLs.
        hide_input_in_errors=True,
    )

    # Exchange
    exchange_id: str = Field(default="binance", min_length=1)
    exchange_sandbox: bool = True
    exchange_api_key: SecretStr = SecretStr("")
    exchange_api_secret: SecretStr = SecretStr("")
    subscribed_assets: StrList = Field(default=["BTC/USDT"])

    # Redis
    redis_url: SecretStr = SecretStr("redis://localhost:6379")
    redis_buffer_max: int = Field(default=10000, gt=0)
    market_events_stream: str = Field(default="nexus:market-events", min_length=1)
    news_events_stream: str = Field(default="nexus:news-events", min_length=1)
    health_events_stream: str = Field(default="nexus:ingestion-health-events", min_length=1)
    market_events_maxlen: int = Field(default=100000, gt=0)
    news_events_maxlen: int = Field(default=10000, gt=0)
    health_events_maxlen: int = Field(default=5000, gt=0)

    # TimescaleDB
    timescaledb_dsn: SecretStr = SecretStr(
        "postgresql://nexus:nexus_dev@localhost:5432/nexus"  # pragma: allowlist secret
    )
    batch_size: int = Field(default=500, gt=0)
    flush_interval: float = Field(default=5.0, gt=0, allow_inf_nan=False)
    queue_maxsize: int = Field(default=50000, gt=0)

    # News
    news_poll_interval: int = Field(default=300, gt=0)
    news_sources: list[NewsSourceConfig] = Field(default_factory=list)

    # Monitoring
    health_host: str = "127.0.0.1"
    health_port: int = Field(default=8080, ge=1, le=65535)
    gap_threshold: int = Field(default=60, gt=0)
    timestamp_tolerance: int = Field(default=60, gt=0)
    malformed_rate_threshold: int = Field(default=2, gt=0)
    log_env: Literal["production", "development"] = (
        "production"  # "development" → human-readable console; default → JSON
    )

    # Supervisor
    max_restart_attempts: int = Field(default=10, ge=0)  # 0 = unlimited
    restart_backoff_base: float = Field(default=1.0, gt=0, allow_inf_nan=False)
    restart_backoff_max: float = Field(default=60.0, gt=0, allow_inf_nan=False)
    # Seconds of running without a crash after which the next crash starts a new attempt count.
    restart_reset_after: float = Field(default=600.0, gt=0, allow_inf_nan=False)

    @field_validator("redis_url", "timescaledb_dsn")
    @classmethod
    def _check_urls(cls, value: SecretStr) -> SecretStr:
        check_url_encoding(value.get_secret_value())
        return value

    @field_validator("news_sources")
    @classmethod
    def _check_unique_names(cls, sources: list[NewsSourceConfig]) -> list[NewsSourceConfig]:
        # The name is the adapter id, so a second source would replace the first.
        seen: set[str] = set()
        for source in sources:
            if source.name in seen:
                raise ValueError(f"duplicate news source name: {source.name!r}")
            seen.add(source.name)
        return sources

    @model_validator(mode="after")
    def _check_backoff_order(self) -> Self:
        if self.restart_backoff_max < self.restart_backoff_base:
            raise ValueError("restart_backoff_max must not be below restart_backoff_base")
        return self

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: Any,
        env_settings: Any,
        dotenv_settings: Any,
        file_secret_settings: Any,
    ) -> tuple[Any, ...]:
        # Precedence: explicit init args > env vars > config.toml > defaults.
        return (
            init_settings,
            env_settings,
            cls._toml_config_settings_source,
            dotenv_settings,
            file_secret_settings,
        )

    @classmethod
    def _toml_config_settings_source(cls, *_args: Any, **_kwargs: Any) -> dict[str, Any]:
        """Load settings from config.toml-like file into flat IngestionConfig fields."""
        config_path = resolve_config_path()
        if config_path is None:
            return {}

        with config_path.open("rb") as fh:
            raw = tomllib.load(fh)

        owned = {section: set(fields) for section, fields in _TOML_FIELDS.items()}
        owned["exchange"] |= _TOML_CREDENTIAL_KEYS
        warn_unknown_toml_keys(raw, owned=owned, foreign_sections={"sentiment"})

        exchange = raw.get("exchange")
        if isinstance(exchange, dict) and _TOML_CREDENTIAL_KEYS & exchange.keys():
            logger.warning(
                "toml_credentials_ignored",
                reason="Set NEXUS_EXCHANGE_API_KEY and NEXUS_EXCHANGE_API_SECRET "
                "via environment variables only.",
            )

        settings: dict[str, Any] = {}
        for section, fields in _TOML_FIELDS.items():
            values = raw.get(section)
            if not isinstance(values, dict):
                continue
            for key, target in fields.items():
                if key in values:
                    settings[target] = values[key]

        return settings
