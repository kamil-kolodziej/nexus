"""Sentiment service configuration."""

from __future__ import annotations

import tomllib
from typing import Any, Literal

import structlog
from nexus_common.config import (
    StrList,
    check_url_encoding,
    resolve_config_path,
    warn_unknown_toml_keys,
)
from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

logger = structlog.get_logger()

# Keys of the [sentiment] TOML section; each one sets the field of the same name.
# Keys not listed here are reported as unknown.
_TOML_KEYS = (
    "processor_type",
    "redis_url",
    "input_stream",
    "output_stream",
    "health_stream",
    "consumer_group",
    "block_timeout",
    "output_maxlen",
    "health_maxlen",
    "pending_claim_threshold",
    "claim_sweep_interval",
    "max_deliveries",
    "shutdown_timeout",
    "active_assets",
    "asset_dictionary_path",
    "max_fan_out",
    "max_text_chars",
    "timescaledb_dsn",
    "batch_size",
    "flush_interval",
    "health_host",
    "health_port",
    "log_env",
)
# Sections that only the ingestion service checks for unknown keys.
_INGESTION_SECTIONS = frozenset(
    {"exchange", "redis", "timescaledb", "news", "monitoring", "supervisor"}
)
# Field -> (section, key) of a shared section, used when [sentiment] does not set the field.
_TOML_FALLBACKS = {
    "redis_url": ("redis", "url"),
    "timescaledb_dsn": ("timescaledb", "dsn"),
    # The stream that the ingestion service writes news to.
    "input_stream": ("redis", "news_events_stream"),
}


class _IngestionEnv(BaseSettings):
    """Variables of the ingestion service that this service follows."""

    model_config = SettingsConfigDict(env_prefix="NEXUS_")

    # Renames the stream that the ingestion service writes news to.
    news_events_stream: str | None = None


class SentimentConfig(BaseSettings):
    """Configuration for the nexus-sentiment service."""

    model_config = SettingsConfigDict(
        env_prefix="NEXUS_",
        env_nested_delimiter="__",
        # A startup traceback must not show credentials.
        hide_input_in_errors=True,
    )

    # Processor
    processor_type: Literal["vader", "finbert"] = "vader"

    # Redis
    redis_url: SecretStr = SecretStr("redis://localhost:6379")
    input_stream: str = Field(default="nexus:news-events", min_length=1)
    output_stream: str = Field(default="nexus:sentiment-events", min_length=1)
    health_stream: str = Field(default="nexus:sentiment-health-events", min_length=1)
    consumer_group: str = Field(default="nexus-sentiment-group", min_length=1)
    block_timeout: int = Field(default=5000, gt=0)
    output_maxlen: int = Field(default=50000, gt=0)
    health_maxlen: int = Field(default=5000, gt=0)

    # Consumer group
    pending_claim_threshold: int = Field(default=300, gt=0)
    claim_sweep_interval: int = Field(default=60, gt=0)
    max_deliveries: int = Field(default=3, ge=1)
    shutdown_timeout: float = Field(default=10.0, gt=0, allow_inf_nan=False)

    # Asset extraction
    active_assets: StrList = Field(default=["BTC/USDT"], min_length=1)
    asset_dictionary_path: str = Field(default="data/asset_dictionary.yaml", min_length=1)
    max_fan_out: int = Field(default=50, gt=0)

    # Inference
    max_text_chars: int = Field(default=4000, gt=0)

    # TimescaleDB
    timescaledb_dsn: SecretStr = SecretStr(
        "postgresql://nexus:nexus_dev@localhost:5432/nexus"  # pragma: allowlist secret
    )
    batch_size: int = Field(default=500, gt=0)
    flush_interval: float = Field(default=5.0, gt=0, allow_inf_nan=False)

    # Monitoring
    health_host: str = "127.0.0.1"
    health_port: int = Field(default=8081, ge=1, le=65535)
    log_env: Literal["production", "development"] = "production"

    @field_validator("redis_url", "timescaledb_dsn")
    @classmethod
    def _check_urls(cls, value: SecretStr) -> SecretStr:
        check_url_encoding(value.get_secret_value())
        return value

    @property
    def redis_socket_timeout(self) -> float:
        """Socket timeout in seconds; must exceed the XREADGROUP block time."""
        return self.block_timeout / 1000 + 5.0

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: Any,
        env_settings: Any,
        dotenv_settings: Any,
        file_secret_settings: Any,
    ) -> tuple[Any, ...]:
        return (
            init_settings,
            env_settings,
            cls._ingestion_env_settings_source,
            cls._toml_config_settings_source,
            dotenv_settings,
            file_secret_settings,
        )

    @classmethod
    def _ingestion_env_settings_source(cls, *_args: Any, **_kwargs: Any) -> dict[str, Any]:
        """NEXUS_NEWS_EVENTS_STREAM, used when NEXUS_INPUT_STREAM is not set."""
        stream = _IngestionEnv().news_events_stream
        return {} if stream is None else {"input_stream": stream}

    @classmethod
    def _toml_config_settings_source(cls, *_args: Any, **_kwargs: Any) -> dict[str, Any]:
        """Load settings from the [sentiment] section and the shared sections of config.toml."""
        config_path = resolve_config_path()
        if config_path is None:
            return {}

        with config_path.open("rb") as fh:
            raw = tomllib.load(fh)

        warn_unknown_toml_keys(
            raw, owned={"sentiment": _TOML_KEYS}, foreign_sections=_INGESTION_SECTIONS
        )

        sentiment = raw.get("sentiment")
        settings: dict[str, Any] = {}
        if isinstance(sentiment, dict):
            settings = {key: sentiment[key] for key in _TOML_KEYS if key in sentiment}

        for section in sorted({section for section, _ in _TOML_FALLBACKS.values()}):
            if section in raw and not isinstance(raw[section], dict):
                # The value is not logged: it can be a URL or a password.
                logger.warning("toml_section_not_a_table", section=section)

        for field, (section, key) in _TOML_FALLBACKS.items():
            values = raw.get(section)
            if isinstance(values, dict) and key in values:
                settings.setdefault(field, values[key])

        return settings
