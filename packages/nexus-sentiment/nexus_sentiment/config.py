"""Sentiment service configuration."""

from __future__ import annotations

from typing import Any

from nexus_common.config import resolve_config_path
from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - Python 3.10 fallback
    import tomli as tomllib  # type: ignore[no-redef]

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
# Field -> (section, key) of a shared section, used when [sentiment] does not set the field.
_TOML_FALLBACKS = {
    "redis_url": ("redis", "url"),
    "timescaledb_dsn": ("timescaledb", "dsn"),
    # The stream that the ingestion service writes news to.
    "input_stream": ("redis", "news_events_stream"),
}


class SentimentConfig(BaseSettings):
    """Configuration for the nexus-sentiment service."""

    model_config = SettingsConfigDict(
        env_prefix="NEXUS_",
        env_nested_delimiter="__",
    )

    # Processor
    processor_type: str = "vader"

    # Redis
    redis_url: SecretStr = SecretStr("redis://localhost:6379")
    input_stream: str = "nexus:news-events"
    output_stream: str = "nexus:sentiment-events"
    health_stream: str = "nexus:sentiment-health-events"
    consumer_group: str = "nexus-sentiment-group"
    block_timeout: int = Field(default=5000, gt=0)
    output_maxlen: int = 50000
    health_maxlen: int = 5000

    # Consumer group
    pending_claim_threshold: int = 300
    claim_sweep_interval: int = 60
    max_deliveries: int = Field(default=3, ge=1)
    shutdown_timeout: float = Field(default=10.0, gt=0)

    # Asset extraction
    active_assets: list[str] = Field(default=["BTC/USDT"])
    asset_dictionary_path: str = "data/asset_dictionary.yaml"
    max_fan_out: int = 50

    # Inference
    max_text_chars: int = Field(default=4000, gt=0)

    # TimescaleDB
    timescaledb_dsn: SecretStr = SecretStr(
        "postgresql://nexus:nexus_dev@localhost:5432/nexus"  # pragma: allowlist secret
    )
    batch_size: int = 500
    flush_interval: float = 5.0

    # Monitoring
    health_host: str = "127.0.0.1"
    health_port: int = 8081
    log_env: str = "production"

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
            cls._toml_config_settings_source,
            dotenv_settings,
            file_secret_settings,
        )

    @classmethod
    def _toml_config_settings_source(cls, *_args: Any, **_kwargs: Any) -> dict[str, Any]:
        """Load settings from the [sentiment] section and the shared sections of config.toml."""
        config_path = resolve_config_path()
        if config_path is None:
            return {}

        with config_path.open("rb") as fh:
            raw = tomllib.load(fh)

        sentiment = raw.get("sentiment")
        settings: dict[str, Any] = {}
        if isinstance(sentiment, dict):
            settings = {key: sentiment[key] for key in _TOML_KEYS if key in sentiment}

        for field, (section, key) in _TOML_FALLBACKS.items():
            values = raw.get(section)
            if isinstance(values, dict) and key in values:
                settings.setdefault(field, values[key])

        return settings
