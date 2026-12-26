"""Unit tests for SentimentConfig."""

from __future__ import annotations

import pytest
from pydantic import ValidationError


class TestSentimentConfig:
    """Tests for SentimentConfig TOML loading and env var precedence."""

    def test_defaults(self, monkeypatch):
        monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
        from nexus_sentiment.config import SentimentConfig

        config = SentimentConfig()
        assert config.processor_type == "vader"
        assert config.redis_url.get_secret_value() == "redis://localhost:6379"
        assert config.input_stream == "nexus:news-events"
        assert config.output_stream == "nexus:sentiment-events"
        assert config.health_port == 8081
        assert config.max_fan_out == 50
        assert config.pending_claim_threshold == 300
        assert config.claim_sweep_interval == 60

    def test_toml_overrides_defaults(self, monkeypatch, tmp_path):
        toml_content = """
[sentiment]
processor_type = "finbert"
health_port = 9090
max_fan_out = 10
"""
        config_file = tmp_path / "config.toml"
        config_file.write_text(toml_content)
        monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))

        from nexus_sentiment.config import SentimentConfig

        config = SentimentConfig()
        assert config.processor_type == "finbert"
        assert config.health_port == 9090
        assert config.max_fan_out == 10

    def test_env_overrides_toml(self, monkeypatch, tmp_path):
        toml_content = """
[sentiment]
processor_type = "finbert"
"""
        config_file = tmp_path / "config.toml"
        config_file.write_text(toml_content)
        monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))
        monkeypatch.setenv("NEXUS_PROCESSOR_TYPE", "vader")

        from nexus_sentiment.config import SentimentConfig

        config = SentimentConfig()
        assert config.processor_type == "vader"

    def test_init_overrides_env(self, monkeypatch):
        monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
        monkeypatch.setenv("NEXUS_PROCESSOR_TYPE", "finbert")

        from nexus_sentiment.config import SentimentConfig

        config = SentimentConfig(processor_type="vader")
        assert config.processor_type == "vader"

    def test_redis_url_from_redis_section(self, monkeypatch, tmp_path):
        toml_content = """
[redis]
url = "redis://custom:6380"
"""
        config_file = tmp_path / "config.toml"
        config_file.write_text(toml_content)
        monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))

        from nexus_sentiment.config import SentimentConfig

        config = SentimentConfig()
        assert config.redis_url.get_secret_value() == "redis://custom:6380"

    def test_timescaledb_dsn_from_section(self, monkeypatch, tmp_path):
        toml_content = """
[timescaledb]
dsn = "postgresql://tsdb:5432/nexus"
"""
        config_file = tmp_path / "config.toml"
        config_file.write_text(toml_content)
        monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))

        from nexus_sentiment.config import SentimentConfig

        config = SentimentConfig()
        assert config.timescaledb_dsn.get_secret_value() == "postgresql://tsdb:5432/nexus"


class TestRedisTimeouts:
    @pytest.mark.parametrize("block_timeout", [0, -1])
    def test_block_timeout_must_be_positive(self, monkeypatch, block_timeout):
        monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
        from nexus_sentiment.config import SentimentConfig

        with pytest.raises(ValidationError):
            SentimentConfig(block_timeout=block_timeout)

    @pytest.mark.parametrize("block_timeout", [1, 5000, 30000])
    def test_redis_socket_timeout_exceeds_block_timeout(self, monkeypatch, block_timeout):
        monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
        from nexus_sentiment.config import SentimentConfig

        config = SentimentConfig(block_timeout=block_timeout)
        assert config.redis_socket_timeout > block_timeout / 1000


class TestTextLimit:
    def test_max_text_chars_default_and_toml(self, monkeypatch, tmp_path):
        monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
        from nexus_sentiment.config import SentimentConfig

        assert SentimentConfig().max_text_chars == 4000

        config_file = tmp_path / "config.toml"
        config_file.write_text("[sentiment]\nmax_text_chars = 250\n")
        monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))

        assert SentimentConfig().max_text_chars == 250

        monkeypatch.setenv("NEXUS_MAX_TEXT_CHARS", "300")

        assert SentimentConfig().max_text_chars == 300

    @pytest.mark.parametrize("max_text_chars", [0, -1])
    def test_max_text_chars_must_be_positive(self, monkeypatch, max_text_chars):
        monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
        from nexus_sentiment.config import SentimentConfig

        with pytest.raises(ValidationError, match="max_text_chars"):
            SentimentConfig(max_text_chars=max_text_chars)


class TestSecrets:
    def test_repr_hides_dsn_and_redis_url(self, monkeypatch):
        monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
        monkeypatch.delenv("NEXUS_TIMESCALEDB_DSN", raising=False)
        monkeypatch.setenv(
            "NEXUS_REDIS_URL",
            "redis://:topsecret@redis:6379",  # pragma: allowlist secret
        )
        from nexus_sentiment.config import SentimentConfig

        text = repr(SentimentConfig())

        assert "nexus_dev" not in text
        assert "topsecret" not in text


class TestDeliverySettings:
    def test_max_deliveries_default_and_toml(self, monkeypatch, tmp_path):
        from nexus_sentiment.config import SentimentConfig

        monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
        assert SentimentConfig().max_deliveries == 3

        config_file = tmp_path / "config.toml"
        config_file.write_text("[sentiment]\nmax_deliveries = 7\n")
        monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))
        assert SentimentConfig().max_deliveries == 7

    def test_max_deliveries_must_be_at_least_one(self, monkeypatch):
        monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
        from nexus_sentiment.config import SentimentConfig

        assert SentimentConfig(max_deliveries=1).max_deliveries == 1
        with pytest.raises(ValidationError):
            SentimentConfig(max_deliveries=0)

    def test_shutdown_timeout_default_and_toml(self, monkeypatch, tmp_path):
        from nexus_sentiment.config import SentimentConfig

        monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
        assert SentimentConfig().shutdown_timeout == 10.0

        config_file = tmp_path / "config.toml"
        config_file.write_text("[sentiment]\nshutdown_timeout = 2.5\n")
        monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))
        assert SentimentConfig().shutdown_timeout == 2.5

    @pytest.mark.parametrize("shutdown_timeout", [0, -1])
    def test_shutdown_timeout_must_be_positive(self, monkeypatch, shutdown_timeout):
        monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
        from nexus_sentiment.config import SentimentConfig

        with pytest.raises(ValidationError):
            SentimentConfig(shutdown_timeout=shutdown_timeout)
