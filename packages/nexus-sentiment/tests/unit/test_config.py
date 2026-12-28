"""Unit tests for SentimentConfig."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError
from structlog.testing import capture_logs

# Fixture covering every TOML-mappable field with non-default values.
_ALL_FIELDS_TOML = Path(__file__).parent.parent / "fixtures" / "config_all_fields.toml"


@pytest.fixture(autouse=True)
def no_config_file_env(monkeypatch):
    """A NEXUS_CONFIG_FILE exported in the shell must not reach the tests."""
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)


class TestSentimentConfig:
    """Tests for SentimentConfig TOML loading and env var precedence."""

    def test_defaults(self, monkeypatch, tmp_path):
        monkeypatch.chdir(tmp_path)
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

    def test_init_overrides_env(self, monkeypatch, tmp_path):
        monkeypatch.chdir(tmp_path)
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
    def test_block_timeout_must_be_positive(self, monkeypatch, block_timeout, tmp_path):
        monkeypatch.chdir(tmp_path)
        from nexus_sentiment.config import SentimentConfig

        with pytest.raises(ValidationError):
            SentimentConfig(block_timeout=block_timeout)

    @pytest.mark.parametrize("block_timeout", [1, 5000, 30000])
    def test_redis_socket_timeout_exceeds_block_timeout(self, monkeypatch, block_timeout, tmp_path):
        monkeypatch.chdir(tmp_path)
        from nexus_sentiment.config import SentimentConfig

        config = SentimentConfig(block_timeout=block_timeout)
        assert config.redis_socket_timeout > block_timeout / 1000


class TestTextLimit:
    def test_max_text_chars_default_and_toml(self, monkeypatch, tmp_path):
        monkeypatch.chdir(tmp_path)
        from nexus_sentiment.config import SentimentConfig

        assert SentimentConfig().max_text_chars == 4000

        config_file = tmp_path / "config.toml"
        config_file.write_text("[sentiment]\nmax_text_chars = 250\n")
        monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))

        assert SentimentConfig().max_text_chars == 250

        monkeypatch.setenv("NEXUS_MAX_TEXT_CHARS", "300")

        assert SentimentConfig().max_text_chars == 300

    @pytest.mark.parametrize("max_text_chars", [0, -1])
    def test_max_text_chars_must_be_positive(self, monkeypatch, max_text_chars, tmp_path):
        monkeypatch.chdir(tmp_path)
        from nexus_sentiment.config import SentimentConfig

        with pytest.raises(ValidationError, match="max_text_chars"):
            SentimentConfig(max_text_chars=max_text_chars)


class TestSecrets:
    def test_repr_hides_dsn_and_redis_url(self, monkeypatch, tmp_path):
        monkeypatch.chdir(tmp_path)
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

        monkeypatch.chdir(tmp_path)
        assert SentimentConfig().max_deliveries == 3

        config_file = tmp_path / "config.toml"
        config_file.write_text("[sentiment]\nmax_deliveries = 7\n")
        monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))
        assert SentimentConfig().max_deliveries == 7

    def test_max_deliveries_must_be_at_least_one(self, monkeypatch, tmp_path):
        monkeypatch.chdir(tmp_path)
        from nexus_sentiment.config import SentimentConfig

        assert SentimentConfig(max_deliveries=1).max_deliveries == 1
        with pytest.raises(ValidationError):
            SentimentConfig(max_deliveries=0)

    def test_shutdown_timeout_default_and_toml(self, monkeypatch, tmp_path):
        from nexus_sentiment.config import SentimentConfig

        monkeypatch.chdir(tmp_path)
        assert SentimentConfig().shutdown_timeout == 10.0

        config_file = tmp_path / "config.toml"
        config_file.write_text("[sentiment]\nshutdown_timeout = 2.5\n")
        monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))
        assert SentimentConfig().shutdown_timeout == 2.5

    @pytest.mark.parametrize("shutdown_timeout", [0, -1])
    def test_shutdown_timeout_must_be_positive(self, monkeypatch, shutdown_timeout, tmp_path):
        monkeypatch.chdir(tmp_path)
        from nexus_sentiment.config import SentimentConfig

        with pytest.raises(ValidationError):
            SentimentConfig(shutdown_timeout=shutdown_timeout)


class TestConfigFile:
    def test_explicit_missing_config_file_raises(self, monkeypatch, tmp_path):
        monkeypatch.setenv("NEXUS_CONFIG_FILE", str(tmp_path / "missing.toml"))
        from nexus_sentiment.config import SentimentConfig

        with pytest.raises(ValueError, match="not a file"):
            SentimentConfig()

    def test_explicit_directory_as_config_file_raises(self, monkeypatch, tmp_path):
        monkeypatch.setenv("NEXUS_CONFIG_FILE", str(tmp_path))
        from nexus_sentiment.config import SentimentConfig

        with pytest.raises(ValueError, match="not a file"):
            SentimentConfig()


def _use_toml(tmp_path, monkeypatch, text: str) -> None:
    config_file = tmp_path / "config.toml"
    config_file.write_text(text, encoding="utf-8")
    monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))


class TestSharedSections:
    def test_sentiment_section_redis_url_and_dsn_override_shared_sections(
        self, monkeypatch, tmp_path
    ):
        _use_toml(
            tmp_path,
            monkeypatch,
            '[sentiment]\nredis_url = "redis://own:1"\ntimescaledb_dsn = "postgresql://own/x"\n'
            '[redis]\nurl = "redis://shared:6379"\n'
            '[timescaledb]\ndsn = "postgresql://shared/x"\n',
        )
        from nexus_sentiment.config import SentimentConfig

        config = SentimentConfig()

        assert config.redis_url.get_secret_value() == "redis://own:1"
        assert config.timescaledb_dsn.get_secret_value() == "postgresql://own/x"

    def test_input_stream_defaults_to_redis_news_events_stream(self, monkeypatch, tmp_path):
        _use_toml(tmp_path, monkeypatch, '[redis]\nnews_events_stream = "prod:news"\n')
        from nexus_sentiment.config import SentimentConfig

        assert SentimentConfig().input_stream == "prod:news"

    def test_sentiment_input_stream_beats_redis_section(self, monkeypatch, tmp_path):
        _use_toml(
            tmp_path,
            monkeypatch,
            '[sentiment]\ninput_stream = "own:news"\n[redis]\nnews_events_stream = "prod:news"\n',
        )
        from nexus_sentiment.config import SentimentConfig

        assert SentimentConfig().input_stream == "own:news"

        monkeypatch.setenv("NEXUS_INPUT_STREAM", "env:news")

        assert SentimentConfig().input_stream == "env:news"

    def test_news_events_stream_variable_sets_input_stream(self, monkeypatch, tmp_path):
        """The variable that renames the stream ingestion writes to; it beats config.toml."""
        _use_toml(
            tmp_path,
            monkeypatch,
            '[sentiment]\ninput_stream = "own:news"\n[redis]\nnews_events_stream = "toml:news"\n',
        )
        monkeypatch.delenv("NEXUS_INPUT_STREAM", raising=False)
        monkeypatch.setenv("NEXUS_NEWS_EVENTS_STREAM", "prod:news")
        from nexus_sentiment.config import SentimentConfig

        assert SentimentConfig().input_stream == "prod:news"

        monkeypatch.setenv("NEXUS_INPUT_STREAM", "env:news")

        assert SentimentConfig().input_stream == "env:news"


class TestValidation:
    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("processor_type", "finbret"),
            ("input_stream", ""),
            ("output_stream", ""),
            ("health_stream", ""),
            ("consumer_group", ""),
            ("asset_dictionary_path", ""),
            ("output_maxlen", 0),
            ("health_maxlen", 0),
            ("pending_claim_threshold", -1),
            ("claim_sweep_interval", 0),
            ("max_fan_out", 0),
            ("batch_size", 0),
            ("flush_interval", 0),
            ("flush_interval", float("inf")),
            ("shutdown_timeout", float("inf")),
            ("health_port", 0),
            ("health_port", 70000),
            ("log_env", "prod"),
            ("active_assets", []),
            ("active_assets", ""),
        ],
    )
    def test_invalid_values_rejected(self, monkeypatch, tmp_path, field, value):
        monkeypatch.chdir(tmp_path)
        from nexus_sentiment.config import SentimentConfig

        with pytest.raises(ValidationError) as excinfo:
            SentimentConfig(**{field: value})

        assert (field,) in [error["loc"] for error in excinfo.value.errors()]

    @pytest.mark.parametrize(
        "value",
        ["BTC/USDT,ETH/USDT", '["BTC/USDT","ETH/USDT"]', " BTC/USDT , ETH/USDT, "],
    )
    def test_active_assets_accepts_csv_and_json(self, monkeypatch, tmp_path, value):
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("NEXUS_ACTIVE_ASSETS", value)
        from nexus_sentiment.config import SentimentConfig

        assert SentimentConfig().active_assets == ["BTC/USDT", "ETH/USDT"]

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"redis_url": ["redis://:SECRET@x"]},
            {"timescaledb_dsn": {"password": "SECRET"}},  # pragma: allowlist secret
        ],
    )
    def test_validation_error_does_not_show_input_values(self, monkeypatch, tmp_path, kwargs):
        monkeypatch.chdir(tmp_path)
        from nexus_sentiment.config import SentimentConfig

        with pytest.raises(ValidationError) as excinfo:
            SentimentConfig(**kwargs)

        assert "SECRET" not in str(excinfo.value)
        assert "input_value" not in str(excinfo.value)


class TestUnknownToml:
    def test_unknown_toml_key_warns(self, monkeypatch, tmp_path):
        _use_toml(tmp_path, monkeypatch, "[sentiment]\ntypo_key = 1\n")
        from nexus_sentiment.config import SentimentConfig

        with capture_logs() as logs:
            SentimentConfig()

        assert [(log["event"], log["section"], log["key"]) for log in logs] == [
            ("toml_unknown_key", "sentiment", "typo_key")
        ]

    def test_unknown_toml_section_warns(self, monkeypatch, tmp_path):
        _use_toml(tmp_path, monkeypatch, '[sentimnet]\nprocessor_type = "finbert"\n')
        from nexus_sentiment.config import SentimentConfig

        with capture_logs() as logs:
            SentimentConfig()

        assert [(log["event"], log["section"]) for log in logs] == [
            ("toml_unknown_section", "sentimnet")
        ]

    def test_sentiment_section_that_is_not_a_table_warns(self, monkeypatch, tmp_path):
        _use_toml(tmp_path, monkeypatch, 'sentiment = "finbert"\n')
        from nexus_sentiment.config import SentimentConfig

        with capture_logs() as logs:
            SentimentConfig()

        assert [(log["event"], log["section"]) for log in logs] == [
            ("toml_section_not_a_table", "sentiment")
        ]

    @pytest.mark.parametrize("section", ["redis", "timescaledb"])
    def test_shared_section_that_is_not_a_table_warns(self, monkeypatch, tmp_path, section):
        _use_toml(tmp_path, monkeypatch, f'{section} = "somewhere:1234"\n')
        from nexus_sentiment.config import SentimentConfig

        with capture_logs() as logs:
            SentimentConfig()

        assert logs == [
            {"event": "toml_section_not_a_table", "log_level": "warning", "section": section}
        ]

    def test_ingestion_sections_not_warned(self, monkeypatch, tmp_path):
        _use_toml(
            tmp_path,
            monkeypatch,
            '[exchange]\nid = "kraken"\n[redis]\nbuffer_max = 1\n[timescaledb]\nqueue_maxsize = 1\n'
            "[news]\npoll_interval = 1\n[monitoring]\ngap_threshold = 1\n"
            "[supervisor]\nmax_restart_attempts = 1\n",
        )
        from nexus_sentiment.config import SentimentConfig

        with capture_logs() as logs:
            SentimentConfig()

        assert logs == []


def test_toml_all_sections_map_correctly(monkeypatch):
    """Drift protection: every TOML-mappable field must round-trip from the fixture file."""
    monkeypatch.setenv("NEXUS_CONFIG_FILE", str(_ALL_FIELDS_TOML))
    from nexus_sentiment.config import SentimentConfig

    c = SentimentConfig()

    assert c.processor_type == "finbert"
    assert c.redis_url.get_secret_value() == "redis://redis-host:6380"
    assert c.input_stream == "test:news"
    assert c.output_stream == "test:sentiment"
    assert c.health_stream == "test:health"
    assert c.consumer_group == "test-group"
    assert c.block_timeout == 100
    assert c.output_maxlen == 2000
    assert c.health_maxlen == 1000
    assert c.pending_claim_threshold == 30
    assert c.claim_sweep_interval == 10
    assert c.max_deliveries == 7
    assert c.shutdown_timeout == 2.5
    assert c.active_assets == ["ETH/USDT"]
    assert c.asset_dictionary_path == "test/dictionary.yaml"
    assert c.max_fan_out == 5
    assert c.max_text_chars == 250
    assert c.timescaledb_dsn.get_secret_value() == "postgresql://db:5433/testdb"
    assert c.batch_size == 100
    assert c.flush_interval == 1.5
    assert c.health_host == "0.0.0.0"
    assert c.health_port == 9091
    assert c.log_env == "development"


@pytest.mark.parametrize(
    ("variable", "url"),
    [
        ("NEXUS_REDIS_URL", "redis://:s3cr/etpw@host"),
        ("NEXUS_TIMESCALEDB_DSN", "postgresql://nexus:s3cr#etpw@host/db"),
    ],
)
def test_unescaped_password_fails_without_quoting_it(monkeypatch, tmp_path, variable, url):
    from nexus_sentiment.config import SentimentConfig

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv(variable, url)

    with pytest.raises(ValueError, match="percent-encode") as exc_info:
        SentimentConfig()

    assert "s3cr" not in str(exc_info.value)
