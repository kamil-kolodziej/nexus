"""Unit tests for IngestionConfig source precedence and TOML loading."""

from __future__ import annotations

import traceback
from pathlib import Path

import pydantic
import pytest
from nexus_ingestion.adapters.exchange_adapter import ExchangeAdapter
from nexus_ingestion.config import IngestionConfig, NewsSourceConfig, NewsSourceType
from structlog.testing import capture_logs

# Fixture covering every TOML-mappable field with non-default values.
_FIXTURES_DIR = Path(__file__).parent.parent / "fixtures"
_ALL_FIELDS_TOML = _FIXTURES_DIR / "config_all_fields.toml"


@pytest.fixture(autouse=True)
def clear_nexus_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Clear relevant env vars so each test controls precedence explicitly."""
    keys = [
        "NEXUS_CONFIG_FILE",
        "NEXUS_EXCHANGE_ID",
        "NEXUS_EXCHANGE_SANDBOX",
        "NEXUS_SUBSCRIBED_ASSETS",
        "NEXUS_EXCHANGE_API_KEY",
        "NEXUS_EXCHANGE_API_SECRET",
        "NEXUS_NEWS_SOURCES",
        "NAME",
        "TYPE",
        "URL",
    ]
    for key in keys:
        monkeypatch.delenv(key, raising=False)


def _write_config(path: Path, exchange_id: str = "kraken") -> None:
    path.write_text(
        f"""
[exchange]
id = "{exchange_id}"
sandbox = false
subscribed_assets = ["ETH/USDT", "BTC/USDT"]
""".strip()
        + "\n",
        encoding="utf-8",
    )


def test_toml_overrides_defaults(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config_file = tmp_path / "config.toml"
    _write_config(config_file, exchange_id="kraken")
    monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))

    config = IngestionConfig()

    assert config.exchange_id == "kraken"
    assert config.exchange_sandbox is False
    assert config.subscribed_assets == ["ETH/USDT", "BTC/USDT"]


def test_env_overrides_toml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config_file = tmp_path / "config.toml"
    _write_config(config_file, exchange_id="kraken")
    monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))
    monkeypatch.setenv("NEXUS_EXCHANGE_ID", "coinbase")

    config = IngestionConfig()

    assert config.exchange_id == "coinbase"


def test_init_overrides_env_and_toml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config_file = tmp_path / "config.toml"
    _write_config(config_file, exchange_id="kraken")
    monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))
    monkeypatch.setenv("NEXUS_EXCHANGE_ID", "coinbase")

    config = IngestionConfig(exchange_id="bybit")

    assert config.exchange_id == "bybit"


def test_toml_credentials_ignored_and_warned(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """api_key/api_secret in TOML must not load into config and must warn."""
    config_file = tmp_path / "config.toml"
    config_file.write_text(
        '[exchange]\napi_key = "secret"\napi_secret = "topsecret"\n',
        encoding="utf-8",
    )
    monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))

    config = IngestionConfig()

    assert config.exchange_api_key.get_secret_value() == ""
    assert config.exchange_api_secret.get_secret_value() == ""
    out = capsys.readouterr().out
    assert "ignored" in out
    assert "environment variables only" in out


def test_invalid_news_source_type_raises() -> None:
    """Unsupported source type must fail at parse time, not silently do nothing."""
    with pytest.raises(pydantic.ValidationError):
        NewsSourceConfig(name="a", url="https://x.example/rss", type="invalid")


def test_exchange_adapter_keeps_explicit_empty_assets() -> None:
    adapter = ExchangeAdapter("binance", assets=[])
    assert adapter._assets == []


def test_toml_all_sections_map_correctly(monkeypatch: pytest.MonkeyPatch) -> None:
    """Drift protection: every TOML-mappable field must round-trip from the fixture file.

    If a new field is added to IngestionConfig but forgotten in _toml_config_settings_source,
    its assertion here will fail because the loader returns the default instead of the
    non-default fixture value.
    """
    monkeypatch.setenv("NEXUS_CONFIG_FILE", str(_ALL_FIELDS_TOML))
    c = IngestionConfig()

    # exchange
    assert c.exchange_id == "kraken"
    assert c.exchange_sandbox is False
    assert c.subscribed_assets == ["ETH/USDT"]

    # redis
    assert c.redis_url.get_secret_value() == "redis://redis-host:6380"
    assert c.redis_buffer_max == 500
    assert c.market_events_stream == "test:market"
    assert c.news_events_stream == "test:news"
    assert c.health_events_stream == "test:health"
    assert c.market_events_maxlen == 50000
    assert c.news_events_maxlen == 2000
    assert c.health_events_maxlen == 1000

    # timescaledb
    assert c.timescaledb_dsn.get_secret_value() == "postgresql://user:pass@db:5433/testdb"
    assert c.batch_size == 100
    assert c.flush_interval == 2.5
    assert c.queue_maxsize == 1000

    # news
    assert c.news_poll_interval == 60

    # monitoring
    assert c.health_host == "0.0.0.0"
    assert c.health_port == 9090
    assert c.gap_threshold == 30
    assert c.timestamp_tolerance == 120
    assert c.malformed_rate_threshold == 5

    # supervisor
    assert c.max_restart_attempts == 5
    assert c.restart_backoff_base == 2.0
    assert c.restart_backoff_max == 30.0
    assert c.restart_reset_after == 120.0


def test_repr_hides_dsn_and_redis_url(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`repr` of the config shows neither the database password nor a Redis password."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NEXUS_TIMESCALEDB_DSN", raising=False)
    monkeypatch.setenv(
        "NEXUS_REDIS_URL",
        "redis://:topsecret@redis:6379",  # pragma: allowlist secret
    )

    text = repr(IngestionConfig())

    assert "nexus_dev" not in text
    assert "topsecret" not in text


def test_repr_does_not_show_news_feed_urls() -> None:
    url = "https://u:pw@news.example/rss?apikey=ABC123"  # pragma: allowlist secret
    config = IngestionConfig(news_sources=[{"name": "a", "url": url}])

    for text in (repr(config), str(config), repr(config.news_sources[0])):
        assert "news.example" not in text
        assert "ABC123" not in text
    assert config.news_sources[0].url == url


def test_explicit_missing_config_file_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("NEXUS_CONFIG_FILE", str(tmp_path / "missing.toml"))

    with pytest.raises(ValueError, match="not a file"):
        IngestionConfig()


def test_explicit_directory_as_config_file_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("NEXUS_CONFIG_FILE", str(tmp_path))

    with pytest.raises(ValueError, match="not a file"):
        IngestionConfig()


def test_empty_config_file_env_uses_defaults(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("NEXUS_CONFIG_FILE", "")

    assert IngestionConfig().exchange_id == "binance"


def _use_toml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, text: str) -> None:
    config_file = tmp_path / "config.toml"
    config_file.write_text(text, encoding="utf-8")
    monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))


def test_unknown_toml_section_warns(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _use_toml(tmp_path, monkeypatch, '[exchnge]\nid = "kraken"\n')

    with capture_logs() as logs:
        IngestionConfig()

    assert [(log["event"], log["section"]) for log in logs] == [("toml_unknown_section", "exchnge")]


def test_unknown_toml_key_warns(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _use_toml(tmp_path, monkeypatch, "[exchange]\nsandbx = false\n")

    with capture_logs() as logs:
        config = IngestionConfig()

    assert [(log["event"], log["section"], log["key"]) for log in logs] == [
        ("toml_unknown_key", "exchange", "sandbx")
    ]
    assert config.exchange_sandbox is True


def test_sentiment_section_not_warned(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _use_toml(tmp_path, monkeypatch, '[sentiment]\nprocessor_type = "vader"\n')

    with capture_logs() as logs:
        IngestionConfig()

    assert logs == []


def test_toml_credentials_log_only_one_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _use_toml(tmp_path, monkeypatch, '[exchange]\napi_key = "k"\napi_secret = "s"\n')

    with capture_logs() as logs:
        IngestionConfig()

    assert [log["event"] for log in logs] == ["toml_credentials_ignored"]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("redis_buffer_max", 0),
        ("market_events_maxlen", 0),
        ("news_events_maxlen", 0),
        ("health_events_maxlen", 0),
        ("batch_size", 0),
        ("flush_interval", 0),
        ("queue_maxsize", 0),
        ("news_poll_interval", -1),
        ("gap_threshold", 0),
        ("timestamp_tolerance", 0),
        ("malformed_rate_threshold", 0),
        ("restart_backoff_base", 0),
        ("restart_backoff_max", 0),
        ("max_restart_attempts", -1),
        ("exchange_id", ""),
        ("log_env", "prod"),
    ],
)
def test_non_positive_values_rejected(field: str, value: object) -> None:
    with pytest.raises(pydantic.ValidationError) as excinfo:
        IngestionConfig(**{field: value})

    assert (field,) in [error["loc"] for error in excinfo.value.errors()]


@pytest.mark.parametrize("port", [0, 65536])
def test_health_port_range(port: int) -> None:
    with pytest.raises(pydantic.ValidationError):
        IngestionConfig(health_port=port)


def test_backoff_max_below_base_rejected() -> None:
    with pytest.raises(pydantic.ValidationError, match="restart_backoff_max"):
        IngestionConfig(restart_backoff_base=5.0, restart_backoff_max=4.0)


def test_max_restart_attempts_zero_allowed() -> None:
    assert IngestionConfig(max_restart_attempts=0).max_restart_attempts == 0


def test_news_source_ignores_plain_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NAME", "from-shell")
    monkeypatch.setenv("TYPE", "xterm")
    monkeypatch.setenv("URL", "https://shell.example/rss")

    source = NewsSourceConfig(name="a", url="https://x.example/rss")

    assert (source.name, source.type.value, source.url) == ("a", "rss", "https://x.example/rss")
    with pytest.raises(pydantic.ValidationError):
        NewsSourceConfig()


@pytest.mark.parametrize(
    "source",
    [
        {"url": "https://x.example/rss"},
        {"name": "a"},
        {"name": "", "url": "https://x.example/rss"},
        {"name": "a", "url": ""},
    ],
)
def test_news_source_requires_name_and_url(source: dict[str, str]) -> None:
    with pytest.raises(pydantic.ValidationError):
        IngestionConfig(news_sources=[source])


@pytest.mark.parametrize(
    "url", ["ftp://x.example/rss", "x.example/rss", "https:///rss", "file:///etc/passwd"]
)
def test_news_source_rejects_non_http_url(url: str) -> None:
    with pytest.raises(pydantic.ValidationError, match="http"):
        NewsSourceConfig(name="a", url=url)


def test_news_source_accepts_plain_http() -> None:
    assert NewsSourceConfig(name="a", url="http://x.example/rss").url == "http://x.example/rss"


def test_news_source_rejects_unknown_key() -> None:
    with pytest.raises(pydantic.ValidationError, match="ulr"):
        NewsSourceConfig(name="a", url="https://x.example/rss", ulr="typo")


@pytest.mark.parametrize(
    "key",
    [
        "https://x.example/rss?token=SECRET",  # pragma: allowlist secret
        "SECRET",
        "a" * 40 + "SECRET",
    ],
)
def test_news_source_error_does_not_quote_a_key_that_could_be_a_secret(key: str) -> None:
    source = {"name": "a", "url": "https://x.example/rss", key: "x"}

    with pytest.raises(pydantic.ValidationError, match="<hidden>") as excinfo:
        IngestionConfig(news_sources=[source])

    assert "SECRET" not in "".join(traceback.format_exception(excinfo.value))
    assert "SECRET" not in str(excinfo.value.errors(include_context=False, include_input=False))


def test_news_source_unknown_key_error_lists_the_allowed_keys() -> None:
    with pytest.raises(pydantic.ValidationError, match=r"ulr.*name, type, url"):
        NewsSourceConfig(name="a", url="https://x.example/rss", ulr="typo")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"restart_backoff_base": 5.0, "restart_backoff_max": 4.0},
        {"news_sources": [{"url": "https://x.example/rss?token=SECRET"}]},
    ],
)
def test_validation_error_does_not_show_input_values(
    monkeypatch: pytest.MonkeyPatch, kwargs: dict[str, object]
) -> None:
    monkeypatch.setenv("NEXUS_EXCHANGE_API_KEY", "SECRET")

    with pytest.raises(pydantic.ValidationError) as excinfo:
        IngestionConfig(**kwargs)

    assert "SECRET" not in str(excinfo.value)
    assert "input_value" not in str(excinfo.value)


def test_news_source_error_does_not_show_url() -> None:
    with pytest.raises(pydantic.ValidationError) as excinfo:
        NewsSourceConfig(name="a", url="ftp://x.example/rss?token=SECRET")

    assert "SECRET" not in str(excinfo.value)
    assert "input_value" not in str(excinfo.value)


def test_duplicate_news_source_names_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _use_toml(
        tmp_path,
        monkeypatch,
        '[[news.sources]]\nname = "coindesk"\nurl = "https://x.example/1"\n'
        '[[news.sources]]\nname = "coindesk"\nurl = "https://x.example/2"\n',
    )

    with pytest.raises(pydantic.ValidationError, match="coindesk"):
        IngestionConfig()


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("A,B", ["A", "B"]),
        ('["A","B"]', ["A", "B"]),
        (" A , ", ["A"]),
        ("", []),
    ],
)
def test_subscribed_assets_accepts_csv_json_and_toml(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, value: str, expected: list[str]
) -> None:
    _use_toml(tmp_path, monkeypatch, '[exchange]\nsubscribed_assets = ["ETH/USDT"]\n')
    assert IngestionConfig().subscribed_assets == ["ETH/USDT"]

    monkeypatch.setenv("NEXUS_SUBSCRIBED_ASSETS", value)

    assert IngestionConfig().subscribed_assets == expected


@pytest.mark.parametrize(
    "url",
    [
        "https://user:SECRET@x\u2100.com/1",  # pragma: allowlist secret
        "https://[SECRET]/1",
    ],
)
def test_news_source_url_parse_error_does_not_show_url(url: str) -> None:
    with pytest.raises(pydantic.ValidationError, match="http") as excinfo:
        NewsSourceConfig(name="a", url=url)

    assert "SECRET" not in "".join(traceback.format_exception(excinfo.value))


def test_news_source_name_and_url_are_stripped() -> None:
    source = NewsSourceConfig(name=" a ", url=" https://x.example/rss\n")

    assert (source.name, source.url) == ("a", "https://x.example/rss")


@pytest.mark.parametrize(
    "source",
    [
        {"name": " ", "url": "https://x.example/rss"},
        {"name": "a", "url": " "},
    ],
)
def test_news_source_rejects_blank_name_and_url(source: dict[str, str]) -> None:
    with pytest.raises(pydantic.ValidationError):
        NewsSourceConfig(**source)


def test_news_source_names_differing_in_whitespace_are_duplicates() -> None:
    with pytest.raises(pydantic.ValidationError, match="duplicate"):
        IngestionConfig(
            news_sources=[
                {"name": "a", "url": "https://x.example/1"},
                {"name": "a ", "url": "https://x.example/2"},
            ]
        )


@pytest.mark.parametrize("port", ["abc", "99999", "0", "-1"])
def test_news_source_rejects_invalid_port(port: str) -> None:
    with pytest.raises(pydantic.ValidationError, match="http"):
        NewsSourceConfig(name="a", url=f"https://x.example:{port}/rss")


def test_news_source_accepts_port() -> None:
    url = "https://x.example:8443/rss"
    assert NewsSourceConfig(name="a", url=url).url == url


@pytest.mark.parametrize(
    "field",
    ["flush_interval", "restart_backoff_base", "restart_backoff_max", "restart_reset_after"],
)
def test_infinite_values_rejected(field: str) -> None:
    with pytest.raises(pydantic.ValidationError) as excinfo:
        IngestionConfig(**{field: float("inf")})

    assert (field,) in [error["loc"] for error in excinfo.value.errors()]


@pytest.mark.parametrize(
    ("text", "section"),
    [
        ('[[exchange]]\nid = "kraken"\n', "exchange"),
        ('exchange = "kraken"\n', "exchange"),
        ("[[news]]\npoll_interval = 60\n", "news"),
    ],
)
def test_section_that_is_not_a_table_warns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, text: str, section: str
) -> None:
    _use_toml(tmp_path, monkeypatch, text)

    with capture_logs() as logs:
        IngestionConfig()

    assert [(log["event"], log["section"]) for log in logs] == [
        ("toml_section_not_a_table", section)
    ]


@pytest.mark.parametrize("value", [0, -1.0])
def test_restart_reset_after_must_be_positive(value: float) -> None:
    with pytest.raises(pydantic.ValidationError, match="greater than 0"):
        IngestionConfig(restart_reset_after=value)


def test_news_source_type_is_str_enum() -> None:
    assert isinstance(NewsSourceType.RSS, str)
    assert NewsSourceType("rss") is NewsSourceType.RSS
    assert str(NewsSourceType.RSS) == "rss"


@pytest.mark.parametrize(
    ("variable", "url"),
    [
        ("NEXUS_REDIS_URL", "redis://:s3cr/etpw@host:6379"),
        ("NEXUS_REDIS_URL", "redis://:s3cr#etpw@host"),
        ("NEXUS_REDIS_URL", "redis://:s3cr?etpw@host"),
        ("NEXUS_REDIS_URL", "redis://:1234/s3cr@host"),
        ("NEXUS_REDIS_URL", "redis://:1234?s3cr@host"),
        ("NEXUS_REDIS_URL", "redis://:s3cr[etpw@host"),
        ("NEXUS_TIMESCALEDB_DSN", "postgresql://nexus:s3cr/etpw@host/db"),
        ("NEXUS_TIMESCALEDB_DSN", "postgresql://nexus:s3cr#etpw@host:5432/db"),
    ],
)
def test_unescaped_password_fails_without_quoting_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, variable: str, url: str
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)
    monkeypatch.setenv(variable, url)

    with pytest.raises(ValueError, match="percent-encode") as exc_info:
        IngestionConfig()

    text = "".join(traceback.format_exception(exc_info.value))
    assert "s3cr" not in text
    assert "1234" not in text


@pytest.mark.parametrize(
    ("variable", "url"),
    [
        ("NEXUS_REDIS_URL", "redis://:s3cr%2Fet%23pw@host:6379/0"),
        ("NEXUS_REDIS_URL", "redis://user:p@ss@[::1]:6379"),
        ("NEXUS_REDIS_URL", "redis://host:6379/0?password=p@ss"),
        ("NEXUS_REDIS_URL", "unix:///var/run/redis.sock"),
        (
            "NEXUS_TIMESCALEDB_DSN",
            "postgresql://u:pw@h1:5432,h2:5433/db",  # pragma: allowlist secret
        ),
        (
            "NEXUS_TIMESCALEDB_DSN",
            "postgresql:///db?host=/var/run/postgresql",  # pragma: allowlist secret
        ),
    ],
)
def test_usable_urls_are_accepted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, variable: str, url: str
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)
    monkeypatch.setenv(variable, url)

    IngestionConfig()


@pytest.mark.parametrize(
    "variable",
    [
        "NEXUS_MARKET_EVENTS_STREAM",
        "NEXUS_NEWS_EVENTS_STREAM",
        "NEXUS_HEALTH_EVENTS_STREAM",
    ],
)
def test_empty_stream_name_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, variable: str
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)
    monkeypatch.setenv(variable, "")

    with pytest.raises(pydantic.ValidationError, match="at least 1 character"):
        IngestionConfig()
