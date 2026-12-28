"""Unit tests for the helpers shared by the service configuration classes."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from nexus_common.config import (
    StrList,
    parse_str_list,
    resolve_config_path,
    warn_unknown_toml_keys,
)
from pydantic import TypeAdapter
from structlog.testing import capture_logs


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("BTC/USDT,ETH/USDT", ["BTC/USDT", "ETH/USDT"]),
        ('["BTC/USDT", "ETH/USDT"]', ["BTC/USDT", "ETH/USDT"]),
        (" BTC/USDT , ", ["BTC/USDT"]),
        ("", []),
        (["BTC/USDT", "ETH/USDT"], ["BTC/USDT", "ETH/USDT"]),
    ],
)
def test_parse_str_list(value: Any, expected: list[str]) -> None:
    assert parse_str_list(value) == expected


def test_parse_str_list_rejects_broken_json() -> None:
    with pytest.raises(ValueError):
        parse_str_list("[bad")


def test_resolve_config_path_unset_without_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)

    assert resolve_config_path() is None


@pytest.mark.parametrize("env_value", [None, ""])
def test_resolve_config_path_default_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, env_value: str | None
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)
    if env_value is not None:
        monkeypatch.setenv("NEXUS_CONFIG_FILE", env_value)
    (tmp_path / "config.toml").write_text("", encoding="utf-8")

    assert resolve_config_path() == Path("config.toml")


def test_resolve_config_path_explicit_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config_file = tmp_path / "other.toml"
    config_file.write_text("", encoding="utf-8")
    monkeypatch.setenv("NEXUS_CONFIG_FILE", str(config_file))

    assert resolve_config_path() == config_file


@pytest.mark.parametrize("name", ["missing.toml", "a-directory"])
def test_resolve_config_path_explicit_not_a_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    (tmp_path / "a-directory").mkdir()
    monkeypatch.setenv("NEXUS_CONFIG_FILE", str(tmp_path / name))

    with pytest.raises(ValueError, match="Docker creates a directory"):
        resolve_config_path()


def test_warn_unknown_toml_keys() -> None:
    raw = {
        "exchange": {"id": "kraken", "sandbx": False},
        "exchnge": {"id": "kraken"},
        "sentiment": {"anything": 1},
    }

    with capture_logs() as logs:
        warn_unknown_toml_keys(raw, owned={"exchange": {"id"}}, foreign_sections={"sentiment"})

    assert logs == [
        {
            "event": "toml_unknown_key",
            "section": "exchange",
            "key": "sandbx",
            "log_level": "warning",
        },
        {"event": "toml_unknown_section", "section": "exchnge", "log_level": "warning"},
    ]


def test_parse_str_list_keeps_non_strings() -> None:
    assert parse_str_list([1, " a ", None, " "]) == [1, "a", None]


@pytest.mark.parametrize("value", ["[1]", "[null]", [1], [True]])
def test_str_list_rejects_non_strings(value: Any) -> None:
    with pytest.raises(ValueError):
        TypeAdapter(StrList).validate_python(value)


@pytest.mark.parametrize("content", ["SECRET", [{"id": "SECRET"}], 5])
def test_warn_owned_section_that_is_not_a_table(content: Any) -> None:
    with capture_logs() as logs:
        warn_unknown_toml_keys(
            {"exchange": content}, owned={"exchange": {"id"}}, foreign_sections=set()
        )

    assert logs == [
        {"event": "toml_section_not_a_table", "section": "exchange", "log_level": "warning"}
    ]


@pytest.mark.parametrize(
    "name",
    [
        "Xk9qLm2NpQr7StUv",
        "redis://:hunter2@host",
        "a" * 64,
        "0f9d8c7b-6a5e-4d3c-2b1a-0f9e8d7c6b5a",
    ],
)
def test_unknown_toml_name_that_may_be_a_secret_is_not_logged(name: str) -> None:
    with capture_logs() as logs:
        warn_unknown_toml_keys(
            {"redis": {name: 1}, name: {}}, owned={"redis": {"url"}}, foreign_sections=()
        )

    assert [entry["event"] for entry in logs] == ["toml_unknown_key", "toml_unknown_section"]
    assert name not in str(logs)
