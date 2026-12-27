"""Unit tests for the nexus-ingestion entry point wiring."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest


class _StopAfterRedis(Exception):
    """Raised by the patched factory to end ``run()`` right after the Redis client is created."""


async def test_run_uses_short_socket_timeout_and_single_retry(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)
    from nexus_ingestion import main

    factory = AsyncMock(side_effect=_StopAfterRedis)
    with patch.object(main, "create_redis_client", factory), pytest.raises(_StopAfterRedis):
        await main.run()

    factory.assert_awaited_once()
    assert factory.await_args.kwargs["socket_timeout"] == 5.0
    assert factory.await_args.kwargs["max_retries"] == 1


class _StopAtStart(Exception):
    """Raised by the patched service to end ``run()`` once all adapters are registered."""


@pytest.mark.parametrize(
    ("assets", "expected_adapters"),
    [
        ('["BTC/USDT"]', ["binance:exchange", "feed:news"]),
        ("[]", ["feed:news"]),  # news only: an exchange adapter would have nothing to watch
    ],
)
async def test_run_registers_exchange_adapter_only_with_assets(
    tmp_path, monkeypatch: pytest.MonkeyPatch, assets: str, expected_adapters: list[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)
    monkeypatch.setenv("NEXUS_SUBSCRIBED_ASSETS", assets)
    monkeypatch.setenv("NEXUS_NEWS_SOURCES", '[{"name": "feed", "url": "https://example.com/rss"}]')
    from nexus_ingestion import main

    registered: list[str] = []

    async def start(service: main.IngestionService) -> None:
        registered.extend(health.adapter_id for health in service.adapter_healths)
        raise _StopAtStart

    with (
        patch.object(main, "create_redis_client", AsyncMock()),
        patch.object(main.IngestionService, "start", start),
        patch.object(main, "logger") as logger,
        pytest.raises(_StopAtStart),
    ):
        await main.run()

    assert registered == expected_adapters
    disabled = [c for c in logger.info.call_args_list if c.args[0] == "exchange_adapter_disabled"]
    assert len(disabled) == (0 if "binance:exchange" in expected_adapters else 1)


async def test_run_wires_every_adapter_to_the_malformed_rate_check(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)
    monkeypatch.setenv("NEXUS_SUBSCRIBED_ASSETS", '["BTC/USDT"]')
    monkeypatch.setenv("NEXUS_NEWS_SOURCES", '[{"name": "feed", "url": "https://example.com/rss"}]')
    from nexus_ingestion import main

    wired: list[str] = []

    async def start(service: main.IngestionService) -> None:
        for adapter in service._adapters.values():
            adapter.record_malformed("invalid_price")
        raise _StopAtStart

    def record_malformed(detector: object, adapter_id: str, reason: str) -> None:
        wired.append(adapter_id)

    with (
        patch.object(main, "create_redis_client", AsyncMock()),
        patch.object(main.IngestionService, "start", start),
        patch.object(main.GapDetector, "record_malformed", record_malformed),
        pytest.raises(_StopAtStart),
    ):
        await main.run()

    assert wired == ["binance:exchange", "feed:news"]


async def test_run_flushes_the_drop_log_of_every_adapter_periodically(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)
    monkeypatch.setenv("NEXUS_SUBSCRIBED_ASSETS", '["BTC/USDT"]')
    monkeypatch.setenv("NEXUS_NEWS_SOURCES", '[{"name": "feed", "url": "https://example.com/rss"}]')
    from nexus_ingestion import main

    hooks: list = []

    def add_check_hook(detector: object, hook: object) -> None:
        hooks.append(hook)

    with (
        patch.object(main, "create_redis_client", AsyncMock()),
        patch.object(main.IngestionService, "start", AsyncMock(side_effect=_StopAtStart)),
        patch.object(main.GapDetector, "add_check_hook", add_check_hook),
        pytest.raises(_StopAtStart),
    ):
        await main.run()

    assert [(hook.__func__.__name__, hook.__self__.adapter_id) for hook in hooks] == [
        ("flush_drop_logs", "binance:exchange"),
        ("flush_drop_logs", "feed:news"),
    ]
