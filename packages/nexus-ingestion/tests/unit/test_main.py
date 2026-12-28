"""Unit tests for the nexus-ingestion entry point wiring."""

from __future__ import annotations

import asyncio
import signal
import socket
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock, call, patch

import httpx
import pytest
import uvloop
from nexus_common.schemas.enums import EventType, Severity
from nexus_common.schemas.health_alert import HealthAlert
from nexus_common.schemas.market_event import MarketEvent
from nexus_ingestion import main
from nexus_ingestion.adapters.base import BaseAdapter


@pytest.fixture(autouse=True)
def _keep_logging_config(monkeypatch: pytest.MonkeyPatch) -> None:
    """The real function caches bound loggers, after which `capture_logs` captures nothing."""
    monkeypatch.setattr(main, "configure_logging", lambda **_kw: None)


class _StopAfterRedis(Exception):
    """Raised by the patched factory to end ``run()`` right after the Redis client is created."""


async def test_run_uses_short_socket_timeout_and_single_retry(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)
    factory = AsyncMock(side_effect=_StopAfterRedis)
    with patch.object(main, "create_redis_client", factory), pytest.raises(_StopAfterRedis):
        await main.run()

    factory.assert_awaited_once()
    assert factory.await_args.kwargs["socket_timeout"] == 5.0
    assert factory.await_args.kwargs["max_retries"] == 1


@pytest.mark.parametrize(
    ("message", "logged"),
    [
        ("Future exception was never retrieved", "Future exception was never retrieved"),
        # asyncio puts the repr of the callback's arguments, exceptions included, in this one
        ("Exception in callback f(RuntimeError('signature=SECRET'))", "Exception in callback"),
    ],
)
async def test_run_keeps_error_text_of_unhandled_loop_errors_out_of_the_log(
    tmp_path, monkeypatch: pytest.MonkeyPatch, message: str, logged: str
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)
    factory = AsyncMock(side_effect=_StopAfterRedis)
    with patch.object(main, "create_redis_client", factory), pytest.raises(_StopAfterRedis):
        await main.run()

    with patch.object(main, "logger") as logger:
        asyncio.get_running_loop().call_exception_handler(
            {"message": message, "exception": RuntimeError("GET https://x?signature=SECRET")}
        )

    logger.error.assert_called_once_with(
        "asyncio_unhandled_error", reason=logged, error_type="RuntimeError"
    )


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


class _FakeRedis:
    def __init__(self) -> None:
        self.added: list[tuple[str, dict[str, str]]] = []
        self.aclose = AsyncMock()

    async def xadd(self, stream: str, fields: dict[str, str], **_kwargs: Any) -> str:
        self.added.append((stream, fields))
        return "1-0"

    async def type(self, key: str) -> str:
        return "stream" if any(stream == key for stream, _ in self.added) else "none"


_PAYLOADS: dict[EventType, dict[str, Any]] = {
    EventType.TICK: {"bid": 100.0, "ask": 101.0, "last": 100.5, "volume_24h": 1.0},
    EventType.NEWS_ARTICLE: {
        "headline": "Bitcoin rallies",
        "body_summary": "",
        "url": "https://example.com/btc",
        "source_name": "test",
        "published_at": "2026-01-01T00:00:00+00:00",
        "related_assets": [],
    },
}


class _FakeExchangeAdapter(BaseAdapter):
    """Stands in for `ExchangeAdapter`: one tick, one article and one alert, then stays up."""

    def __init__(
        self,
        exchange_id: str,
        *,
        event_callback: Callable[[MarketEvent], Any],
        health_callback: Callable[[HealthAlert], Any],
        **_kwargs: Any,
    ) -> None:
        super().__init__(adapter_id=f"{exchange_id}:exchange", adapter_type="exchange")
        self._event_callback = event_callback
        self._health_callback = health_callback

    def expected_streams(self) -> list[tuple[str, EventType]]:
        return []

    async def connect(self) -> None:
        pass

    async def subscribe(self) -> None:
        pass

    async def run(self) -> None:
        for event_type, payload in _PAYLOADS.items():
            await self._emit_event(
                MarketEvent(
                    source=self.adapter_id,
                    asset="BTC/USDT",
                    timestamp=datetime.now(UTC),
                    event_type=event_type,
                    payload=payload,
                )
            )
        await self._health_callback(
            HealthAlert(
                alert_type="TEST_ALERT",
                adapter_id=self.adapter_id,
                severity=Severity.LOW,
                timestamp=datetime.now(UTC),
                message="test",
            )
        )
        await asyncio.Event().wait()

    async def stop(self) -> None:
        pass


class _Infrastructure:
    """Fake Redis, database and exchange for a `run()` that serves `/health` for real."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.redis = _FakeRedis()
        self.conn = MagicMock()
        self.conn.copy_records_to_table = AsyncMock()
        self.pool = MagicMock()
        self.pool.acquire.return_value.__aenter__.return_value = self.conn
        self.pool.close = AsyncMock()
        self.create_pool = AsyncMock(return_value=self.pool)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.health_port = sock.getsockname()[1]
        monkeypatch.setenv("NEXUS_HEALTH_PORT", str(self.health_port))
        monkeypatch.setattr(main, "create_redis_client", AsyncMock(return_value=self.redis))
        monkeypatch.setattr("asyncpg.create_pool", self.create_pool)
        monkeypatch.setattr(main, "ExchangeAdapter", _FakeExchangeAdapter)


async def _run_until_healthy_then_shut_down(
    monkeypatch: pytest.MonkeyPatch, infra: _Infrastructure
) -> httpx.Response:
    """Run the entry point, read `/health`, call the signal handlers and wait for the end."""
    handlers: dict[int, tuple[Callable[..., Any], tuple[Any, ...]]] = {}
    monkeypatch.setattr(
        asyncio.get_running_loop(),
        "add_signal_handler",
        lambda sig, callback, *args: handlers.update({sig: (callback, args)}),
    )
    task = asyncio.create_task(main.run())
    try:
        async with asyncio.timeout(10), httpx.AsyncClient(trust_env=False) as client:
            while True:
                if task.done():
                    task.result()
                    pytest.fail("run() returned without a shutdown signal")
                try:
                    response = await client.get(f"http://127.0.0.1:{infra.health_port}/health")
                    break
                except httpx.ConnectError:
                    await asyncio.sleep(0.05)
            while len(infra.redis.added) < 3:  # tick, article, alert
                if task.done():
                    task.result()
                    pytest.fail("run() returned without a shutdown signal")
                await asyncio.sleep(0.01)
        assert set(handlers) == {signal.SIGTERM, signal.SIGINT}
        for callback, args in handlers.values():
            callback(*args)
        await asyncio.wait_for(task, timeout=10)
    finally:
        task.cancel()
    return response


async def test_run_wires_and_shuts_down(monkeypatch: pytest.MonkeyPatch) -> None:
    dsn = "postgresql://wiring-test/nexus"
    monkeypatch.setenv("NEXUS_TIMESCALEDB_DSN", dsn)
    infra = _Infrastructure(monkeypatch)

    response = await _run_until_healthy_then_shut_down(monkeypatch, infra)

    assert response.status_code == 200
    body = response.json()
    assert body["serviceId"] == "nexus-ingestion"
    assert set(body["checks"]) == {"adapter:connections", "redis:publisher", "timescale:writer"}
    assert infra.create_pool.await_args.args == (dsn,)
    written = infra.conn.copy_records_to_table.await_args_list
    assert {c.args[0] for c in written} == {"market_events"}
    assert sum(len(c.kwargs["records"]) for c in written) == 2
    infra.pool.close.assert_awaited_once()
    infra.redis.aclose.assert_awaited_once()


async def test_run_uses_configured_stream_names(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NEXUS_MARKET_EVENTS_STREAM", "test:market")
    monkeypatch.setenv("NEXUS_NEWS_EVENTS_STREAM", "test:news")
    monkeypatch.setenv("NEXUS_HEALTH_EVENTS_STREAM", "test:health")
    infra = _Infrastructure(monkeypatch)

    await _run_until_healthy_then_shut_down(monkeypatch, infra)

    routed = [(s, f.get("event_type", f.get("alert_type"))) for s, f in infra.redis.added]
    assert sorted(routed) == [
        ("test:health", "TEST_ALERT"),
        ("test:market", "TICK"),
        ("test:news", "NEWS_ARTICLE"),
    ]


async def test_repeated_signals_log_one_shutdown_request(monkeypatch: pytest.MonkeyPatch) -> None:
    infra = _Infrastructure(monkeypatch)

    with patch.object(main, "logger") as logger:  # both handlers are called, one per signal
        await _run_until_healthy_then_shut_down(monkeypatch, infra)

    assert logger.info.call_args_list.count(call("shutdown_requested")) == 1


def _loop_factories_of_main(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Call ``main()`` without running anything; return the loop factory it asked for."""
    factories: list[Any] = []

    async def run() -> None:
        pass

    def asyncio_run(coro: Any, *, loop_factory: Any = None) -> None:
        coro.close()
        factories.append(loop_factory)

    monkeypatch.setattr(main, "run", run)
    monkeypatch.setattr(asyncio, "run", asyncio_run)
    main.main()
    return factories


def test_main_runs_on_uvloop_when_available(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _loop_factories_of_main(monkeypatch) == [uvloop.new_event_loop]


def test_main_falls_back_to_asyncio_without_uvloop(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "uvloop", None)  # makes `import uvloop` raise ImportError

    assert _loop_factories_of_main(monkeypatch) == [None]


class _StopBeforeWiring(Exception):
    """Ends ``run()`` at the first call after logging is set up."""


def test_main_logs_the_event_loop_after_logging_is_configured(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)
    calls = MagicMock()
    monkeypatch.setattr(main, "configure_logging", calls.configure_logging)
    monkeypatch.setattr(main, "logger", calls.logger)
    monkeypatch.setattr(main, "IngestionService", MagicMock(side_effect=_StopBeforeWiring))

    with pytest.raises(_StopBeforeWiring):
        main.main()

    assert calls.mock_calls[:2] == [
        call.configure_logging(env="production"),
        call.logger.info("uvloop_installed"),
    ]
