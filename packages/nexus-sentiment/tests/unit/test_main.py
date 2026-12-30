"""Unit tests for the nexus-sentiment entry point wiring."""

from __future__ import annotations

import asyncio
import signal
import socket
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, call, patch

import httpx
import pytest
import structlog
import uvloop
from nexus_common.schemas.enums import EventType
from nexus_common.schemas.market_event import MarketEvent
from nexus_sentiment import main

ASSET_DICTIONARY = Path(__file__).parents[4] / "data" / "asset_dictionary.yaml"


@pytest.fixture(autouse=True)
def _keep_logging_config(monkeypatch: pytest.MonkeyPatch) -> None:
    """The real function caches bound loggers, after which `capture_logs` captures nothing."""
    monkeypatch.setattr(main, "configure_logging", lambda **_kw: None)


@pytest.fixture(autouse=True)
def no_config_file_env(monkeypatch):
    """A NEXUS_CONFIG_FILE exported in the shell must not reach the tests."""
    monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)


class _StopAfterRedis(Exception):
    """Raised by the patched factory to end ``run()`` right after the Redis client is created."""


async def test_run_derives_redis_socket_timeout_from_block_timeout(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("NEXUS_BLOCK_TIMEOUT", "12000")
    factory = AsyncMock(side_effect=_StopAfterRedis)
    with patch.object(main, "create_redis_client", factory), pytest.raises(_StopAfterRedis):
        await main.run()

    factory.assert_awaited_once()
    assert factory.await_args.kwargs["socket_timeout"] == 17.0


async def test_run_creates_a_redis_client_that_never_retries(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    factory = AsyncMock(side_effect=_StopAfterRedis)
    with patch.object(main, "create_redis_client", factory), pytest.raises(_StopAfterRedis):
        await main.run()

    assert factory.await_args.kwargs["max_retries"] == 0


async def test_run_creates_a_redis_client_that_survives_invalid_utf8(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    factory = AsyncMock(side_effect=_StopAfterRedis)
    with patch.object(main, "create_redis_client", factory), pytest.raises(_StopAfterRedis):
        await main.run()

    assert factory.await_args.kwargs["encoding_errors"] == "replace"


async def test_run_exits_when_the_finbert_dependencies_are_missing(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("NEXUS_PROCESSOR_TYPE", "finbert")
    monkeypatch.setattr("nexus_sentiment.processors.finbert_processor._HAS_TRANSFORMERS", False)
    factory = AsyncMock(side_effect=_StopAfterRedis)
    with (
        patch.object(main, "create_redis_client", factory),
        structlog.testing.capture_logs() as logs,
        pytest.raises(SystemExit) as exit_info,
    ):
        await main.run()

    assert exit_info.value.code == 1
    errors = [e["event"] for e in logs if e["log_level"] == "error"]
    assert errors == ["finbert_dependencies_missing"]
    factory.assert_not_called()


async def test_run_says_how_to_add_the_finbert_dependencies(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("NEXUS_PROCESSOR_TYPE", "finbert")
    monkeypatch.setattr("nexus_sentiment.processors.finbert_processor._HAS_TRANSFORMERS", False)
    factory = AsyncMock(side_effect=_StopAfterRedis)
    with (
        patch.object(main, "create_redis_client", factory),
        structlog.testing.capture_logs() as logs,
        pytest.raises(SystemExit),
    ):
        await main.run()

    [message] = [e["message"] for e in logs if e["event"] == "finbert_dependencies_missing"]
    # In the image: the argument takes effect only when the image is built again.
    assert "NEXUS_PROCESSOR_TYPE=finbert docker compose up --build" in message
    # On a host.
    assert "add --extra finbert to your 'uv sync' command" in message
    assert "pip" not in message


ARTICLE = MarketEvent(
    source="test:news",
    asset=None,
    timestamp=datetime(2026, 1, 1, tzinfo=UTC),
    event_type=EventType.NEWS_ARTICLE,
    payload={
        "headline": "Bitcoin rallies",
        "body_summary": "",
        "url": "https://example.com/btc",
        "source_name": "test",
        "published_at": "2026-01-01T00:00:00+00:00",
        "related_assets": [],
    },
)


class _FakePipeline:
    def __init__(self, redis: _FakeRedis) -> None:
        self._redis = redis
        self._commands: list[tuple[str, Any]] = []

    async def __aenter__(self) -> _FakePipeline:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        pass

    def xadd(self, stream: str, fields: dict[str, str], **_kwargs: Any) -> None:
        self._commands.append(("xadd", (stream, fields)))

    def xack(self, stream: str, group: str, message_id: str) -> None:
        self._commands.append(("xack", (stream, group, message_id)))

    async def execute(self, **_kwargs: Any) -> list[Any]:
        for name, args in self._commands:
            (self._redis.added if name == "xadd" else self._redis.acked).append(args)
        return ["1-0" if name == "xadd" else 1 for name, _ in self._commands]


class _FakeRedis:
    """One new article, and one pending entry that has been delivered too often."""

    def __init__(self) -> None:
        self.groups: list[tuple[str, str]] = []
        self.added: list[tuple[str, dict[str, str]]] = []
        self.acked: list[tuple[str, str, str]] = []
        self._new = [("1-0", ARTICLE.to_redis_fields())]
        self._pending = [("0-1", {"payload": "{}"})]
        self.aclose = AsyncMock()

    async def xgroup_create(self, stream: str, group: str, **_kwargs: Any) -> None:
        self.groups.append((stream, group))

    async def type(self, _key: str) -> str:
        return "none"

    async def xreadgroup(
        self, _group: str, _consumer: str, streams: dict[str, str], **_kwargs: Any
    ) -> list[Any]:
        await asyncio.sleep(0.05)
        entries, self._new = self._new, []
        return [(next(iter(streams)), entries)] if entries else []

    async def xautoclaim(self, *_args: Any, **_kwargs: Any) -> tuple[str, list[Any], list[str]]:
        claimed, self._pending = self._pending, []
        return "0-0", claimed, []

    async def xpending_range(self, *_args: Any, **_kwargs: Any) -> list[dict[str, int]]:
        return [{"times_delivered": 100}]

    def pipeline(self, **_kwargs: Any) -> _FakePipeline:
        return _FakePipeline(self)

    async def xack(self, stream: str, group: str, message_id: str) -> None:
        self.acked.append((stream, group, message_id))

    async def xadd(self, stream: str, fields: dict[str, str], **_kwargs: Any) -> str:
        self.added.append((stream, fields))
        return "1-0"


class _Infrastructure:
    """Fake Redis and database for a `run()` that scores for real and serves `/health`."""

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
        monkeypatch.setenv("NEXUS_ASSET_DICTIONARY_PATH", str(ASSET_DICTIONARY))
        monkeypatch.setattr(main, "create_redis_client", AsyncMock(return_value=self.redis))
        monkeypatch.setattr("asyncpg.create_pool", self.create_pool)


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
            while len(infra.redis.added) < 2:  # score, alert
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
    assert body["serviceId"] == "nexus-sentiment"
    assert set(body["checks"]) == {"processor:inference", "redis:publisher", "timescale:writer"}
    assert infra.create_pool.await_args.args == (dsn,)
    written = infra.conn.copy_records_to_table.await_args_list
    assert [c.args[0] for c in written] == ["sentiment_scores"]
    infra.pool.close.assert_awaited_once()


async def test_run_uses_configured_stream_names(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("NEXUS_INPUT_STREAM", "test:in")
    monkeypatch.setenv("NEXUS_OUTPUT_STREAM", "test:out")
    monkeypatch.setenv("NEXUS_HEALTH_STREAM", "test:health")
    monkeypatch.setenv("NEXUS_CONSUMER_GROUP", "test-group")
    infra = _Infrastructure(monkeypatch)

    await _run_until_healthy_then_shut_down(monkeypatch, infra)

    assert infra.redis.groups == [("test:in", "test-group")]
    assert sorted(infra.redis.acked) == [
        ("test:in", "test-group", "0-1"),
        ("test:in", "test-group", "1-0"),
    ]
    routed = [(s, f.get("asset") or f.get("alert_type")) for s, f in infra.redis.added]
    assert sorted(routed) == [("test:health", "DEAD_LETTER_CLAIMED"), ("test:out", "BTC/USDT")]


async def test_capture_logs_still_works_after_run(monkeypatch: pytest.MonkeyPatch) -> None:
    infra = _Infrastructure(monkeypatch)
    await _run_until_healthy_then_shut_down(monkeypatch, infra)

    # `run()` has used this logger. Had it cached it, the logger would keep the configuration of
    # that moment and ignore the capture as soon as structlog is configured again.
    structlog.reset_defaults()
    with structlog.testing.capture_logs() as logs:
        main.logger.info("probe")

    assert [entry["event"] for entry in logs] == ["probe"]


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
    monkeypatch.setattr(main, "_create_processor", MagicMock(side_effect=_StopBeforeWiring))

    with pytest.raises(_StopBeforeWiring):
        main.main()

    assert calls.mock_calls[:2] == [
        call.configure_logging(env="production"),
        call.logger.info("uvloop_installed"),
    ]
