"""Unit tests for the nexus-sentiment entry point wiring."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest


class _StopAfterRedis(Exception):
    """Raised by the patched factory to end ``run()`` right after the Redis client is created."""


async def test_run_derives_redis_socket_timeout_from_block_timeout(monkeypatch):
    monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
    monkeypatch.setenv("NEXUS_BLOCK_TIMEOUT", "12000")
    from nexus_sentiment import main

    factory = AsyncMock(side_effect=_StopAfterRedis)
    with patch.object(main, "create_redis_client", factory), pytest.raises(_StopAfterRedis):
        await main.run()

    factory.assert_awaited_once()
    assert factory.await_args.kwargs["socket_timeout"] == 17.0


async def test_run_creates_a_redis_client_that_never_retries(monkeypatch):
    monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
    from nexus_sentiment import main

    factory = AsyncMock(side_effect=_StopAfterRedis)
    with patch.object(main, "create_redis_client", factory), pytest.raises(_StopAfterRedis):
        await main.run()

    assert factory.await_args.kwargs["max_retries"] == 0


async def test_run_creates_a_redis_client_that_survives_invalid_utf8(monkeypatch):
    monkeypatch.setenv("NEXUS_CONFIG_FILE", "/nonexistent/config.toml")
    from nexus_sentiment import main

    factory = AsyncMock(side_effect=_StopAfterRedis)
    with patch.object(main, "create_redis_client", factory), pytest.raises(_StopAfterRedis):
        await main.run()

    assert factory.await_args.kwargs["encoding_errors"] == "replace"
