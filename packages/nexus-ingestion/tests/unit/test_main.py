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
