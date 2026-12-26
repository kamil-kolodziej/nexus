"""Unit tests for the Redis client factory."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, patch

import pytest
from nexus_common.redis_client import _sanitize_url, create_redis_client
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

Behaviour = Callable[[bytes, asyncio.StreamWriter], Awaitable[bool]]


@asynccontextmanager
async def _stub_redis(command: bytes, behaviour: Behaviour) -> AsyncIterator[tuple[str, list[int]]]:
    """A minimal RESP2 server: answers the handshake and PING, applies ``behaviour`` to ``command``.

    ``behaviour(data, writer)`` returns True to close the connection afterwards.
    Yields the URL and a one-element list counting how often ``command`` arrived.
    """
    seen = [0]

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while data := await reader.read(65536):
                if command in data:
                    seen[0] += 1
                    if await behaviour(data, writer):
                        writer.close()
                        return
                if b"HELLO" in data:
                    writer.write(b"-ERR unknown command\r\n")
                writer.write(
                    b"+OK\r\n" * data.count(b"SETINFO") + b"+PONG\r\n" * data.count(b"PING")
                )
                await writer.drain()
        except (ConnectionError, asyncio.CancelledError):
            return

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        yield f"redis://127.0.0.1:{port}/0?protocol=2", seen
    finally:
        server.close()


class TestSanitizeUrl:
    def test_strips_credentials_from_url(self) -> None:
        url = "redis://:mysecret@localhost:6379"
        result = _sanitize_url(url)
        assert "mysecret" not in result
        assert "localhost" in result

    def test_url_with_username_and_password(self) -> None:
        url = "redis://user:pass@redis.example.com:6379/0"  # pragma: allowlist secret
        result = _sanitize_url(url)
        assert "pass" not in result
        assert "user" not in result
        assert "redis.example.com" in result

    def test_url_without_credentials_unchanged(self) -> None:
        result = _sanitize_url("redis://localhost:6379")
        assert "localhost" in result
        assert "6379" in result

    def test_url_without_port(self) -> None:
        result = _sanitize_url("redis://localhost")
        assert "localhost" in result
        # Should not raise

    def test_query_string_removed(self) -> None:
        url = "redis://h:6379/0?username=u&password=s3cret"  # pragma: allowlist secret
        assert _sanitize_url(url) == "redis://h:6379/0"

    def test_fragment_removed(self) -> None:
        url = "redis://h:6379/0#s3cret"
        assert _sanitize_url(url) == "redis://h:6379/0"

    def test_ipv6_host_keeps_brackets(self) -> None:
        url = "redis://:pw@[::1]:6379/0"  # pragma: allowlist secret
        assert _sanitize_url(url) == "redis://[::1]:6379/0"


class TestCreateRedisClient:
    @pytest.mark.asyncio
    async def test_returns_redis_client_on_success(self) -> None:
        mock_client = AsyncMock()
        mock_client.ping = AsyncMock(return_value=True)

        with patch("nexus_common.redis_client.Redis") as mock_redis_cls:
            mock_redis_cls.from_url.return_value = mock_client
            client = await create_redis_client("redis://localhost:6379")

        assert client is mock_client
        mock_client.ping.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_ping_failure_propagates(self) -> None:
        mock_client = AsyncMock()
        mock_client.ping.side_effect = ConnectionError("Redis unreachable")

        with patch("nexus_common.redis_client.Redis") as mock_redis_cls:
            mock_redis_cls.from_url.return_value = mock_client
            with pytest.raises(ConnectionError):
                await create_redis_client("redis://localhost:6379")

    @pytest.mark.asyncio
    async def test_passes_decode_responses(self) -> None:
        mock_client = AsyncMock()

        with patch("nexus_common.redis_client.Redis") as mock_redis_cls:
            mock_redis_cls.from_url.return_value = mock_client
            await create_redis_client(decode_responses=False)

        call_kwargs = mock_redis_cls.from_url.call_args[1]
        assert call_kwargs["decode_responses"] is False

    @pytest.mark.asyncio
    async def test_encoding_errors_are_strict_unless_requested(self) -> None:
        mock_client = AsyncMock()

        with patch("nexus_common.redis_client.Redis") as mock_redis_cls:
            mock_redis_cls.from_url.return_value = mock_client
            await create_redis_client()
            default_kwargs = mock_redis_cls.from_url.call_args[1]
            await create_redis_client(encoding_errors="replace")
            explicit_kwargs = mock_redis_cls.from_url.call_args[1]

        assert default_kwargs["encoding_errors"] == "strict"
        assert explicit_kwargs["encoding_errors"] == "replace"

    @pytest.mark.asyncio
    async def test_socket_timeouts_are_always_explicit(self) -> None:
        mock_client = AsyncMock()

        with patch("nexus_common.redis_client.Redis") as mock_redis_cls:
            mock_redis_cls.from_url.return_value = mock_client
            await create_redis_client()
            default_kwargs = mock_redis_cls.from_url.call_args[1]
            await create_redis_client(socket_timeout=2.5, socket_connect_timeout=1.5)
            explicit_kwargs = mock_redis_cls.from_url.call_args[1]

        assert default_kwargs["socket_timeout"] is not None
        assert default_kwargs["socket_connect_timeout"] is not None
        assert explicit_kwargs["socket_timeout"] == 2.5
        assert explicit_kwargs["socket_connect_timeout"] == 1.5

    @pytest.mark.asyncio
    async def test_uses_asyncio_retry_class(self) -> None:
        mock_client = AsyncMock()

        with patch("nexus_common.redis_client.Redis") as mock_redis_cls:
            mock_redis_cls.from_url.return_value = mock_client
            await create_redis_client(max_retries=2)

        retry = mock_redis_cls.from_url.call_args[1]["retry"]
        assert type(retry).__module__ == "redis.asyncio.retry"
        assert retry._retries == 2

    @pytest.mark.asyncio
    async def test_default_url_is_localhost(self) -> None:
        mock_client = AsyncMock()

        with patch("nexus_common.redis_client.Redis") as mock_redis_cls:
            mock_redis_cls.from_url.return_value = mock_client
            await create_redis_client()

        call_args = mock_redis_cls.from_url.call_args[0]
        assert "localhost" in call_args[0]


class TestAgainstStubServer:
    @pytest.mark.asyncio
    async def test_command_is_retried_after_connection_reset(self) -> None:
        async def drop(_data: bytes, _writer: asyncio.StreamWriter) -> bool:
            return True

        async with _stub_redis(b"XADD", drop) as (url, attempts):
            client = await create_redis_client(url, max_retries=3)
            with pytest.raises(RedisConnectionError):
                await client.xadd("s", {"a": "b"})
            await client.aclose()

        assert attempts[0] == 4

    @pytest.mark.asyncio
    async def test_hung_server_fails_within_socket_timeout(self) -> None:
        async def never_answer(_data: bytes, _writer: asyncio.StreamWriter) -> bool:
            await asyncio.sleep(3600)
            return True

        async with _stub_redis(b"XADD", never_answer) as (url, _attempts):
            client = await create_redis_client(url, socket_timeout=0.3, max_retries=0)
            started = time.monotonic()
            with pytest.raises(RedisTimeoutError):
                await asyncio.wait_for(client.xadd("s", {"a": "b"}), timeout=5)
            elapsed = time.monotonic() - started
            await client.aclose()

        assert elapsed < 1

    @pytest.mark.asyncio
    async def test_idle_blocking_read_does_not_time_out(self) -> None:
        block_ms = 1000

        async def nil_after_block(_data: bytes, writer: asyncio.StreamWriter) -> bool:
            await asyncio.sleep(block_ms / 1000)
            writer.write(b"*-1\r\n")
            return False

        async with _stub_redis(b"XREADGROUP", nil_after_block) as (url, _attempts):
            client = await create_redis_client(
                url, socket_timeout=block_ms / 1000 + 5, max_retries=0
            )
            result = await client.xreadgroup("g", "c", {"s": ">"}, count=1, block=block_ms)
            await client.aclose()

        assert result == []
