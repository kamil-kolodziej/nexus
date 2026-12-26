"""The publish transaction reaches the server once, even when its connection dies."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import pytest
from nexus_common.redis_client import create_redis_client
from nexus_sentiment.publishers.score_publisher import ScorePublisher, ScorePublishError

HELLO_REPLY = b"%2\r\n$6\r\nserver\r\n$5\r\nredis\r\n$5\r\nproto\r\n:3\r\n"


async def _read_command(reader: asyncio.StreamReader) -> list[bytes]:
    """Read one RESP array of bulk strings."""
    count = int((await reader.readuntil(b"\r\n"))[1:])
    parts = []
    for _ in range(count):
        length = int((await reader.readuntil(b"\r\n"))[1:])
        parts.append((await reader.readexactly(length + 2))[:-2])
    return parts


@asynccontextmanager
async def _redis_dying_on_exec() -> AsyncIterator[tuple[str, list[str]]]:
    """A stub Redis that aborts the connection on EXEC; yields its URL and the commands it saw."""
    seen: list[str] = []

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        in_transaction = False
        try:
            while True:
                name = (await _read_command(reader))[0].decode().upper()
                seen.append(name)
                if name == "EXEC":
                    writer.transport.abort()
                    return
                if name == "HELLO":
                    writer.write(HELLO_REPLY)
                elif name == "PING":
                    writer.write(b"+PONG\r\n")
                elif in_transaction:
                    writer.write(b"+QUEUED\r\n")
                else:
                    in_transaction = name == "MULTI"
                    writer.write(b"+OK\r\n")
                await writer.drain()
        except (ConnectionError, asyncio.IncompleteReadError):
            writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    try:
        yield f"redis://127.0.0.1:{server.sockets[0].getsockname()[1]}", seen
    finally:
        server.close()


async def test_exec_is_sent_once_when_connection_dies():
    async with _redis_dying_on_exec() as (url, seen):
        redis = await create_redis_client(url, max_retries=0, socket_timeout=5.0)
        publisher = ScorePublisher(redis, "out")

        with pytest.raises(ScorePublishError) as caught:
            await publisher.publish_and_ack(
                [{"a": "1"}, {"a": "2"}], ack_stream="in", group="g", message_id="7-0"
            )
        await redis.aclose()

    assert caught.value.acked is False
    assert seen.count("EXEC") == 1
    assert seen[-5:] == ["MULTI", "XADD", "XADD", "XACK", "EXEC"]
