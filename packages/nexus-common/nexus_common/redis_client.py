"""Async Redis connection factory with retry support."""

from __future__ import annotations

from typing import Any
from urllib.parse import urlparse, urlunparse

import structlog
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import ExponentialBackoff

logger = structlog.get_logger()


def _sanitize_url(url: str) -> str:
    """Keep only scheme, host:port and path of a Redis URL for safe logging.

    Credentials can be in the authority part or in the query string; both are dropped.
    """
    parsed = urlparse(url)
    hostport = parsed.netloc.rpartition("@")[2]  # drops user:password@, keeps [::1]:6379
    return urlunparse((parsed.scheme, hostport, parsed.path, "", "", ""))


async def ensure_stream_key(redis: Redis[Any], key: str) -> None:
    """Raise RuntimeError if the key exists and is not a stream."""
    key_type = await redis.type(key)  # type: ignore[no-untyped-call]
    if key_type not in {"none", "stream"}:
        raise RuntimeError(f"Redis key {key!r} is a {key_type}, not a stream")


async def create_redis_client(
    url: str = "redis://localhost:6379",
    *,
    decode_responses: bool = True,
    encoding_errors: str = "strict",
    max_retries: int = 3,
    socket_timeout: float | None = 10.0,
    socket_connect_timeout: float | None = 5.0,
) -> Redis[str]:
    """Create an async Redis client with explicit timeouts and exponential backoff retry.

    Both timeouts are always passed, so behaviour does not depend on the redis-py default (none in
    7.x, 5 s in 8.x). ``socket_timeout`` must exceed the block time of any blocking read made with
    the client. Connection and timeout errors are retried up to ``max_retries`` times; a command
    may be retried after the server already executed it, so ``XADD`` is at-least-once.
    With ``encoding_errors="strict"`` a reply that is not valid UTF-8 makes the whole command raise;
    a consumer that must get past such entries passes "replace".
    """
    retry = Retry(ExponentialBackoff(), retries=max_retries)
    client: Redis[str] = Redis.from_url(  # type: ignore[call-overload]
        url,
        decode_responses=decode_responses,
        encoding_errors=encoding_errors,
        socket_timeout=socket_timeout,
        socket_connect_timeout=socket_connect_timeout,
        retry=retry,
    )
    # Verify connectivity
    await client.ping()
    logger.info("redis_connected", url=_sanitize_url(url))
    return client
