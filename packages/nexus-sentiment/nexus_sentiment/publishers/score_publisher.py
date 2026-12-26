"""Atomic publisher for the scores of one article."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import structlog

if TYPE_CHECKING:
    from redis.asyncio import Redis


class ScorePublishError(Exception):
    """The scores of an article were not (or not completely) published.

    ``acked`` is True when the input message was acknowledged nevertheless: Redis does not roll back
    a transaction when one of its commands fails.
    """

    def __init__(self, message: str, *, acked: bool = False) -> None:
        super().__init__(message)
        self.acked = acked


class ScorePublisher:
    """Writes the scores of one article and ACKs its input message in one MULTI/EXEC.

    Never buffers: after a failure the input message stays pending and is scored again. The Redis
    client must not retry commands by itself, because a repeated EXEC would write the scores twice.
    """

    def __init__(self, redis: Redis[Any], stream: str, *, maxlen: int = 50000) -> None:
        self._redis = redis
        self._stream = stream
        self._maxlen = maxlen
        self._consecutive_failures = 0
        self._last_success_at: datetime | None = None
        self._logger = structlog.get_logger().bind(stream=stream)

    @property
    def stream(self) -> str:
        return self._stream

    @property
    def consecutive_failures(self) -> int:
        """Failed publishes since the last successful one."""
        return self._consecutive_failures

    @property
    def last_success_at(self) -> datetime | None:
        """UTC time of the last successful publish, None before the first one."""
        return self._last_success_at

    async def check_stream(self) -> None:
        """Raise RuntimeError if the output key exists and is not a stream."""
        key_type = await self._redis.type(self._stream)  # type: ignore[no-untyped-call]
        if key_type not in {"none", "stream"}:
            raise RuntimeError(f"Redis key {self._stream!r} is a {key_type}, not a stream")

    async def publish_and_ack(
        self,
        events: Sequence[dict[str, str]],
        *,
        ack_stream: str,
        group: str,
        message_id: str,
    ) -> bool:
        """Publish all events and ACK the input message, or do nothing.

        Returns True if the XACK removed the message from the pending list, False if it was not
        pending. Raises ScorePublishError for any failure.
        """
        try:
            async with self._redis.pipeline(transaction=True) as pipe:
                for fields in events:
                    pipe.xadd(self._stream, fields, maxlen=self._maxlen, approximate=True)
                pipe.xack(ack_stream, group, message_id)
                results = await pipe.execute(raise_on_error=False)
        except Exception as exc:
            self._consecutive_failures += 1
            raise ScorePublishError(str(exc)) from exc

        acked = bool(results[-1] == 1)
        errors = [result for result in results if isinstance(result, Exception)]
        if errors:
            self._consecutive_failures += 1
            self._logger.error(
                "fan_out_command_failed",
                message_id=message_id,
                acked=acked,
                error=str(errors[0]),
            )
            raise ScorePublishError(str(errors[0]), acked=acked) from errors[0]

        self._consecutive_failures = 0
        self._last_success_at = datetime.now(UTC)
        return acked
