"""Async Redis Stream publisher with self-healing buffer on disconnect."""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import time
from collections import deque
from collections.abc import Callable
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

import structlog
from nexus_common.schemas.enums import Severity
from nexus_common.schemas.health_alert import HealthAlert

if TYPE_CHECKING:
    from redis.asyncio import Redis

_OVERFLOW_LOG_INTERVAL = 60.0  # seconds between two redis_buffer_overflow lines of one outage


class RedisPublisher:
    """Publishes events to a Redis Stream and keeps them in memory while Redis is unreachable.

    When XADD fails, the event starts a backlog in a bounded buffer. While a backlog exists,
    publish() only appends to it; a background task drains it in chunks, oldest first, so recovery
    does not depend on the next event. Events are written in the order of the publish() calls,
    except that concurrent calls racing the start of an outage may be buffered in another order.
    When the buffer is full the oldest events are dropped, which is logged, counted and reported
    by one alert after recovery.
    Delivery is at-least-once: a chunk whose reply was lost is sent again.

    flush_interval: seconds between two drain attempts of the background task.
    drain_chunk: maximum number of commands in one pipeline.
    stop_timeout: seconds that stop() gives the final drain.
    """

    def __init__(
        self,
        redis: Redis[Any],
        stream: str,
        maxlen: int = 100000,
        buffer_max: int = 10000,
        *,
        flush_interval: float = 5.0,
        drain_chunk: int = 500,
        stop_timeout: float = 5.0,
        health_callback: Callable[[HealthAlert], Any] | None = None,
        alert_adapter_id: str | None = None,
    ) -> None:
        self._redis = redis
        self._stream = stream
        self._maxlen = maxlen
        self._flush_interval = flush_interval
        self._drain_chunk = drain_chunk
        self._stop_timeout = stop_timeout
        self._buffer: deque[dict[str, str]] = deque()
        self._buffer_max = buffer_max
        self._in_flight = 0  # events at the head of the buffer that flush() is sending now
        self._evicted_in_flight = 0  # of these, evicted by overflow before the outcome is known
        self._dropped_total = 0
        self._dropped_since_log = 0
        self._overflow_logged_at: float | None = None
        self._dropped_since_recovery = 0
        self._health_callback = health_callback
        self._alert_adapter_id = alert_adapter_id or f"redis-publisher:{stream}"
        self._connected = True
        self._lock = asyncio.Lock()
        self._running = False
        self._task: asyncio.Task[None] | None = None
        self._logger = structlog.get_logger().bind(stream=stream)

    @property
    def stream(self) -> str:
        return self._stream

    @property
    def buffer_size(self) -> int:
        return len(self._buffer)

    @property
    def connected(self) -> bool:
        return self._connected

    @property
    def dropped_total(self) -> int:
        """Events dropped by overflow since start."""
        return self._dropped_total

    async def start(self) -> None:
        """Start the background task that drains the backlog."""
        self._running = True
        self._task = asyncio.create_task(self._flush_loop(), name=f"redis-flush:{self._stream}")
        self._task.add_done_callback(self._on_flush_loop_done)

    async def stop(self) -> None:
        """Stop the background task and try once more, within stop_timeout, to send the backlog."""
        self._running = False
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self.flush(), timeout=self._stop_timeout)
        if self._buffer:
            self._logger.error(
                "redis_buffer_discarded_on_stop",
                count=len(self._buffer),
                dropped=self._dropped_since_recovery,
            )

    async def _flush_loop(self) -> None:
        while self._running:
            await asyncio.sleep(self._flush_interval)
            try:
                if self._buffer:
                    await self.flush()
            except Exception:
                self._logger.error("redis_flush_loop_error", exc_info=True)

    def _on_flush_loop_done(self, task: asyncio.Task[None]) -> None:
        if not task.cancelled() and (exc := task.exception()):
            self._logger.error("redis_flush_loop_crashed", error=str(exc), exc_info=exc)

    async def publish(self, fields: dict[str, str]) -> str | None:
        """Publish a single event to the Redis Stream.

        While a backlog exists the event only joins it: no network and no waiting. Otherwise
        concurrent callers serialize on an internal lock; an event that Redis does not accept
        starts a backlog. So does the event of a cancelled call, which may already have reached
        Redis and is then written twice.

        Returns the stream entry ID on success, None if buffered.
        """
        if self._buffer:
            self._buffer_append(fields)
            return None
        try:
            async with self._lock:
                if self._buffer:  # another caller failed while this one waited for the lock
                    self._buffer_append(fields)
                    return None
                try:
                    entry_id = await self._redis.xadd(
                        self._stream,
                        fields,
                        maxlen=self._maxlen,
                        approximate=True,
                    )
                except Exception as exc:
                    self._logger.warning("redis_publish_failed", buffer_size=0, error=str(exc))
                    self._connected = False
                    self._buffer_append(fields)
                    return None
                self._connected = True
                return cast(str, entry_id)
        except asyncio.CancelledError:
            self._buffer_append(fields)  # stop() sends the backlog after the callers are cancelled
            raise

    async def flush(self) -> int:
        """Send the backlog in chunks, oldest first, and stop at the first failure.

        A chunk leaves the buffer only after its pipeline succeeded, so a lost reply makes the
        next flush send it again (at-least-once). Once the buffer is empty, one alert reports the
        events dropped during the outage.

        Returns the number of events still buffered.
        """
        remaining = await self._drain()
        if not remaining:
            # Outside the lock: publish() must not wait for the alert.
            await self._report_dropped()
        return remaining

    async def _drain(self) -> int:
        async with self._lock:
            flushed = 0
            while self._buffer:
                chunk = list(itertools.islice(self._buffer, self._drain_chunk))
                self._in_flight = len(chunk)
                try:
                    async with self._redis.pipeline(transaction=False) as pipe:
                        for fields in chunk:
                            pipe.xadd(self._stream, fields, maxlen=self._maxlen, approximate=True)
                        await pipe.execute()
                except Exception as exc:
                    self._connected = False
                    self._logger.warning(
                        "redis_flush_failed", buffered=len(self._buffer), error=str(exc)
                    )
                    return len(self._buffer)
                else:
                    for _ in range(self._in_flight):
                        self._buffer.popleft()
                    self._evicted_in_flight = 0  # delivered, so not lost
                    flushed += len(chunk)
                finally:
                    self._in_flight = 0
                    if self._evicted_in_flight:
                        self._record_dropped(self._evicted_in_flight)
                        self._evicted_in_flight = 0
            if flushed:
                self._connected = True
                self._overflow_logged_at = None
                self._dropped_since_log = 0
                self._logger.info(
                    "redis_buffer_flushed", flushed=flushed, dropped=self._dropped_since_recovery
                )
            return 0

    async def _report_dropped(self) -> None:
        """Send one alert for the events dropped since the last recovery."""
        dropped, self._dropped_since_recovery = self._dropped_since_recovery, 0
        if not dropped or not self._health_callback:
            return
        alert = HealthAlert(
            alert_type="REDIS_BUFFER_OVERFLOW",
            adapter_id=self._alert_adapter_id,
            severity=Severity.HIGH,
            timestamp=datetime.now(UTC),
            message=(
                f"{dropped} events were dropped while Redis was unreachable "
                f"(buffer limit {self._buffer_max})"
            ),
        )
        try:
            result = self._health_callback(alert)
            if asyncio.iscoroutine(result):
                await result
        except asyncio.CancelledError:
            self._dropped_since_recovery += dropped  # stop() flushes again and sends the alert
            raise
        except Exception:
            self._logger.error("redis_overflow_alert_failed", dropped=dropped, exc_info=True)

    def _buffer_append(self, fields: dict[str, str]) -> None:
        """Add an event to the backlog; when it is full, the oldest event is dropped."""
        if len(self._buffer) >= self._buffer_max:
            self._buffer.popleft()
            if self._in_flight:
                self._in_flight -= 1
                self._evicted_in_flight += 1
            else:
                self._record_dropped(1)
        self._buffer.append(fields)

    def _record_dropped(self, count: int) -> None:
        """Count dropped events; log the first of an outage, then at most one line per interval."""
        self._dropped_total += count
        self._dropped_since_recovery += count
        self._dropped_since_log += count
        now = time.monotonic()
        if (
            self._overflow_logged_at is None
            or now - self._overflow_logged_at >= _OVERFLOW_LOG_INTERVAL
        ):
            self._logger.warning(
                "redis_buffer_overflow",
                dropped=self._dropped_since_log,
                dropped_total=self._dropped_total,
                buffer_max=self._buffer_max,
            )
            self._overflow_logged_at = now
            self._dropped_since_log = 0
