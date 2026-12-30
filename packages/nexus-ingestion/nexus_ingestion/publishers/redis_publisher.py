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
from nexus_common.redis_client import ensure_stream_key
from nexus_common.schemas.enums import Severity
from nexus_common.schemas.health_alert import HealthAlert

if TYPE_CHECKING:
    from redis.asyncio import Redis

_OVERFLOW_LOG_INTERVAL = 60.0  # seconds between two redis_buffer_overflow lines of one outage
# Error replies that sending the command again cannot change. Every other failure is retried.
_PERMANENT_ERRORS = ("WRONGTYPE",)


def _is_refusal(result: object) -> bool:
    """True for the reply to a command that Redis will never accept."""
    return isinstance(result, Exception) and str(result).startswith(_PERMANENT_ERRORS)


class RedisPublisher:
    """Publishes events to a Redis Stream and keeps them in memory while Redis is unreachable.

    When XADD fails, the event starts a backlog in a bounded buffer. While a backlog exists,
    publish() only appends to it; a background task drains it in chunks, oldest first, so recovery
    does not depend on the next event. Events are written in the order of the publish() calls,
    except that concurrent calls racing the start of an outage may be buffered in another order.
    When the buffer is full the oldest events are dropped, which is logged, counted and reported
    by one alert after recovery.
    A command that Redis will never accept (the key is not a stream) is dropped, so that it does
    not block the backlog. Each drain that drops events this way logs their number; one alert is
    sent until Redis accepts an event again.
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
        self._refused_total = 0
        self._refusing = False  # Redis refused a command and has accepted none since
        self._refusal_to_alert: str | None = None  # error of the refusal not yet alerted
        self._health_callback = health_callback
        self._alert_adapter_id = alert_adapter_id or f"redis-publisher:{stream}"
        self._connected = True
        self._failure_was_refusal = False  # the latest failure to publish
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
    def refusing(self) -> bool:
        """True while not connected because Redis refuses the events, not an unreachable Redis."""
        return not self._connected and self._failure_was_refusal

    @property
    def dropped_total(self) -> int:
        """Events dropped by overflow since start."""
        return self._dropped_total

    async def check_stream(self) -> None:
        """Raise RuntimeError if the stream key exists and is not a stream."""
        await ensure_stream_key(self._redis, self._stream)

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
                    self._failure_was_refusal = _is_refusal(exc)  # the drain will drop it
                    self._buffer_append(fields)
                    return None
                self._connected = True
                self._refusing = False
                return cast(str, entry_id)
        except asyncio.CancelledError:
            self._buffer_append(fields)  # stop() sends the backlog after the callers are cancelled
            raise

    async def flush(self) -> int:
        """Send the backlog in chunks, oldest first, and stop at the first failure.

        A command leaves the buffer once Redis accepted or refused it, so a lost reply makes the
        next flush send the whole chunk again (at-least-once). Refused events are reported by one
        alert; once the buffer is empty, another reports the events dropped by overflow.

        Returns the number of events still buffered.
        """
        remaining = await self._drain()
        # Outside the lock: publish() must not wait for an alert.
        await self._report_refused()
        if not remaining:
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
                        results = await pipe.execute(raise_on_error=False)
                except Exception as exc:
                    self._connected = False
                    self._failure_was_refusal = False
                    self._logger.warning(
                        "redis_flush_failed", buffered=len(self._buffer), error=str(exc)
                    )
                    return len(self._buffer)
                else:
                    refused = [result for result in results if _is_refusal(result)]
                    failed = {
                        index: result
                        for index, result in enumerate(results)
                        if isinstance(result, Exception) and not _is_refusal(result)
                    }
                    evicted = self._evicted_in_flight  # the first ones of the chunk
                    for _ in range(self._in_flight):
                        self._buffer.popleft()
                    # Only the failed commands stay, at the head, unless overflow evicted them.
                    self._buffer.extendleft(chunk[i] for i in reversed(failed) if i >= evicted)
                    self._evicted_in_flight = sum(i < evicted for i in failed)  # these are lost
                    accepted = len(chunk) - len(refused) - len(failed)
                    flushed += accepted
                    if refused:
                        self._record_refused(len(refused), str(refused[0]))
                    elif accepted:
                        self._refusing = False
                    if failed:
                        self._connected = False
                        self._failure_was_refusal = False  # these are kept and sent again
                        self._logger.warning(
                            "redis_flush_failed",
                            buffered=len(self._buffer),
                            error=str(next(iter(failed.values()))),
                        )
                        return len(self._buffer)
                finally:
                    self._in_flight = 0
                    if self._evicted_in_flight:
                        self._record_dropped(self._evicted_in_flight)
                        self._evicted_in_flight = 0
            if flushed:
                self._connected = not self._refusing
                self._overflow_logged_at = None
                self._dropped_since_log = 0
                self._logger.info(
                    "redis_buffer_flushed", flushed=flushed, dropped=self._dropped_since_recovery
                )
            return 0

    def _record_refused(self, count: int, error: str) -> None:
        """Count and log events that Redis refused; the first of an episode is also alerted."""
        self._connected = False
        self._failure_was_refusal = True
        self._refused_total += count
        self._logger.error(
            "redis_events_refused", count=count, refused_total=self._refused_total, error=error
        )
        if not self._refusing:
            self._refusing = True
            self._refusal_to_alert = error

    async def _report_refused(self) -> None:
        """Send the alert for a new episode of refused events."""
        error, self._refusal_to_alert = self._refusal_to_alert, None
        if error is None:
            return
        try:
            await self._send_alert(
                "REDIS_PUBLISH_REFUSED",
                f"Events are being dropped because Redis refuses them: {error}",
                "redis_refused_alert_failed",
            )
        except asyncio.CancelledError:
            self._refusal_to_alert = error  # stop() flushes again and sends the alert
            raise

    async def _report_dropped(self) -> None:
        """Send one alert for the events dropped since the last recovery."""
        dropped, self._dropped_since_recovery = self._dropped_since_recovery, 0
        if not dropped:
            return
        try:
            await self._send_alert(
                "REDIS_BUFFER_OVERFLOW",
                f"{dropped} events were dropped while Redis was unreachable "
                f"(buffer limit {self._buffer_max})",
                "redis_overflow_alert_failed",
                dropped=dropped,
            )
        except asyncio.CancelledError:
            self._dropped_since_recovery += dropped  # stop() flushes again and sends the alert
            raise

    async def _send_alert(
        self, alert_type: str, message: str, failed_event: str, **context: object
    ) -> None:
        """Hand an alert to the health callback; its failure is logged as `failed_event`."""
        if not self._health_callback:
            return
        alert = HealthAlert(
            alert_type=alert_type,
            adapter_id=self._alert_adapter_id,
            severity=Severity.HIGH,
            timestamp=datetime.now(UTC),
            message=message,
        )
        try:
            result = self._health_callback(alert)
            if asyncio.iscoroutine(result):
                await result
        except Exception:
            self._logger.error(failed_event, exc_info=True, **context)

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
