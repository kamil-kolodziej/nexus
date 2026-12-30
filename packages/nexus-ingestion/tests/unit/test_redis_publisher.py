"""Unit tests for Redis publisher.

Tests buffer behavior on disconnect, the chunked drain on recovery, overflow
accounting, shutdown, MAXLEN configuration, and event ordering preservation.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import structlog
from nexus_common.schemas.enums import Severity
from nexus_common.schemas.health_alert import HealthAlert
from nexus_ingestion.config import IngestionConfig
from nexus_ingestion.publishers.redis_publisher import RedisPublisher
from nexus_ingestion.service import IngestionService
from redis.exceptions import ResponseError

_WRONGTYPE = "WRONGTYPE Operation against a key holding the wrong kind of value"


def _fields(n: int = 0) -> dict[str, str]:
    return {
        "source": "test:exchange",
        "asset": "BTC/USDT",
        "event_type": "TICK",
        "timestamp": "2026-03-22T14:30:00+00:00",
        "schema_version": "1.0.0",
        "payload": f'{{"bid": {100 + n}}}',
    }


def _always_failing_redis() -> MagicMock:
    """Mock Redis where both xadd and pipeline.execute always raise."""
    pipe_mock = MagicMock()
    pipe_mock.xadd = MagicMock(return_value=pipe_mock)
    pipe_mock.execute = AsyncMock(side_effect=ConnectionError("Redis down"))
    pipe_mock.__aenter__ = AsyncMock(return_value=pipe_mock)
    pipe_mock.__aexit__ = AsyncMock(return_value=False)

    redis = MagicMock()
    redis.xadd = AsyncMock(side_effect=ConnectionError("Redis down"))
    redis.pipeline = MagicMock(return_value=pipe_mock)
    return redis


class _FakeRedis:
    """In-memory stream that can be switched off.

    A pipeline sends all its commands in one `execute()`, which fails when Redis is down or when
    its number is in `failing_executes` (counted from 1). `on_execute` runs while it is in flight.
    A command whose payload is in `errors` gets that error reply and is not stored.
    """

    def __init__(self) -> None:
        self.up = False
        self.entries: list[dict[str, str]] = []
        self.chunk_sizes: list[int] = []  # commands of every execute(), failed ones included
        self.failing_executes: set[int] = set()
        self.on_execute: Callable[[], Awaitable[None]] | None = None
        self.errors: dict[str, str] = {}

    @property
    def payloads(self) -> list[str]:
        return [entry["payload"] for entry in self.entries]

    async def xadd(self, stream: str, fields: dict[str, str], **kwargs: object) -> str:
        if not self.up:
            raise ConnectionError("Redis down")
        if error := self.errors.get(fields["payload"]):
            raise ResponseError(error)
        self.entries.append(fields)
        return f"{len(self.entries)}-0"

    def pipeline(self, transaction: bool = True) -> _FakePipeline:
        return _FakePipeline(self)


class _FakePipeline:
    def __init__(self, redis: _FakeRedis) -> None:
        self._redis = redis
        self._commands: list[dict[str, str]] = []

    async def __aenter__(self) -> _FakePipeline:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        self._commands = []

    def xadd(self, stream: str, fields: dict[str, str], **kwargs: object) -> _FakePipeline:
        self._commands.append(fields)
        return self

    async def execute(self, raise_on_error: bool = True) -> list[str | ResponseError]:
        self._redis.chunk_sizes.append(len(self._commands))
        number = len(self._redis.chunk_sizes)
        if self._redis.on_execute:
            await self._redis.on_execute()
        if not self._redis.up or number in self._redis.failing_executes:
            raise ConnectionError("Redis down")
        results: list[str | ResponseError] = []
        for fields in self._commands:
            try:
                results.append(await self._redis.xadd("", fields))
            except ResponseError as error:
                results.append(error)
        if raise_on_error and (failed := [r for r in results if isinstance(r, ResponseError)]):
            raise failed[0]
        return results


class TestPublish:
    @pytest.mark.asyncio
    async def test_publish_calls_xadd(self) -> None:
        redis = AsyncMock()
        redis.xadd.return_value = "1234-0"
        pub = RedisPublisher(redis, "test:stream", maxlen=5000)

        entry_id = await pub.publish(_fields())
        assert entry_id == "1234-0"
        redis.xadd.assert_called_once()

    @pytest.mark.asyncio
    async def test_maxlen_passed_to_xadd(self) -> None:
        redis = AsyncMock()
        redis.xadd.return_value = "1234-0"
        pub = RedisPublisher(redis, "test:stream", maxlen=42)

        await pub.publish(_fields())
        call_kwargs = redis.xadd.call_args[1]
        assert call_kwargs["maxlen"] == 42
        assert call_kwargs["approximate"] is True


class TestBufferOnDisconnect:
    @pytest.mark.asyncio
    async def test_buffers_on_publish_failure(self) -> None:
        redis = AsyncMock()
        redis.xadd.side_effect = ConnectionError("Redis down")
        pub = RedisPublisher(redis, "test:stream", buffer_max=100)

        result = await pub.publish(_fields())
        assert result is None
        assert pub.buffer_size == 1

    @pytest.mark.asyncio
    async def test_buffer_respects_max_size(self) -> None:
        pub = RedisPublisher(_always_failing_redis(), "test:stream", buffer_max=3)

        # Publish 5, only last 3 kept
        for i in range(5):
            await pub.publish(_fields(i))
        assert pub.buffer_size == 3

    @pytest.mark.asyncio
    async def test_continues_buffering_after_disconnect(self) -> None:
        pub = RedisPublisher(_always_failing_redis(), "test:stream", buffer_max=100)

        await pub.publish(_fields(0))
        await pub.publish(_fields(1))
        assert pub.buffer_size == 2

    @pytest.mark.asyncio
    async def test_no_pipeline_per_event_while_down(self) -> None:
        redis = _always_failing_redis()
        pub = RedisPublisher(redis, "test:stream", buffer_max=10_000)
        await pub.publish(_fields(0))

        for i in range(1, 1001):
            assert await pub.publish(_fields(i)) is None

        assert redis.pipeline.call_count == 0
        assert redis.xadd.await_count == 1  # only the publish that found Redis down
        assert pub.buffer_size == 1001

    @pytest.mark.asyncio
    async def test_overflow_logged_and_counted(self) -> None:
        redis = _FakeRedis()
        pub = RedisPublisher(redis, "test:stream", buffer_max=3)

        with structlog.testing.capture_logs() as logs:
            for i in range(4):
                await pub.publish(_fields(i))

        assert pub.dropped_total == 1
        overflow = [e for e in logs if e["event"] == "redis_buffer_overflow"]
        assert [(e["log_level"], e["dropped"]) for e in overflow] == [("warning", 1)]
        redis.up = True
        await pub.flush()
        assert redis.payloads == ['{"bid": 101}', '{"bid": 102}', '{"bid": 103}']

    @pytest.mark.asyncio
    async def test_overflow_log_not_per_event(self) -> None:
        redis = _FakeRedis()
        pub = RedisPublisher(redis, "test:stream", buffer_max=10)

        with (
            structlog.testing.capture_logs() as logs,
            patch("nexus_ingestion.publishers.redis_publisher.time") as clock,
        ):
            clock.monotonic.return_value = 1000.0
            for i in range(110):  # 100 drops: the first one is logged
                await pub.publish(_fields(i))
            clock.monotonic.return_value = 1059.0
            await pub.publish(_fields())
            clock.monotonic.return_value = 1060.0
            await pub.publish(_fields())  # 101 drops since the last line

            redis.up = True
            await pub.flush()
            redis.up = False
            for i in range(11):  # a new episode is logged at once
                await pub.publish(_fields(i))

        overflow = [e["dropped"] for e in logs if e["event"] == "redis_buffer_overflow"]
        assert overflow == [1, 101, 1]
        assert pub.dropped_total == 103


class TestCancelledPublish:
    """A publish() that is cancelled keeps its event for the next flush."""

    @pytest.mark.parametrize("waiting_for", ["xadd", "lock"])
    @pytest.mark.asyncio
    async def test_cancelled_publish_keeps_the_event(self, waiting_for: str) -> None:
        redis = _FakeRedis()
        redis.up = True
        in_xadd = asyncio.Event()
        release = asyncio.Event()
        store = redis.xadd

        async def slow_first_xadd(stream: str, fields: dict[str, str], **kwargs: object) -> str:
            if not in_xadd.is_set():
                in_xadd.set()
                await release.wait()
            return await store(stream, fields)

        redis.xadd = slow_first_xadd  # type: ignore[method-assign]
        pub = RedisPublisher(redis, "test:stream")
        first = asyncio.create_task(pub.publish(_fields(0)))
        await in_xadd.wait()
        if waiting_for == "lock":
            cancelled = asyncio.create_task(pub.publish(_fields(1)))
            await asyncio.sleep(0)
        else:
            cancelled = first

        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        release.set()
        await asyncio.gather(first, return_exceptions=True)
        await pub.stop()

        expected = ['{"bid": 100}'] if waiting_for == "xadd" else ['{"bid": 100}', '{"bid": 101}']
        assert redis.payloads == expected


class TestSelfHealingRecovery:
    """flush() drains the buffer in FIFO order once Redis is back."""

    @staticmethod
    def _build_pipe_mock(execute_side_effect: list[object]) -> MagicMock:
        pipe_mock = MagicMock()
        pipe_mock.xadd = MagicMock(return_value=pipe_mock)
        pipe_mock.execute = AsyncMock(side_effect=execute_side_effect)
        pipe_mock.__aenter__ = AsyncMock(return_value=pipe_mock)
        pipe_mock.__aexit__ = AsyncMock(return_value=False)
        return pipe_mock

    @pytest.mark.asyncio
    async def test_flush_drains_backlog_after_recovery(self) -> None:
        pipe_mock = self._build_pipe_mock([ConnectionError("still down"), ["10-0", "20-0"]])
        redis = MagicMock()
        redis.xadd = AsyncMock(side_effect=ConnectionError("down"))
        redis.pipeline = MagicMock(return_value=pipe_mock)

        pub = RedisPublisher(redis, "test:stream", buffer_max=100)

        assert await pub.publish(_fields(0)) is None
        assert await pub.publish(_fields(1)) is None
        assert await pub.flush() == 2
        assert pub.buffer_size == 2
        assert pub.connected is False

        assert await pub.flush() == 0

        assert pub.buffer_size == 0
        assert pub.connected is True

    @pytest.mark.asyncio
    async def test_drain_failure_keeps_events_buffered(self) -> None:
        pipe_mock = self._build_pipe_mock(
            [ConnectionError("still down"), ConnectionError("still down")]
        )
        redis = MagicMock()
        redis.xadd = AsyncMock(side_effect=ConnectionError("down"))
        redis.pipeline = MagicMock(return_value=pipe_mock)

        pub = RedisPublisher(redis, "test:stream", buffer_max=100)

        for i in range(3):
            await pub.publish(_fields(i))
        await pub.flush()
        result = await pub.flush()

        assert result == 3
        assert pub.buffer_size == 3
        assert pub.connected is False

    @pytest.mark.asyncio
    async def test_drain_preserves_fifo_order(self) -> None:
        redis = _FakeRedis()
        pub = RedisPublisher(redis, "test:stream", buffer_max=100)
        for i in range(5):
            await pub.publish(_fields(i))
        await pub.flush()  # still down

        redis.up = True
        await pub.flush()

        assert redis.payloads == [f'{{"bid": {100 + i}}}' for i in range(5)]
        assert pub.buffer_size == 0
        assert pub.connected is True

    @pytest.mark.asyncio
    async def test_chunked_drain_resumes_after_partial_failure(self) -> None:
        redis = _FakeRedis()
        pub = RedisPublisher(redis, "test:stream", drain_chunk=2)
        for i in range(5):
            await pub.publish(_fields(i))
        redis.up = True
        redis.failing_executes = {2}

        assert await pub.flush() == 3
        assert redis.payloads == ['{"bid": 100}', '{"bid": 101}']
        assert pub.buffer_size == 3
        assert pub.connected is False

        assert await pub.flush() == 0
        assert redis.payloads == [f'{{"bid": {100 + i}}}' for i in range(5)]
        assert redis.chunk_sizes == [2, 2, 2, 1]
        assert pub.connected is True

    @pytest.mark.asyncio
    async def test_event_published_during_flush_stays_behind_backlog(self) -> None:
        redis = _FakeRedis()
        pub = RedisPublisher(redis, "test:stream", drain_chunk=2)
        for i in range(3):
            await pub.publish(_fields(i))
        redis.up = True

        async def publish_one_more() -> None:
            redis.on_execute = None
            async with asyncio.timeout(1):  # publish must not wait for the running flush
                assert await pub.publish(_fields(3)) is None

        redis.on_execute = publish_one_more

        assert await pub.flush() == 0
        assert redis.payloads == [f'{{"bid": {100 + i}}}' for i in range(4)]

    @pytest.mark.asyncio
    async def test_background_task_drains_without_new_event(self) -> None:
        redis = _FakeRedis()
        pub = RedisPublisher(redis, "test:stream", flush_interval=0.05)
        await pub.start()
        try:
            await pub.publish(_fields(0))
            await pub.publish(_fields(1))
            await asyncio.sleep(0.12)  # attempts while Redis is still down
            assert pub.buffer_size == 2

            redis.up = True
            async with asyncio.timeout(1):
                while pub.buffer_size:
                    await asyncio.sleep(0.01)
        finally:
            await pub.stop()

        assert redis.payloads == ['{"bid": 100}', '{"bid": 101}']
        assert pub.connected is True

    @pytest.mark.parametrize(
        ("chunk_fails", "expected", "dropped"),
        [
            (False, [0, 1, 2, 3, 4], 0),  # the evicted event was in the chunk that Redis accepted
            (True, [1, 2, 3, 4], 1),
        ],
    )
    @pytest.mark.asyncio
    async def test_overflow_during_flush_loses_only_counted_events(
        self, chunk_fails: bool, expected: list[int], dropped: int
    ) -> None:
        redis = _FakeRedis()
        pub = RedisPublisher(redis, "test:stream", buffer_max=4, drain_chunk=2)
        for i in range(4):
            await pub.publish(_fields(i))
        redis.up = True
        redis.failing_executes = {1} if chunk_fails else set()

        async def publish_one_more() -> None:
            redis.on_execute = None
            await pub.publish(_fields(4))

        redis.on_execute = publish_one_more

        await pub.flush()
        await pub.flush()

        assert redis.payloads == [f'{{"bid": {100 + i}}}' for i in expected]
        assert pub.dropped_total == dropped

    @pytest.mark.asyncio
    async def test_empty_buffer_takes_single_xadd_path(self) -> None:
        redis = MagicMock()
        redis.xadd = AsyncMock(return_value="1234-0")
        redis.pipeline = MagicMock()

        pub = RedisPublisher(redis, "test:stream")
        entry_id = await pub.publish(_fields())

        assert entry_id == "1234-0"
        assert redis.pipeline.call_count == 0
        assert pub.connected is True


class TestEventOrdering:
    @pytest.mark.asyncio
    async def test_buffer_preserves_fifo_order(self) -> None:
        pub = RedisPublisher(_always_failing_redis(), "test:stream", buffer_max=100)

        for i in range(5):
            await pub.publish(_fields(i))

        # Check FIFO order
        for i in range(5):
            assert pub._buffer[i]["payload"] == f'{{"bid": {100 + i}}}'


class TestAlerts:
    @pytest.mark.asyncio
    async def test_overflow_alert_sent_once_after_recovery(self) -> None:
        redis = _FakeRedis()
        alerts = AsyncMock()
        pub = RedisPublisher(redis, "test:stream", buffer_max=2, health_callback=alerts)
        for i in range(5):
            await pub.publish(_fields(i))
        await pub.flush()
        alerts.assert_not_awaited()  # Redis is still down

        redis.up = True
        await pub.flush()
        await pub.flush()

        alerts.assert_awaited_once()
        alert = alerts.await_args.args[0]
        assert alert.alert_type == "REDIS_BUFFER_OVERFLOW"
        assert alert.adapter_id == "redis-publisher:test:stream"
        assert alert.severity == Severity.HIGH
        assert alert.message == (
            "3 events were dropped while Redis was unreachable (buffer limit 2)"
        )

        redis.up = False  # the next outage is counted from zero
        for i in range(3):
            await pub.publish(_fields(i))
        redis.up = True
        await pub.flush()
        assert alerts.await_args.args[0].message.startswith("1 events were dropped")

    @pytest.mark.asyncio
    async def test_no_alert_without_overflow(self) -> None:
        redis = _FakeRedis()
        alerts = AsyncMock()
        pub = RedisPublisher(redis, "test:stream", buffer_max=2, health_callback=alerts)
        for i in range(2):
            await pub.publish(_fields(i))
        redis.up = True

        await pub.flush()

        assert pub.buffer_size == 0
        alerts.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_failing_or_sync_callback_does_not_break_flush(self) -> None:
        redis = _FakeRedis()
        alerts = MagicMock(side_effect=RuntimeError("boom"))
        pub = RedisPublisher(redis, "test:stream", buffer_max=1, health_callback=alerts)
        for i in range(2):
            await pub.publish(_fields(i))
        redis.up = True

        assert await pub.flush() == 0

        alerts.assert_called_once()

    @pytest.mark.asyncio
    async def test_publish_does_not_wait_for_the_alert(self) -> None:
        redis = _FakeRedis()
        never_set = asyncio.Event()

        async def hang(_alert: HealthAlert) -> None:
            await never_set.wait()

        alerts = AsyncMock(side_effect=hang)
        pub = RedisPublisher(redis, "test:stream", buffer_max=1, health_callback=alerts)
        for i in range(2):
            await pub.publish(_fields(i))
        redis.up = True

        flush = asyncio.create_task(pub.flush())
        try:
            async with asyncio.timeout(1):
                while not alerts.called:
                    await asyncio.sleep(0)
                assert await pub.publish(_fields(2)) is not None
        finally:
            flush.cancel()
            await asyncio.gather(flush, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_recovery_log_has_the_dropped_count(self) -> None:
        redis = _FakeRedis()
        pub = RedisPublisher(redis, "test:stream", buffer_max=2)
        for i in range(5):
            await pub.publish(_fields(i))
        redis.up = True

        with structlog.testing.capture_logs() as logs:
            await pub.flush()

        flushed = [e for e in logs if e["event"] == "redis_buffer_flushed"]
        assert [(e["flushed"], e["dropped"]) for e in flushed] == [(2, 3)]

    @pytest.mark.asyncio
    async def test_alert_cancelled_by_stop_is_sent_by_the_final_flush(self) -> None:
        redis = _FakeRedis()
        never_set = asyncio.Event()
        messages: list[str] = []

        async def hang_once(alert: HealthAlert) -> None:
            messages.append(alert.message)
            if len(messages) == 1:
                await never_set.wait()

        pub = RedisPublisher(
            redis, "test:stream", buffer_max=2, flush_interval=0.01, health_callback=hang_once
        )
        for i in range(5):
            await pub.publish(_fields(i))
        redis.up = True
        await pub.start()
        async with asyncio.timeout(1):
            while not messages:
                await asyncio.sleep(0.01)

        await pub.stop()

        assert len(messages) == 2
        assert messages[1].startswith("3 events were dropped")


async def _buffered(redis: _FakeRedis, count: int, **kwargs: object) -> RedisPublisher:
    """A publisher with `count` events taken while Redis was down; Redis is up again."""
    redis.up = False
    pub = RedisPublisher(redis, "test:stream", **kwargs)  # type: ignore[arg-type]
    for i in range(count):
        await pub.publish(_fields(i))
    redis.up = True
    return pub


class TestRefusedCommands:
    """A command that Redis will never accept is dropped, so it does not block the backlog."""

    @pytest.mark.asyncio
    async def test_refused_command_is_dropped_and_the_others_are_sent_once(self) -> None:
        redis = _FakeRedis()
        alerts = AsyncMock()
        pub = await _buffered(redis, 5, drain_chunk=3, health_callback=alerts)
        redis.errors = {'{"bid": 101}': _WRONGTYPE}

        with structlog.testing.capture_logs() as logs:
            assert await pub.flush() == 0

        assert redis.payloads == [f'{{"bid": {100 + i}}}' for i in (0, 2, 3, 4)]
        refused = [e for e in logs if e["event"] == "redis_events_refused"]
        assert [(e["log_level"], e["count"], e["error"]) for e in refused] == [
            ("error", 1, _WRONGTYPE)
        ]
        alerts.assert_awaited_once()
        alert = alerts.await_args.args[0]
        assert alert.alert_type == "REDIS_PUBLISH_REFUSED"
        assert alert.adapter_id == "redis-publisher:test:stream"
        assert alert.severity == Severity.HIGH
        assert alert.message.endswith(_WRONGTYPE)

    @pytest.mark.asyncio
    async def test_temporarily_failed_command_stays_and_the_others_are_not_sent_again(
        self,
    ) -> None:
        redis = _FakeRedis()
        pub = await _buffered(redis, 4, drain_chunk=3)
        redis.errors = {'{"bid": 101}': "OOM command not allowed when used memory > 'maxmemory'."}

        assert await pub.flush() == 2  # the failed one and the chunk that was not sent
        assert redis.payloads == ['{"bid": 100}', '{"bid": 102}']
        assert pub.connected is False

        redis.errors = {}
        assert await pub.flush() == 0
        assert redis.payloads == [f'{{"bid": {100 + i}}}' for i in (0, 2, 1, 3)]
        assert pub.dropped_total == 0

    @pytest.mark.parametrize(
        ("error", "dropped"), [("OOM out of memory", 1), (_WRONGTYPE, 0)], ids=["kept", "refused"]
    )
    @pytest.mark.asyncio
    async def test_overflow_counts_a_failed_command_it_evicted(
        self, error: str, dropped: int
    ) -> None:
        redis = _FakeRedis()
        pub = await _buffered(redis, 2, buffer_max=2)
        redis.errors = {'{"bid": 100}': error}

        async def publish_one_more() -> None:
            redis.on_execute = None
            await pub.publish(_fields(2))  # evicts the oldest one, which is in flight

        redis.on_execute = publish_one_more
        await pub.flush()
        redis.errors = {}
        await pub.flush()

        assert redis.payloads == ['{"bid": 101}', '{"bid": 102}']
        assert pub.dropped_total == dropped

    @pytest.mark.asyncio
    async def test_one_alert_until_redis_accepts_events_again(self) -> None:
        redis = _FakeRedis()
        redis.up = True
        redis.errors = {f'{{"bid": {100 + i}}}': _WRONGTYPE for i in range(2)}
        alerts = AsyncMock()
        pub = RedisPublisher(redis, "test:stream", health_callback=alerts)

        for i in range(2):
            await pub.publish(_fields(i))
            await pub.flush()

        assert pub.buffer_size == 0
        assert pub.connected is False
        assert alerts.await_count == 1

        assert await pub.publish(_fields(2)) is not None
        await pub.publish(_fields(0))
        await pub.flush()
        assert alerts.await_count == 2

    @pytest.mark.asyncio
    async def test_alert_cancelled_by_stop_is_sent_by_the_final_flush(self) -> None:
        redis = _FakeRedis()
        never_set = asyncio.Event()
        alert_types: list[str] = []

        async def hang_once(alert: HealthAlert) -> None:
            alert_types.append(alert.alert_type)
            if len(alert_types) == 1:
                await never_set.wait()

        pub = await _buffered(redis, 1, flush_interval=0.01, health_callback=hang_once)
        redis.errors = {'{"bid": 100}': _WRONGTYPE}
        await pub.start()
        async with asyncio.timeout(1):
            while not alert_types:
                await asyncio.sleep(0.01)

        await pub.stop()

        assert alert_types == ["REDIS_PUBLISH_REFUSED"] * 2


def _service_publishing_to(redis: _FakeRedis) -> tuple[IngestionService, RedisPublisher]:
    publisher = RedisPublisher(redis, "test:stream")  # type: ignore[arg-type]
    service = IngestionService(IngestionConfig())
    service.set_publishers(redis, publisher, AsyncMock())  # type: ignore[arg-type]
    return service, publisher


def _publisher_check(service: IngestionService) -> dict[str, object]:
    body = service._get_health()
    check: dict[str, object] = body["checks"]["redis:publisher"]
    assert body["status"] == check["status"]  # nothing else is wrong
    return check


def _refusal_check(buffered: int) -> dict[str, object]:
    return {
        "status": "degraded",
        "output": "Redis refuses the events, dropping them",
        "observedValue": buffered,
    }


class TestPublisherHealth:
    """What the service health says about the market publisher."""

    @pytest.mark.asyncio
    async def test_refused_events_are_not_reported_as_a_disconnect(self) -> None:
        redis = _FakeRedis()
        redis.up = True
        redis.errors = {'{"bid": 100}': _WRONGTYPE}
        service, publisher = _service_publishing_to(redis)

        await publisher.publish(_fields(0))
        assert _publisher_check(service) == _refusal_check(buffered=1)

        await publisher.flush()
        assert _publisher_check(service) == _refusal_check(buffered=0)

    @pytest.mark.asyncio
    async def test_refusal_found_by_the_drain_after_an_outage(self) -> None:
        redis = _FakeRedis()
        redis.errors = {'{"bid": 100}': _WRONGTYPE}
        service, publisher = _service_publishing_to(redis)
        await publisher.publish(_fields(0))

        redis.up = True
        await publisher.flush()

        assert _publisher_check(service) == _refusal_check(buffered=0)

    @pytest.mark.parametrize("seen_by", ["publish", "flush"])
    @pytest.mark.asyncio
    async def test_an_outage_after_a_refusal_is_reported_as_a_disconnect(
        self, seen_by: str
    ) -> None:
        redis = _FakeRedis()
        redis.up = True
        redis.errors = {'{"bid": 100}': _WRONGTYPE}
        service, publisher = _service_publishing_to(redis)
        await publisher.publish(_fields(0))
        if seen_by == "publish":
            await publisher.flush()  # the backlog is empty again

        redis.up = False
        if seen_by == "publish":
            await publisher.publish(_fields(1))
        else:
            await publisher.flush()

        assert _publisher_check(service) == {
            "status": "degraded",
            "output": "disconnected, buffering 1 events",
            "observedValue": 1,
        }

    @pytest.mark.asyncio
    async def test_a_retried_event_after_a_refusal_is_not_reported_as_dropped(self) -> None:
        redis = _FakeRedis()
        redis.errors = {'{"bid": 100}': _WRONGTYPE, '{"bid": 101}': "OOM out of memory"}
        service, publisher = _service_publishing_to(redis)
        for i in range(2):
            await publisher.publish(_fields(i))

        redis.up = True
        await publisher.flush()  # one refused, one stays

        assert _publisher_check(service)["output"] == "disconnected, buffering 1 events"


class TestStop:
    @pytest.mark.asyncio
    async def test_stop_drains_once_within_timeout(self) -> None:
        redis = _FakeRedis()
        pub = RedisPublisher(redis, "test:stream", flush_interval=60.0)
        await pub.start()
        for i in range(3):
            await pub.publish(_fields(i))
        redis.up = True

        with structlog.testing.capture_logs() as logs:
            await pub.stop()

        assert redis.payloads == [f'{{"bid": {100 + i}}}' for i in range(3)]
        assert redis.chunk_sizes == [3]
        assert "redis_buffer_discarded_on_stop" not in [e["event"] for e in logs]

    @pytest.mark.asyncio
    async def test_stop_logs_discarded_count(self) -> None:
        redis = _FakeRedis()
        never_set = asyncio.Event()

        async def hang() -> None:
            await never_set.wait()

        redis.on_execute = hang
        pub = RedisPublisher(redis, "test:stream", flush_interval=60.0, stop_timeout=0.05)
        await pub.start()
        for i in range(3):
            await pub.publish(_fields(i))

        with structlog.testing.capture_logs() as logs:
            async with asyncio.timeout(1):
                await pub.stop()

        assert redis.chunk_sizes == [3]  # one attempt
        discarded = [e for e in logs if e["event"] == "redis_buffer_discarded_on_stop"]
        assert [(e["log_level"], e["count"], e["stream"]) for e in discarded] == [
            ("error", 3, "test:stream")
        ]

    @pytest.mark.asyncio
    async def test_stop_logs_events_dropped_before_the_discard(self) -> None:
        pub = RedisPublisher(_FakeRedis(), "test:stream", buffer_max=2)
        for i in range(5):
            await pub.publish(_fields(i))

        with structlog.testing.capture_logs() as logs:
            await pub.stop()

        discarded = [e for e in logs if e["event"] == "redis_buffer_discarded_on_stop"]
        assert [(e["count"], e["dropped"]) for e in discarded] == [(2, 3)]

    @pytest.mark.parametrize("started", [True, False])
    @pytest.mark.asyncio
    async def test_stop_never_raises(self, started: bool) -> None:
        redis = _always_failing_redis()
        redis.pipeline.side_effect = RuntimeError("client is closed")
        pub = RedisPublisher(redis, "test:stream", flush_interval=0.01)
        if started:
            await pub.start()
        await pub.publish(_fields())
        await asyncio.sleep(0.03)

        await pub.stop()
        await pub.stop()

        assert pub.buffer_size == 1
