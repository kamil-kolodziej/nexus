"""Unit tests for BatchWriter (batching, retries, record building, persistence-error alert)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock

from nexus_common.persistence import batch_writer as bw_module
from nexus_common.persistence.batch_writer import BatchWriter
from nexus_common.schemas.enums import EventType, Severity
from nexus_common.schemas.market_event import MarketEvent


def _event(n: int = 0) -> MarketEvent:
    return MarketEvent(
        source="test:exchange",
        asset="BTC/USDT",
        timestamp=datetime(2026, 3, 22, 14, 30, n % 60, tzinfo=UTC),
        event_type=EventType.TICK,
        schema_version="1.0.0",
        payload={"bid": 100.0 + n, "ask": 101.0 + n},
    )


def _writer(**kw: Any) -> BatchWriter:
    return BatchWriter(
        "postgresql://x",
        table="t",
        columns=["time", "source"],
        to_record=lambda e: (e.timestamp, e.source),
        adapter_id="test-writer",
        task_name="test-writer-task",
        **kw,
    )


def _make_pool(copy_mock: AsyncMock) -> MagicMock:
    """Build a fake asyncpg pool whose acquire() yields a conn with copy_records_to_table."""
    conn = MagicMock()
    conn.copy_records_to_table = copy_mock
    acquire_cm = MagicMock()
    acquire_cm.__aenter__ = AsyncMock(return_value=conn)
    acquire_cm.__aexit__ = AsyncMock(return_value=False)
    pool = MagicMock()
    pool.acquire = MagicMock(return_value=acquire_cm)
    pool.close = AsyncMock()
    return pool


async def _batch_sizes_from_loop(writer: BatchWriter, events: int, run_for: float) -> list[int]:
    """Run the writer loop on `events` queued events and return the size of each COPY.

    The sizes are taken while the loop is still running: cancelling it writes whatever it
    holds, which would hide a batch that the loop itself never wrote.
    """
    copy = AsyncMock()
    writer._pool = _make_pool(copy)
    writer._running = True
    for i in range(events):
        writer.enqueue(_event(i))

    task = asyncio.create_task(writer._writer_loop())
    await asyncio.sleep(run_for)
    sizes = [len(c.kwargs["records"]) for c in copy.await_args_list]
    writer._running = False
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    return sizes


class TestEnqueue:
    def test_enqueue_returns_true(self) -> None:
        writer = _writer(queue_maxsize=10)
        assert writer.enqueue(_event()) is True

    def test_enqueue_full_returns_false(self) -> None:
        writer = _writer(queue_maxsize=2)
        writer.enqueue(_event(1))
        writer.enqueue(_event(2))
        assert writer.enqueue(_event(3)) is False

    def test_queue_size_matches_enqueued(self) -> None:
        writer = _writer(queue_maxsize=100)
        for i in range(5):
            writer.enqueue(_event(i))
        assert writer._queue.qsize() == 5


class TestBuildRecords:
    def test_none_from_to_record_skips_event(self) -> None:
        writer = BatchWriter(
            "postgresql://x",
            table="t",
            columns=["time", "source"],
            to_record=lambda e: None if e.asset is None else (e.timestamp, e.source),
            adapter_id="test-writer",
            task_name="test-writer-task",
        )
        skipped = _event(1).model_copy(update={"asset": None})

        records = writer._build_records([_event(0), skipped, _event(2)])

        assert records == [
            (_event(0).timestamp, "test:exchange"),
            (_event(2).timestamp, "test:exchange"),
        ]

    async def test_all_none_does_not_write(self) -> None:
        copy = AsyncMock()
        writer = BatchWriter(
            "postgresql://x",
            table="t",
            columns=["time", "source"],
            to_record=lambda _e: None,
            adapter_id="test-writer",
            task_name="test-writer-task",
        )
        writer._pool = _make_pool(copy)

        await writer._write_batch([_event(0), _event(1)])

        copy.assert_not_awaited()


class TestWriteBatch:
    async def test_copies_records_to_the_configured_table_and_columns(self) -> None:
        copy = AsyncMock()
        writer = _writer()
        writer._pool = _make_pool(copy)

        event = _event()
        await writer._write_batch([event])

        copy.assert_awaited_once()
        assert copy.await_args.args == ("t",)
        assert copy.await_args.kwargs["columns"] == ["time", "source"]
        assert copy.await_args.kwargs["records"] == [(event.timestamp, "test:exchange")]

    async def test_no_pool_is_noop(self) -> None:
        writer = _writer()
        writer._pool = None
        await writer._write_batch([_event()])

    async def test_empty_batch_is_noop(self) -> None:
        writer = _writer()
        writer._pool = _make_pool(AsyncMock())
        await writer._write_batch([])
        writer._pool.acquire.assert_not_called()

    async def test_retry_then_success(self, monkeypatch) -> None:
        sleeps: list[float] = []

        async def fake_sleep(n: float) -> None:
            sleeps.append(n)

        monkeypatch.setattr(bw_module.asyncio, "sleep", fake_sleep)

        copy = AsyncMock(side_effect=[ConnectionError("boom"), None])
        writer = _writer()
        writer._pool = _make_pool(copy)

        await writer._write_batch([_event()])

        assert copy.await_count == 2
        # First retry uses delay 2**1 = 2 seconds.
        assert sleeps == [2]

    async def test_exhausts_retries_emits_persistence_error_alert(self, monkeypatch) -> None:
        sleeps: list[float] = []

        async def fake_sleep(n: float) -> None:
            sleeps.append(n)

        monkeypatch.setattr(bw_module.asyncio, "sleep", fake_sleep)

        copy = AsyncMock(side_effect=ConnectionError("permanent"))
        captured: list = []

        async def health_cb(alert) -> None:
            captured.append(alert)

        writer = _writer(health_callback=health_cb)
        writer._pool = _make_pool(copy)

        await writer._write_batch([_event(), _event()])

        # 1 initial + 3 retries = 4 attempts.
        assert copy.await_count == 4
        assert sleeps == [2, 4, 8]
        assert len(captured) == 1
        alert = captured[0]
        assert alert.alert_type == "PERSISTENCE_ERROR"
        assert alert.adapter_id == "test-writer"
        assert alert.severity == Severity.MEDIUM
        assert alert.message == "TimescaleDB batch write failed: permanent. 2 rows lost"

    async def test_alert_counts_only_the_events_that_give_a_row(self, monkeypatch) -> None:
        async def fake_sleep(n: float) -> None:
            pass

        monkeypatch.setattr(bw_module.asyncio, "sleep", fake_sleep)
        captured: list = []
        writer = BatchWriter(
            "postgresql://x",
            table="t",
            columns=["source"],
            to_record=lambda e: (e.source,) if e.payload["bid"] > 100 else None,
            adapter_id="test-writer",
            task_name="test-writer-task",
            health_callback=captured.append,
        )
        writer._pool = _make_pool(AsyncMock(side_effect=ConnectionError("down")))

        await writer._write_batch([_event(0), _event(1), _event(2)])

        [alert] = captured
        assert alert.message == "TimescaleDB batch write failed: down. 2 rows lost"


class TestEmitPersistenceError:
    async def test_no_callback_short_circuits(self) -> None:
        writer = _writer()
        await writer._emit_persistence_error(rows_lost=0, error_msg="x")

    async def test_sync_callback_invoked(self) -> None:
        captured: list = []

        def sync_cb(alert) -> None:
            captured.append(alert)

        writer = _writer(health_callback=sync_cb)
        await writer._emit_persistence_error(rows_lost=5, error_msg="boom")
        assert len(captured) == 1
        assert captured[0].alert_type == "PERSISTENCE_ERROR"
        assert captured[0].message == "TimescaleDB batch write failed: boom. 5 rows lost"

    async def test_async_callback_awaited(self) -> None:
        async_cb = AsyncMock()
        writer = _writer(health_callback=async_cb)
        await writer._emit_persistence_error(rows_lost=5, error_msg="boom")
        async_cb.assert_awaited_once()
        assert async_cb.call_args[0][0].alert_type == "PERSISTENCE_ERROR"


class TestFlushBatch:
    async def test_flush_drains_remaining_queue_in_one_copy(self) -> None:
        copy = AsyncMock()
        writer = _writer()
        writer._pool = _make_pool(copy)
        for i in range(3):
            writer.enqueue(_event(i))

        await writer._flush_batch()

        copy.assert_awaited_once()
        assert len(copy.await_args.kwargs["records"]) == 3
        assert writer._queue.empty()

    async def test_flush_empty_queue_noop(self) -> None:
        copy = AsyncMock()
        writer = _writer()
        writer._pool = _make_pool(copy)
        await writer._flush_batch()
        copy.assert_not_awaited()


class TestStartStop:
    async def test_start_creates_pool_and_named_writer_task(self, monkeypatch) -> None:
        pool = _make_pool(AsyncMock())
        create_pool = AsyncMock(return_value=pool)
        monkeypatch.setattr(bw_module.asyncpg, "create_pool", create_pool)

        writer = _writer(flush_interval=10.0)
        await writer.start()
        try:
            create_pool.assert_awaited_once_with("postgresql://x", min_size=2, max_size=5)
            assert writer._pool is pool
            assert writer._running is True
            assert writer._task is not None
            assert writer._task.get_name() == "test-writer-task"
        finally:
            writer._running = False
            assert writer._task is not None
            writer._task.cancel()
            try:
                await writer._task
            except asyncio.CancelledError:
                pass

    async def test_stop_cancels_task_flushes_and_closes_pool(self, monkeypatch) -> None:
        copy = AsyncMock()
        pool = _make_pool(copy)
        monkeypatch.setattr(bw_module.asyncpg, "create_pool", AsyncMock(return_value=pool))

        writer = _writer(flush_interval=10.0)
        await writer.start()
        task = writer._task
        writer.enqueue(_event())

        await writer.stop()

        assert writer._running is False
        assert task is not None
        assert task.done()
        pool.close.assert_awaited_once()
        # The remaining enqueued event must have been written by either the
        # writer loop or the post-cancel _flush_batch.
        assert copy.await_count >= 1

    async def test_stop_flushes_remaining_events(self) -> None:
        copy = AsyncMock()
        pool = _make_pool(copy)
        writer = _writer()
        writer._pool = pool
        writer._task = None
        writer.enqueue(_event(1))
        writer.enqueue(_event(2))

        await writer.stop()

        copy.assert_awaited_once()
        assert len(copy.await_args.kwargs["records"]) == 2
        pool.close.assert_awaited_once()

    async def test_stop_with_no_task_does_not_raise(self) -> None:
        writer = _writer()
        writer._pool = None
        writer._task = None
        await writer.stop()


class TestWriterLoop:
    async def test_batch_never_exceeds_batch_size(self) -> None:
        writer = _writer(batch_size=2, flush_interval=10.0)

        sizes = await _batch_sizes_from_loop(writer, events=5, run_for=0.2)

        assert sum(sizes) == 5
        assert max(sizes) <= 2

    async def test_full_batch_written_before_flush_interval(self) -> None:
        writer = _writer(batch_size=3, flush_interval=10.0)

        sizes = await _batch_sizes_from_loop(writer, events=3, run_for=0.2)

        assert sizes == [3]

    async def test_partial_batch_written_after_flush_interval(self) -> None:
        writer = _writer(batch_size=100, flush_interval=0.05)

        sizes = await _batch_sizes_from_loop(writer, events=1, run_for=0.3)

        assert sizes == [1]

    async def test_loop_recovers_from_unexpected_error(self, monkeypatch) -> None:
        # Force the inner await asyncio.wait_for() to raise something other than
        # TimeoutError / CancelledError so the broad except path fires.
        original_wait_for = asyncio.wait_for
        original_sleep = asyncio.sleep
        crashes = {"count": 0}

        async def flaky_wait_for(coro, timeout):
            crashes["count"] += 1
            if crashes["count"] == 1:
                # Discard the coroutine to avoid a 'never awaited' warning.
                coro.close()
                raise RuntimeError("synthetic")
            return await original_wait_for(coro, timeout)

        sleeps: list[float] = []

        async def fake_sleep(n: float) -> None:
            sleeps.append(n)
            await original_sleep(0)

        monkeypatch.setattr(bw_module.asyncio, "wait_for", flaky_wait_for)
        monkeypatch.setattr(bw_module.asyncio, "sleep", fake_sleep)

        writer = _writer(flush_interval=0.01)
        writer._pool = _make_pool(AsyncMock())
        writer._running = True

        task = asyncio.create_task(writer._writer_loop())
        # Use the un-patched sleep so we actually yield real time.
        await original_sleep(0.05)
        writer._running = False
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

        assert crashes["count"] >= 2  # the loop kept running after the error
        assert 1 in sleeps  # error-path sleep is 1s

    async def test_cancellation_flushes_remaining_batch(self) -> None:
        copy = AsyncMock()
        writer = _writer(batch_size=100, flush_interval=10.0)
        writer._pool = _make_pool(copy)
        writer._running = True
        for i in range(3):
            writer.enqueue(_event(i))

        task = asyncio.create_task(writer._writer_loop())
        await asyncio.sleep(0.05)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

        copy.assert_awaited()
        assert sum(len(c.kwargs["records"]) for c in copy.await_args_list) == 3
