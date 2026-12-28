"""Unit tests for IngestionService adapter restart path and event routing."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, patch

import ccxt
import structlog
from nexus_common.schemas.enums import EventType
from nexus_common.schemas.health_alert import HealthAlert
from nexus_common.schemas.market_event import MarketEvent
from nexus_ingestion.adapters.exchange_adapter import ExchangeAdapter
from nexus_ingestion.config import IngestionConfig
from nexus_ingestion.monitoring.gap_detector import GapDetector
from nexus_ingestion.service import IngestionService
from structlog.testing import capture_logs


def _make_config(**kwargs) -> IngestionConfig:
    defaults = dict(
        max_restart_attempts=3,
        restart_backoff_base=1.0,
        restart_backoff_max=60.0,
    )
    defaults.update(kwargs)
    return IngestionConfig(**defaults)


def _make_adapter(adapter_id: str = "test:exchange") -> MagicMock:
    adapter = AsyncMock()
    adapter.adapter_id = adapter_id
    adapter.adapter_type = "exchange"
    adapter.health = MagicMock()
    return adapter


async def _wait_until_given_up(mock_logger: MagicMock) -> None:
    """Wait until the service has used up the restart budget of an adapter."""
    async with asyncio.timeout(5):
        while not any(
            c.args[0] == "adapter_max_restarts_exceeded" for c in mock_logger.error.call_args_list
        ):
            await asyncio.sleep(0.01)


class TestRestartHandleStoredAndCancelled:
    async def test_pending_handle_cancelled_on_stop(self) -> None:
        """stop() must cancel a pending restart timer, not just rely on _running guard."""
        service = IngestionService(_make_config())
        adapter = _make_adapter()
        # run() raises immediately so _on_adapter_done fires and schedules a restart
        adapter.run.side_effect = RuntimeError("boom")
        service.register_adapter(adapter)

        await service.start()
        # Let the task fail and schedule a restart
        await asyncio.sleep(0)
        await asyncio.sleep(0)

        assert len(service._restart_handles) == 1
        handle = next(iter(service._restart_handles.values()))

        await service.stop()

        assert handle.cancelled()
        assert len(service._restart_handles) == 0

    async def test_handle_removed_when_restart_fires(self) -> None:
        """Once the timer fires, the handle is popped from _restart_handles."""
        service = IngestionService(_make_config(restart_backoff_base=0.001))
        adapter = _make_adapter()
        runs = 0

        async def fail_once_then_keep_running() -> None:
            nonlocal runs
            runs += 1
            if runs == 1:
                raise RuntimeError("boom")
            await asyncio.Event().wait()

        adapter.run.side_effect = fail_once_then_keep_running
        service.register_adapter(adapter)

        await service.start()
        await asyncio.sleep(0)
        await asyncio.sleep(0)

        assert len(service._restart_handles) == 1

        # Let the timer fire (backoff=1 ms)
        await asyncio.sleep(0.05)
        await asyncio.sleep(0)

        assert "test:exchange" not in service._restart_handles

        await service.stop()


class TestAdapterStoppedBeforeRestart:
    async def test_stop_called_on_failed_adapter_before_restart(self) -> None:
        """adapter.stop() must be awaited before the new task starts."""
        service = IngestionService(_make_config(restart_backoff_base=0.001))
        adapter = _make_adapter()
        adapter.run.side_effect = RuntimeError("boom")
        service.register_adapter(adapter)

        await service.start()
        await asyncio.sleep(0)
        await asyncio.sleep(0)

        # Timer fires almost immediately (backoff=1 ms)
        await asyncio.sleep(0.05)
        await asyncio.sleep(0)
        await asyncio.sleep(0)

        adapter.stop.assert_awaited()

        await service.stop()


class TestRestartCountReset:
    async def test_restart_count_resets_after_stable_run(self) -> None:
        """A crash after restart_reset_after seconds of running starts a new incident."""
        service = IngestionService(_make_config(restart_reset_after=600.0))
        adapter = _make_adapter()
        service.register_adapter(adapter)
        service._restart_counts["test:exchange"] = 3  # budget used up by earlier crashes

        with patch("nexus_ingestion.service.time") as clock:
            clock.monotonic.return_value = 1000.0

            async def crash_after_stable_run() -> None:
                clock.monotonic.return_value = 1600.0
                raise RuntimeError("boom")

            adapter.run.side_effect = crash_after_stable_run
            await service.start()
            await asyncio.sleep(0)
            await asyncio.sleep(0)

        assert service._restart_counts["test:exchange"] == 1
        handle = service._restart_handles["test:exchange"]
        delay = handle.when() - asyncio.get_running_loop().time()
        assert 0.5 < delay <= 1.0  # restart_backoff_base

        await service.stop()

    async def test_restart_count_not_reset_by_quick_crashes(self) -> None:
        """Crashes closer together than restart_reset_after share one budget."""
        service = IngestionService(
            _make_config(restart_backoff_base=0.001, restart_reset_after=600.0)
        )
        adapter = _make_adapter()
        adapter.run.side_effect = RuntimeError("boom")
        service.register_adapter(adapter)

        with patch("nexus_ingestion.service.logger") as mock_logger:
            await service.start()
            await _wait_until_given_up(mock_logger)

        assert adapter.run.await_count == 4  # the first run and max_restart_attempts restarts
        assert service._restart_counts["test:exchange"] == 3
        assert len(service._restart_handles) == 0

        await service.stop()

    async def test_unexpected_completion_is_restarted(self) -> None:
        """run() returning while the service runs is a crash: nobody asked the adapter to stop."""
        service = IngestionService(_make_config(restart_backoff_base=0.001))
        adapter = _make_adapter()
        adapter.run.return_value = None
        service.register_adapter(adapter)

        with patch("nexus_ingestion.service.logger") as mock_logger:
            await service.start()
            await _wait_until_given_up(mock_logger)

        assert adapter.run.await_count == 4
        mock_logger.warning.assert_any_call(
            "adapter_completed_unexpectedly", adapter_id="test:exchange"
        )

        await service.stop()

    async def test_restart_count_not_reset_on_exception(self) -> None:
        """A failing adapter must not reset its counter."""
        service = IngestionService(_make_config())
        adapter = _make_adapter()
        adapter.run.side_effect = RuntimeError("boom")
        service.register_adapter(adapter)

        await service.start()
        await asyncio.sleep(0)
        await asyncio.sleep(0)

        assert service._restart_counts["test:exchange"] == 1

        await service.stop()


class TestMaxRestartAttempts:
    async def test_adapter_not_restarted_after_max_attempts(self) -> None:
        """Once max_restart_attempts is reached no further restart is scheduled."""
        service = IngestionService(_make_config(max_restart_attempts=2))
        adapter = _make_adapter()
        adapter.run.side_effect = RuntimeError("boom")
        service.register_adapter(adapter)
        service._restart_counts["test:exchange"] = 2  # already at limit

        await service.start()
        await asyncio.sleep(0)
        await asyncio.sleep(0)

        assert len(service._restart_handles) == 0

        await service.stop()

    async def test_adapter_restarted_when_under_max_attempts(self) -> None:
        """Restart is scheduled when the count is still below the limit."""
        service = IngestionService(_make_config(max_restart_attempts=3))
        adapter = _make_adapter()
        adapter.run.side_effect = RuntimeError("boom")
        service.register_adapter(adapter)
        service._restart_counts["test:exchange"] = 1  # below limit

        await service.start()
        await asyncio.sleep(0)
        await asyncio.sleep(0)

        assert len(service._restart_handles) == 1

        await service.stop()


class TestRestartBackoff:
    async def test_delay_stays_capped_after_many_attempts(self) -> None:
        """With unlimited restarts the counter grows until 2**count does not fit in a float."""
        service = IngestionService(_make_config(max_restart_attempts=0))
        adapter = _make_adapter()
        adapter.run.side_effect = RuntimeError("boom")
        service.register_adapter(adapter)
        service._restart_counts["test:exchange"] = 1024

        with patch("nexus_ingestion.service.logger"):
            await service.start()
            await asyncio.sleep(0)
            await asyncio.sleep(0)

        handle = service._restart_handles["test:exchange"]
        delay = handle.when() - asyncio.get_running_loop().time()
        assert 59.0 < delay <= 60.0  # restart_backoff_max

        await service.stop()


class TestCancelledTaskDoesNotRestart:
    async def test_cancelled_adapter_task_not_restarted(self) -> None:
        """A cancelled task (e.g. from stop()) must not schedule a restart."""
        service = IngestionService(_make_config())
        adapter = _make_adapter()
        # run() blocks until cancelled
        adapter.run.side_effect = asyncio.CancelledError()
        service.register_adapter(adapter)

        await service.start()
        await asyncio.sleep(0)
        await asyncio.sleep(0)

        assert len(service._restart_handles) == 0

        await service.stop()


class TestHandleEventRouting:
    def _make_event(self, event_type: EventType, asset: str | None = "BTC/USDT") -> MarketEvent:
        return MarketEvent(
            source="binance:exchange",
            asset=asset,
            timestamp=datetime.now(UTC),
            event_type=event_type,
            payload={"bid": 1.0, "ask": 1.1, "last": 1.05, "volume_24h": 100.0},
        )

    @staticmethod
    def _hanging_publisher() -> MagicMock:
        never_set = asyncio.Event()
        publisher = MagicMock()
        publisher.publish = AsyncMock(side_effect=never_set.wait)
        return publisher

    async def test_news_article_routed_to_news_publisher(self) -> None:
        service = IngestionService(_make_config())
        market_pub = AsyncMock()
        news_pub = AsyncMock()
        service._market_publisher = market_pub
        service._news_publisher = news_pub

        event = self._make_event(EventType.NEWS_ARTICLE, asset=None)
        await service.handle_event(event)

        news_pub.publish.assert_awaited_once()
        market_pub.publish.assert_not_awaited()

    async def test_market_event_routed_to_market_publisher(self) -> None:
        service = IngestionService(_make_config())
        market_pub = AsyncMock()
        news_pub = AsyncMock()
        service._market_publisher = market_pub
        service._news_publisher = news_pub

        event = self._make_event(EventType.TICK)
        await service.handle_event(event)

        market_pub.publish.assert_awaited_once()
        news_pub.publish.assert_not_awaited()

    async def test_event_persisted_when_redis_publish_hangs(self) -> None:
        service = IngestionService(_make_config())
        service._market_publisher = self._hanging_publisher()
        writer = MagicMock()
        writer.enqueue.return_value = True
        service._timescale_writer = writer

        task = asyncio.create_task(service.handle_event(self._make_event(EventType.TICK)))
        for _ in range(5):
            await asyncio.sleep(0)
        try:
            writer.enqueue.assert_called_once()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_gap_detector_updated_when_redis_publish_hangs(self) -> None:
        service = IngestionService(_make_config())
        service._market_publisher = self._hanging_publisher()
        gap = MagicMock()
        service._gap_detector = gap

        event = self._make_event(EventType.TICK)
        task = asyncio.create_task(service.handle_event(event))
        for _ in range(5):
            await asyncio.sleep(0)
        try:
            gap.record_event.assert_called_once_with(event.source, event.asset, event.event_type)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_handle_event_passes_event_type_to_gap_detector(self) -> None:
        service = IngestionService(_make_config())
        gap = MagicMock()
        service._gap_detector = gap

        await service.handle_event(self._make_event(EventType.TRADE))

        gap.record_event.assert_called_once_with("binance:exchange", "BTC/USDT", EventType.TRADE)

    async def test_call_order_enqueue_before_publish(self) -> None:
        service = IngestionService(_make_config())
        calls: list[str] = []

        writer = MagicMock()
        writer.enqueue.side_effect = lambda _event: calls.append("enqueue") or True
        gap = MagicMock()
        gap.record_event.side_effect = lambda *_args: calls.append("gap")
        publisher = AsyncMock()
        publisher.publish.side_effect = lambda _fields: calls.append("publish")
        service._timescale_writer = writer
        service._gap_detector = gap
        service._market_publisher = publisher

        await service.handle_event(self._make_event(EventType.TICK))

        assert calls == ["enqueue", "gap", "publish"]

    async def test_no_writer_gap_detector_or_publisher_wired(self) -> None:
        service = IngestionService(_make_config())

        await service.handle_event(self._make_event(EventType.TICK))
        await service.handle_event(self._make_event(EventType.NEWS_ARTICLE, asset=None))


class TestEnqueueFullEmitsHealthAlert:
    def _make_event(self) -> MarketEvent:
        return MarketEvent(
            source="binance:exchange",
            asset="BTC/USDT",
            timestamp=datetime.now(UTC),
            event_type=EventType.TICK,
            payload={"bid": 1.0, "ask": 1.1, "last": 1.05, "volume_24h": 100.0},
        )

    async def test_queue_full_emits_persistence_error_alert(self) -> None:
        """enqueue() returning False must emit a PERSISTENCE_ERROR health alert."""
        service = IngestionService(_make_config())

        writer = MagicMock()
        writer.enqueue.return_value = False
        service._timescale_writer = writer

        health_pub = AsyncMock()
        service._health_publisher = health_pub

        await service.handle_event(self._make_event())

        health_pub.publish.assert_awaited_once()
        alert = health_pub.publish.call_args[0][0]
        assert alert.alert_type == "PERSISTENCE_ERROR"
        assert alert.severity.value == "MEDIUM"

    async def test_queue_not_full_no_alert(self) -> None:
        """enqueue() returning True must not emit any health alert."""
        service = IngestionService(_make_config())

        writer = MagicMock()
        writer.enqueue.return_value = True
        service._timescale_writer = writer

        health_pub = AsyncMock()
        service._health_publisher = health_pub

        await service.handle_event(self._make_event())

        health_pub.publish.assert_not_awaited()

    async def test_event_still_published_when_queue_full(self) -> None:
        service = IngestionService(_make_config())

        writer = MagicMock()
        writer.enqueue.return_value = False
        service._timescale_writer = writer
        market_pub = AsyncMock()
        service._market_publisher = market_pub
        health_pub = AsyncMock()
        service._health_publisher = health_pub

        await service.handle_event(self._make_event())

        market_pub.publish.assert_awaited_once()
        health_pub.publish.assert_awaited_once()
        assert health_pub.publish.call_args[0][0].alert_type == "PERSISTENCE_ERROR"


class TestPublisherLifecycle:
    async def test_stop_stops_publishers_before_closing_redis(self) -> None:
        service = IngestionService(_make_config())
        calls: list[str] = []
        adapter = _make_adapter()
        adapter.stop.side_effect = lambda: calls.append("adapter")
        service.register_adapter(adapter)
        redis = AsyncMock()
        redis.aclose.side_effect = lambda: calls.append("redis")
        market_pub = AsyncMock()
        market_pub.stop.side_effect = lambda: calls.append("market")
        news_pub = AsyncMock()
        news_pub.stop.side_effect = lambda: calls.append("news")
        service.set_publishers(redis, market_pub, AsyncMock(), news_pub)

        await service.start()
        market_pub.start.assert_awaited_once()
        news_pub.start.assert_awaited_once()
        await service.stop()

        assert calls[0] == "adapter"
        assert sorted(calls[1:3]) == ["market", "news"]
        assert calls[3:] == ["redis"]


class TestRestartTaskCancelledOnStop:
    async def test_in_flight_restart_task_cancelled_by_stop(self) -> None:
        """stop() must cancel a restart task tracked in _restart_tasks."""
        service = IngestionService(_make_config())

        # Directly inject a long-running task as if a restart is in-flight
        sentinel = asyncio.Event()

        async def long_restart() -> None:
            await sentinel.wait()

        task = asyncio.create_task(long_restart(), name="restart:test:exchange")
        service._restart_tasks["test:exchange"] = task

        # stop() has no adapters registered, so it won't block on adapter.stop()
        await service.stop()

        assert task.done()
        assert task.cancelled()


class TestRestartTaskExceptionLogged:
    async def test_on_restart_done_logs_exception(self) -> None:
        """_on_restart_done must log errors that escape _restart_adapter_async."""
        service = IngestionService(_make_config())

        mock_task = MagicMock(spec=asyncio.Task)
        mock_task.cancelled.return_value = False
        mock_task.exception.return_value = RuntimeError("unexpected restart failure")

        with patch("nexus_ingestion.service.logger") as mock_logger:
            service._on_restart_done("test:exchange", mock_task)
            mock_logger.error.assert_called_once()
            assert mock_logger.error.call_args.kwargs.get("adapter_id") == "test:exchange"

    async def test_on_restart_done_silent_on_cancellation(self) -> None:
        """_on_restart_done must not log when the restart task was cancelled."""
        service = IngestionService(_make_config())

        mock_task = MagicMock(spec=asyncio.Task)
        mock_task.cancelled.return_value = True

        with patch("nexus_ingestion.service.logger") as mock_logger:
            service._on_restart_done("test:exchange", mock_task)
            mock_logger.error.assert_not_called()


class TestAdapterErrorTextNotLogged:
    """The text and the traceback of an exchange error can quote a signed request URL."""

    @staticmethod
    def _error() -> Exception:
        return ccxt.NetworkError(
            "binance GET https://api.example/v3/listenKey?signature=ABC123"
        )  # pragma: allowlist secret

    async def test_failed_adapter_names_the_exception_type_not_its_text(self) -> None:
        with capture_logs(processors=[structlog.processors.format_exc_info]) as logs:
            service = IngestionService(_make_config(restart_backoff_base=0.001))
            adapter = _make_adapter()
            adapter.run.side_effect = self._error()
            adapter.stop.side_effect = self._error()
            service.register_adapter(adapter)
            await service.start()
            await asyncio.sleep(0.05)
            await service.stop()

        error_types = {r["event"]: r.get("error_type") for r in logs if r["log_level"] != "info"}
        assert error_types == {
            "adapter_failed": "NetworkError",
            "adapter_stop_error_before_restart": "NetworkError",
            "adapter_max_restarts_exceeded": None,
            "adapter_stop_error": "NetworkError",
        }
        assert "ABC123" not in str(logs)

    async def test_failed_restart_names_the_exception_type_not_its_text(self) -> None:
        async def fail() -> None:
            raise self._error()

        task = asyncio.create_task(fail())
        await asyncio.wait([task])
        with capture_logs(processors=[structlog.processors.format_exc_info]) as logs:
            IngestionService(_make_config())._on_restart_done("test:exchange", task)

        assert logs == [
            {
                "event": "adapter_restart_error",
                "log_level": "error",
                "adapter_id": "test:exchange",
                "error_type": "NetworkError",
            }
        ]


async def test_adapter_malformed_reaches_gap_detector() -> None:
    alerts: list[HealthAlert] = []
    detector = GapDetector(malformed_rate_threshold=2, health_callback=alerts.append)
    adapter = ExchangeAdapter("binance", malformed_callback=detector.record_malformed)

    for _ in range(3):
        adapter._normalize_tick("BTC/USDT", {"bid": None, "ask": None, "last": 1.0})
    await detector._check_malformed_rates()

    assert [(a.alert_type, a.adapter_id) for a in alerts] == [
        ("MALFORMED_SPIKE", "binance:exchange")
    ]
