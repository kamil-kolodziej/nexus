"""Unit tests for gap detector.

Tests threshold triggering, DATA_GAP alert emission, timer reset, multi-asset independence.
"""

from __future__ import annotations

import asyncio
import tracemalloc
from datetime import UTC, datetime, timedelta

import pytest
from nexus_common.schemas.enums import EventType
from nexus_common.schemas.health_alert import HealthAlert
from nexus_ingestion.monitoring import gap_detector as gd_module
from nexus_ingestion.monitoring.gap_detector import GapDetector, GapKey


class FakeClock:
    def __init__(self) -> None:
        self.now = datetime(2026, 4, 1, 12, 0, 0, tzinfo=UTC)

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> FakeClock:
    fake = FakeClock()

    class FakeDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return fake.now

    monkeypatch.setattr(gd_module, "datetime", FakeDatetime)
    return fake


@pytest.fixture
def alerts() -> list[HealthAlert]:
    return []


@pytest.fixture
def detector(alerts: list[HealthAlert]) -> GapDetector:
    return GapDetector(
        gap_threshold=5,
        malformed_rate_threshold=2,
        check_interval=0.5,
        health_callback=lambda a: alerts.append(a),
    )


class TestGapDetection:
    @pytest.mark.asyncio
    async def test_no_alert_when_events_recent(self, detector: GapDetector, alerts: list) -> None:
        detector.record_event("binance:exchange", "BTC/USDT", EventType.TICK)
        await detector._check_gaps()
        assert len(alerts) == 0

    @pytest.mark.asyncio
    async def test_alert_on_stale_event(self, detector: GapDetector, alerts: list) -> None:
        # Manually set old timestamp
        key = GapKey("binance:exchange", "BTC/USDT", EventType.TICK)
        detector._last_event_times[key] = datetime.now(UTC) - timedelta(seconds=10)
        await detector._check_gaps()
        assert len(alerts) == 1
        assert alerts[0].alert_type == "DATA_GAP"
        assert alerts[0].severity.value == "HIGH"

    @pytest.mark.asyncio
    async def test_timer_reset_on_new_event(self, detector: GapDetector, alerts: list) -> None:
        key = GapKey("binance:exchange", "BTC/USDT", EventType.TICK)
        detector._last_event_times[key] = datetime.now(UTC) - timedelta(seconds=10)
        # New event resets timer
        detector.record_event("binance:exchange", "BTC/USDT", EventType.TICK)
        await detector._check_gaps()
        assert len(alerts) == 0

    @pytest.mark.asyncio
    async def test_multi_asset_independence(self, detector: GapDetector, alerts: list) -> None:
        # BTC is stale, ETH is fresh
        detector._last_event_times[GapKey("binance:exchange", "BTC/USDT", EventType.TICK)] = (
            datetime.now(UTC) - timedelta(seconds=10)
        )
        detector.record_event("binance:exchange", "ETH/USDT", EventType.TICK)
        await detector._check_gaps()
        assert len(alerts) == 1
        assert "BTC/USDT" in alerts[0].message

    async def test_dead_trades_stream_alerts_while_ticks_flow(
        self, detector: GapDetector, alerts: list, clock: FakeClock
    ) -> None:
        detector.record_event("binance:exchange", "BTC/USDT", EventType.TRADE)
        for _ in range(30):
            clock.advance(1)
            detector.record_event("binance:exchange", "BTC/USDT", EventType.TICK)
        await detector._check_gaps()

        assert len(alerts) == 1
        assert "No TRADE events" in alerts[0].message

    async def test_never_seen_stream_alerts(
        self, detector: GapDetector, alerts: list, clock: FakeClock
    ) -> None:
        detector.expect("binance:exchange", "ETH/USDT", EventType.TICK)
        clock.advance(5)
        await detector._check_gaps()
        assert alerts == []

        clock.advance(1)
        await detector._check_gaps()
        assert [(a.alert_type, a.asset) for a in alerts] == [("DATA_GAP", "ETH/USDT")]

    async def test_alert_once_per_gap_and_resolved(
        self, detector: GapDetector, alerts: list, clock: FakeClock
    ) -> None:
        detector.record_event("binance:exchange", "BTC/USDT", EventType.TICK)
        for _ in range(60):  # 10 minutes without events
            clock.advance(10)
            await detector._check_gaps()
        assert [a.alert_type for a in alerts] == ["DATA_GAP"]

        detector.record_event("binance:exchange", "BTC/USDT", EventType.TICK)
        await detector._check_gaps()
        await detector._check_gaps()

        assert [a.alert_type for a in alerts] == ["DATA_GAP", "DATA_GAP_RESOLVED"]
        resolved = alerts[1]
        assert resolved.severity.value == "LOW"
        assert (resolved.adapter_id, resolved.asset) == ("binance:exchange", "BTC/USDT")
        # Last event before the gap at 0 s, detected at 10 s, resolved at 600 s.
        assert resolved.message == (
            "TICK events resumed for BTC/USDT from binance:exchange after 600s"
        )

    async def test_duration_of_a_never_delivered_stream_counts_from_the_watch(
        self, detector: GapDetector, alerts: list, clock: FakeClock
    ) -> None:
        detector.expect("binance:exchange", "ETH/USDT", EventType.TICK)
        clock.advance(30)
        await detector._check_gaps()
        clock.advance(10)
        detector.record_event("binance:exchange", "ETH/USDT", EventType.TICK)
        await detector._check_gaps()

        assert alerts[1].message == (
            "TICK events resumed for ETH/USDT from binance:exchange after 40s"
        )

    async def test_gap_reopens_after_resolution(
        self, detector: GapDetector, alerts: list, clock: FakeClock
    ) -> None:
        detector.record_event("binance:exchange", "BTC/USDT", EventType.TICK)
        clock.advance(10)
        await detector._check_gaps()
        detector.record_event("binance:exchange", "BTC/USDT", EventType.TICK)
        await detector._check_gaps()
        clock.advance(10)
        await detector._check_gaps()

        assert [a.alert_type for a in alerts] == ["DATA_GAP", "DATA_GAP_RESOLVED", "DATA_GAP"]

    async def test_colon_in_asset_is_preserved(
        self, detector: GapDetector, alerts: list, clock: FakeClock
    ) -> None:
        detector.record_event("binance:exchange", "BTC/USDT:USDT", EventType.TICK)
        clock.advance(10)
        await detector._check_gaps()

        assert [(a.adapter_id, a.asset) for a in alerts] == [("binance:exchange", "BTC/USDT:USDT")]

    async def test_trade_threshold_is_five_times(
        self, detector: GapDetector, alerts: list, clock: FakeClock
    ) -> None:
        detector.record_event("binance:exchange", "BTC/USDT", EventType.TRADE)
        clock.advance(25)
        await detector._check_gaps()
        assert alerts == []

        clock.advance(1)
        await detector._check_gaps()
        assert len(alerts) == 1
        assert "threshold 25s" in alerts[0].message

    async def test_news_events_ignored(
        self, detector: GapDetector, alerts: list, clock: FakeClock
    ) -> None:
        detector.record_event("rss:news", "BTC/USDT", EventType.NEWS_ARTICLE)
        detector.record_event("sentiment:vader", "BTC/USDT", EventType.SENTIMENT_SCORE)
        clock.advance(3600)
        await detector._check_gaps()

        assert alerts == []


class TestMalformedRateDetection:
    @pytest.mark.asyncio
    async def test_no_alert_below_threshold(self, detector: GapDetector, alerts: list) -> None:
        detector.record_malformed("binance:exchange")
        await detector._check_malformed_rates()
        assert len(alerts) == 0

    @pytest.mark.asyncio
    async def test_alert_above_threshold(self, detector: GapDetector, alerts: list) -> None:
        for _ in range(5):
            detector.record_malformed("binance:exchange")
        await detector._check_malformed_rates()
        assert len(alerts) == 1
        assert alerts[0].alert_type == "MALFORMED_SPIKE"
        assert alerts[0].severity.value == "LOW"


class TestGapDetectorLifecycle:
    @pytest.mark.asyncio
    async def test_start_stop(self, detector: GapDetector) -> None:
        await detector.start()
        assert detector._running is True
        await detector.stop()
        assert detector._running is False


class TestMalformedSpikeTransitions:
    async def test_spike_alerts_once_until_recovery(
        self, detector: GapDetector, alerts: list, clock: FakeClock
    ) -> None:
        for _ in range(12):  # two minutes of one bad event per 10 s
            detector.record_malformed("binance:exchange", "invalid_price")
            clock.advance(10)
            await detector._check_malformed_rates()
        assert [a.alert_type for a in alerts] == ["MALFORMED_SPIKE"]

        clock.advance(90)
        await detector._check_malformed_rates()
        for _ in range(3):
            detector.record_malformed("binance:exchange", "invalid_price")
        await detector._check_malformed_rates()
        await detector._check_malformed_rates()

        assert [a.alert_type for a in alerts] == ["MALFORMED_SPIKE", "MALFORMED_SPIKE"]

    async def test_spike_message_lists_reasons(self, detector: GapDetector, alerts: list) -> None:
        for _ in range(3):
            detector.record_malformed("binance:exchange", "missing_timestamp")
        for _ in range(9):
            detector.record_malformed("binance:exchange", "invalid_price")
        await detector._check_malformed_rates()

        assert [a.message for a in alerts] == [
            "binance:exchange malformed event rate 12/min exceeds threshold 2/min "
            "(invalid_price=9, missing_timestamp=3)"
        ]

    def test_old_entries_trimmed_on_insert(self, detector: GapDetector, clock: FakeClock) -> None:
        detector.record_malformed("binance:exchange", "empty_book")
        clock.advance(30)
        detector.record_malformed("binance:exchange", "short_row")
        clock.advance(31)
        detector.record_malformed("binance:exchange", "invalid_price")

        assert [reason for _, reason in detector._malformed_counts["binance:exchange"]] == [
            "short_row",
            "invalid_price",
        ]

    async def test_record_malformed_without_reason_still_works(
        self, detector: GapDetector, alerts: list
    ) -> None:
        for _ in range(3):
            detector.record_malformed("binance:exchange")
        await detector._check_malformed_rates()

        assert len(alerts) == 1
        assert "(invalid=3)" in alerts[0].message

    @pytest.mark.parametrize("period_s", [21, 25, 29])
    async def test_trickle_around_threshold_alerts_once(
        self, detector: GapDetector, alerts: list, clock: FakeClock, period_s: int
    ) -> None:
        for second in range(3600):  # the rate keeps crossing the threshold for an hour
            if second % period_s == 0:
                detector.record_malformed("binance:exchange", "invalid_price")
            if second % 10 == 0:
                await detector._check_malformed_rates()
            clock.advance(1)

        assert [a.alert_type for a in alerts] == ["MALFORMED_SPIKE"]

    async def test_spike_ends_after_a_full_window_at_or_below_threshold(
        self, detector: GapDetector, alerts: list, clock: FakeClock
    ) -> None:
        async def burst() -> None:
            for _ in range(3):
                detector.record_malformed("binance:exchange", "invalid_price")
            await detector._check_malformed_rates()

        await burst()
        # The rate is back at the threshold 60 s after the burst and has to stay there for 60 s.
        clock.advance(119)
        await detector._check_malformed_rates()
        await burst()
        assert len(alerts) == 1

        clock.advance(120)
        await detector._check_malformed_rates()
        await burst()
        assert len(alerts) == 2


class TestMalformedMemory:
    async def test_memory_does_not_grow_with_the_event_rate(
        self, detector: GapDetector, alerts: list, clock: FakeClock
    ) -> None:
        def record(count: int) -> None:  # spread over 50 s, so all stay in the window
            for _ in range(count):
                detector.record_malformed("binance:exchange", "invalid_price")
                clock.advance(50 / count)

        tracemalloc.start()
        try:
            record(1_000)
            clock.advance(61)
            before, _ = tracemalloc.get_traced_memory()
            record(100_000)
            after, _ = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        await detector._check_malformed_rates()

        assert after - before < 100_000  # bytes; one entry per event would take megabytes
        assert "rate 100000/min" in alerts[0].message


async def test_check_hooks_run_on_every_periodic_check() -> None:
    detector = GapDetector(check_interval=0.01)
    calls: list[int] = []
    twice = asyncio.Event()

    def hook() -> None:
        calls.append(1)
        if len(calls) == 2:
            twice.set()

    detector.add_check_hook(hook)
    await detector.start()
    try:
        async with asyncio.timeout(5):
            await twice.wait()
    finally:
        await detector.stop()
