"""Unit tests for ExchangeAdapter.

Tests normalization of Tick/OrderBookUpdate/Trade/Candle,
read-only access, and malformed payload handling.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import sys
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, call, patch

import ccxt
import pytest
import structlog
from nexus_common.health_publisher import HealthPublisher
from nexus_common.schemas.enums import AdapterStatus, EventType
from nexus_common.schemas.health_alert import HealthAlert
from nexus_common.schemas.market_event import MarketEvent
from nexus_ingestion.adapters.exchange_adapter import ExchangeAdapter
from structlog.testing import capture_logs


@pytest.fixture
def adapter() -> ExchangeAdapter:
    events: list[MarketEvent] = []
    a = ExchangeAdapter(
        "binance",
        sandbox=True,
        assets=["BTC/USDT"],
        timestamp_tolerance=120,
        event_callback=lambda e: events.append(e),
    )
    a._captured_events = events  # type: ignore[attr-defined]
    return a


def test_expected_streams_lists_four_types_per_asset() -> None:
    adapter = ExchangeAdapter("binance", assets=["BTC/USDT", "ETH/USDT"])

    streams = adapter.expected_streams()

    assert len(streams) == 8
    assert set(streams) == {
        (asset, event_type)
        for asset in ("BTC/USDT", "ETH/USDT")
        for event_type in (
            EventType.TICK,
            EventType.ORDER_BOOK_UPDATE,
            EventType.TRADE,
            EventType.CANDLE,
        )
    }


class TestTickNormalization:
    def test_valid_ticker_produces_tick_event(self, adapter: ExchangeAdapter) -> None:
        ts_ms = int(time.time() * 1000)
        ticker = {
            "bid": 67234.50,
            "ask": 67235.10,
            "last": 67234.80,
            "quoteVolume": 12345.67,
            "timestamp": ts_ms,
        }
        event = adapter._normalize_tick("BTC/USDT", ticker)
        assert event is not None
        assert event.event_type == EventType.TICK
        assert event.payload["bid"] == 67234.50

    def test_missing_bid_returns_none(self, adapter: ExchangeAdapter) -> None:
        ticker = {"bid": None, "ask": 100.0, "last": 99.0, "timestamp": int(time.time() * 1000)}
        event = adapter._normalize_tick("BTC/USDT", ticker)
        assert event is None
        assert adapter._malformed_count == 1

    def test_zero_price_returns_none(self, adapter: ExchangeAdapter) -> None:
        ticker = {"bid": 0, "ask": 100.0, "last": 99.0, "timestamp": int(time.time() * 1000)}
        event = adapter._normalize_tick("BTC/USDT", ticker)
        assert event is None

    @pytest.mark.parametrize(
        ("volumes", "expected"),
        [
            ({"quoteVolume": 500.0, "baseVolume": 2.0, "vwap": 10.0}, 500.0),
            ({"baseVolume": 2.0, "vwap": 10.0}, 20.0),
            ({"quoteVolume": 0, "baseVolume": 2.0, "vwap": 10.0}, 20.0),
            ({"baseVolume": 2.0}, 200.0),  # no vwap: the last price
            ({"baseVolume": 2.0, "vwap": None}, 200.0),
            ({"baseVolume": 2.0, "vwap": 0}, 200.0),
            ({}, 0),
        ],
    )
    def test_volume_is_in_the_quote_currency(
        self, adapter: ExchangeAdapter, volumes: dict, expected: float
    ) -> None:
        ticker = {"bid": 99.0, "ask": 101.0, "last": 100.0, "timestamp": int(time.time() * 1000)}
        event = adapter._normalize_tick("BTC/USDT", ticker | volumes)
        assert event is not None
        assert event.payload["volume_24h"] == expected


class TestOrderBookNormalization:
    def test_valid_orderbook(self, adapter: ExchangeAdapter) -> None:
        ts_ms = int(time.time() * 1000)
        ob = {
            "bids": [[67234.50, 1.5], [67234.00, 2.3]],
            "asks": [[67235.10, 0.8], [67235.50, 1.2]],
            "timestamp": ts_ms,
        }
        event = adapter._normalize_order_book("BTC/USDT", ob)
        assert event is not None
        assert event.event_type == EventType.ORDER_BOOK_UPDATE

    def test_empty_orderbook_returns_none(self, adapter: ExchangeAdapter) -> None:
        ob = {"bids": [], "asks": [], "timestamp": int(time.time() * 1000)}
        event = adapter._normalize_order_book("BTC/USDT", ob)
        assert event is None

    def test_asks_only_book_has_positive_depth(self, adapter: ExchangeAdapter) -> None:
        ob = {"bids": [], "asks": [[2.0, 1.0], [3.0, 1.0]], "timestamp": int(time.time() * 1000)}

        event = adapter._normalize_order_book("BTC/USDT", ob)

        assert event is not None
        assert event.payload["depth"] == 2

    def test_bids_only_book_has_positive_depth(self, adapter: ExchangeAdapter) -> None:
        ob = {"bids": [[1.0, 1.0]], "asks": [], "timestamp": int(time.time() * 1000)}

        event = adapter._normalize_order_book("BTC/USDT", ob)

        assert event is not None
        assert event.payload["depth"] == 1

    def test_payload_not_affected_by_later_book_updates(self, adapter: ExchangeAdapter) -> None:
        from ccxt.async_support.base.ws.order_book import OrderBook

        book = OrderBook(
            {"bids": [[100.0, 1.0]], "asks": [[101.0, 1.0]], "timestamp": int(time.time() * 1000)}
        )
        event = adapter._normalize_order_book("BTC/USDT", book)
        assert event is not None
        serialised_first = json.dumps(event.payload)

        book["bids"].storeArray([100.0, 9.0])
        book["asks"].storeArray([101.0, 7.0])

        assert event.payload["bids"] == [[100.0, 1.0]]
        assert event.payload["asks"] == [[101.0, 1.0]]
        assert json.dumps(event.payload) == serialised_first

    def test_levels_are_plain_two_element_float_lists(self, adapter: ExchangeAdapter) -> None:
        ob = {"bids": [[1, 2, 99]], "asks": [[3, 4, 98]], "timestamp": int(time.time() * 1000)}
        event = adapter._normalize_order_book("BTC/USDT", ob)
        assert event is not None
        assert event.payload["bids"] == [[1.0, 2.0]]
        assert event.payload["asks"] == [[3.0, 4.0]]
        for level in event.payload["bids"] + event.payload["asks"]:
            assert type(level) is list
            assert len(level) == 2
            assert type(level[0]) is float
            assert type(level[1]) is float

    def test_malformed_level_marks_book_malformed(self, adapter: ExchangeAdapter) -> None:
        ob = {"bids": [[100.0]], "asks": [[101.0, 1.0]], "timestamp": int(time.time() * 1000)}
        event = adapter._normalize_order_book("BTC/USDT", ob)
        assert event is None
        assert adapter._malformed_count == 1

    def test_only_top_ten_levels_kept(self, adapter: ExchangeAdapter) -> None:
        ob = {
            "bids": [[100.0 - i, 1.0] for i in range(15)],
            "asks": [[101.0 + i, 1.0] for i in range(15)],
            "timestamp": int(time.time() * 1000),
        }
        event = adapter._normalize_order_book("BTC/USDT", ob)
        assert event is not None
        assert len(event.payload["bids"]) == 10
        assert len(event.payload["asks"]) == 10
        assert event.payload["depth"] == 10


class TestTradeNormalization:
    def test_valid_trade(self, adapter: ExchangeAdapter) -> None:
        ts_ms = int(time.time() * 1000)
        trade = {
            "id": "12345",
            "price": 67234.80,
            "amount": 0.15,
            "side": "buy",
            "takerOrMaker": "taker",
            "timestamp": ts_ms,
        }
        event = adapter._normalize_trade("BTC/USDT", trade)
        assert event is not None
        assert event.event_type == EventType.TRADE
        assert event.payload["trade_id"] == "12345"

    def test_zero_price_trade_returns_none(self, adapter: ExchangeAdapter) -> None:
        trade = {
            "id": "1",
            "price": 0,
            "amount": 1.0,
            "side": "buy",
            "timestamp": int(time.time() * 1000),
        }
        event = adapter._normalize_trade("BTC/USDT", trade)
        assert event is None

    @pytest.mark.parametrize("trade_id", [None, ""])
    async def test_trade_without_id_is_malformed(
        self, adapter: ExchangeAdapter, trade_id: str | None
    ) -> None:
        trade = {
            "id": trade_id,
            "price": 1.0,
            "amount": 1.0,
            "side": "buy",
            "timestamp": int(time.time() * 1000),
        }
        event = adapter._normalize_trade("BTC/USDT", trade)
        assert event is not None

        await adapter._emit_event(event)

        assert adapter._captured_events == []  # type: ignore[attr-defined]
        assert adapter._malformed_count == 1

    def test_numeric_trade_id_becomes_string(self, adapter: ExchangeAdapter) -> None:
        trade = {
            "id": 123,
            "price": 1.0,
            "amount": 1.0,
            "side": "buy",
            "timestamp": int(time.time() * 1000),
        }

        event = adapter._normalize_trade("BTC/USDT", trade)

        assert event is not None
        assert event.payload["trade_id"] == "123"


class TestCandleNormalization:
    def test_valid_candle(self, adapter: ExchangeAdapter) -> None:
        ts_ms = int(time.time() * 1000)
        ohlcv = [ts_ms, 67200.0, 67300.0, 67150.0, 67234.80, 456.78]
        event = adapter._normalize_candle("BTC/USDT", ohlcv)
        assert event is not None
        assert event.event_type == EventType.CANDLE

    def test_short_ohlcv_returns_none(self, adapter: ExchangeAdapter) -> None:
        event = adapter._normalize_candle("BTC/USDT", [1, 2, 3])
        assert event is None

    @staticmethod
    def _candle_aged(age_s: float) -> list[float]:
        return [int((time.time() - age_s) * 1000), 100.0, 101.0, 99.0, 100.5, 5.0]

    def test_closing_update_accepted_with_default_tolerance(self) -> None:
        strict = ExchangeAdapter("binance", timestamp_tolerance=60)
        event = strict._normalize_candle("BTC/USDT", self._candle_aged(61))
        assert event is not None
        assert event.event_type == EventType.CANDLE
        assert strict._malformed_count == 0

    def test_candle_just_inside_the_age_bound_accepted(self) -> None:
        strict = ExchangeAdapter("binance", timestamp_tolerance=60)
        event = strict._normalize_candle("BTC/USDT", self._candle_aged(119))
        assert event is not None
        assert strict._malformed_count == 0

    def test_candle_older_than_timeframe_plus_tolerance_rejected(self) -> None:
        strict = ExchangeAdapter("binance", timestamp_tolerance=60)
        event = strict._normalize_candle("BTC/USDT", self._candle_aged(125))
        assert event is None
        assert strict._stale_count == 1
        assert strict._malformed_count == 0

    def test_future_candle_still_rejected(self) -> None:
        strict = ExchangeAdapter("binance", timestamp_tolerance=60)
        event = strict._normalize_candle("BTC/USDT", self._candle_aged(-90))
        assert event is None
        assert strict._stale_count == 1
        assert strict._malformed_count == 0

    @pytest.mark.asyncio
    async def test_watch_and_payload_use_the_same_timeframe(self) -> None:
        events: list[MarketEvent] = []
        a = ExchangeAdapter("binance", timestamp_tolerance=60, event_callback=events.append)
        a._running = True

        async def fake_watch_ohlcv(asset: str, timeframe: str) -> list[list[float]]:
            a._running = False
            return [self._candle_aged(1)]

        a._exchange = MagicMock()
        a._exchange.watch_ohlcv = MagicMock(side_effect=fake_watch_ohlcv)
        await a._watch_ohlcv("BTC/USDT")

        watched_timeframe = a._exchange.watch_ohlcv.call_args.args[1]
        assert len(events) == 1
        assert events[0].payload["timeframe"] == watched_timeframe


def _tick_event(**overrides: float) -> MarketEvent:
    payload: dict[str, object] = {"bid": 1.0, "ask": 2.0, "last": 1.0, "volume_24h": 3.0}
    return MarketEvent(
        source="binance:exchange",
        asset="BTC/USDT",
        timestamp=datetime.now(UTC),
        event_type=EventType.TICK,
        payload=payload | overrides,
    )


class TestContractValidity:
    @pytest.mark.parametrize(
        "event",
        [
            pytest.param(_tick_event(bid=2.0, ask=1.0), id="tick-ask-below-bid"),
            pytest.param(_tick_event(volume_24h=float("nan")), id="tick-nan-volume"),
            pytest.param(
                MarketEvent(
                    source="binance:exchange",
                    asset="BTC/USDT",
                    timestamp=datetime.now(UTC),
                    event_type=EventType.CANDLE,
                    payload={
                        "open": 5.0,
                        "high": 1.0,
                        "low": 9.0,
                        "close": 5.0,
                        "volume": 1.0,
                        "timeframe": "1m",
                    },
                ),
                id="candle-high-below-low",
            ),
            pytest.param(
                MarketEvent(
                    source="binance:exchange",
                    asset="BTC/USDT",
                    timestamp=datetime.now(UTC),
                    event_type=EventType.TRADE,
                    payload={"trade_id": "1", "price": 1.0, "amount": 1.0, "side": "hold"},
                ),
                id="trade-unknown-side",
            ),
        ],
    )
    async def test_invalid_payload_not_emitted(
        self, adapter: ExchangeAdapter, event: MarketEvent
    ) -> None:
        emitted = await adapter._emit_event(event)

        assert emitted is False
        assert adapter._captured_events == []  # type: ignore[attr-defined]
        assert adapter._malformed_count == 1
        assert adapter._event_count == 0

    async def test_book_with_nan_size_is_dropped_and_counted(
        self, adapter: ExchangeAdapter
    ) -> None:
        ob = {
            "bids": [[1.0, float("nan")]],
            "asks": [[2.0, 1.0]],
            "timestamp": int(time.time() * 1000),
        }
        event = adapter._normalize_order_book("BTC/USDT", ob)
        assert event is not None

        emitted = await adapter._emit_event(event)

        assert emitted is False
        assert adapter._captured_events == []  # type: ignore[attr-defined]
        assert adapter._malformed_count == 1
        assert adapter._event_count == 0

    async def test_valid_event_is_emitted_and_counted(self, adapter: ExchangeAdapter) -> None:
        event = _tick_event()

        emitted = await adapter._emit_event(event)

        assert emitted is True
        assert adapter._captured_events == [event]  # type: ignore[attr-defined]
        assert adapter._event_count == 1
        assert adapter._malformed_count == 0


class TestReadOnlyAccess:
    """Verify no exchange write operations."""

    def test_no_create_order_calls(self) -> None:
        from nexus_ingestion.adapters import exchange_adapter

        source = inspect.getsource(exchange_adapter)
        assert "create_order" not in source
        assert "cancel_order" not in source
        assert "edit_order" not in source


class TestCredentialHandling:
    """Credentials must be stored as SecretStr and never exposed in repr."""

    def test_credentials_stored_as_secret_str(self) -> None:
        from pydantic import SecretStr

        adapter = ExchangeAdapter(
            "binance",
            api_key=SecretStr("my_api_key"),
            api_secret=SecretStr("my_api_secret"),
            sandbox=True,
        )
        assert isinstance(adapter._api_key, SecretStr)
        assert isinstance(adapter._api_secret, SecretStr)

    def test_credentials_not_exposed_in_repr(self) -> None:
        from pydantic import SecretStr

        adapter = ExchangeAdapter(
            "binance",
            api_key=SecretStr("super_secret_key"),
            api_secret=SecretStr("super_secret_value"),
            sandbox=True,
        )
        assert "super_secret_key" not in repr(adapter._api_key)
        assert "super_secret_value" not in repr(adapter._api_secret)


class TestTimestampTolerance:
    def test_old_timestamp_rejected(self, adapter: ExchangeAdapter) -> None:
        old_ts_ms = int((time.time() - 300) * 1000)  # 5 minutes ago
        ticker = {
            "bid": 100.0,
            "ask": 101.0,
            "last": 100.5,
            "quoteVolume": 0,
            "timestamp": old_ts_ms,
        }
        event = adapter._normalize_tick("BTC/USDT", ticker)
        assert event is None

    def test_recent_timestamp_accepted(self, adapter: ExchangeAdapter) -> None:
        ts_ms = int(time.time() * 1000)
        ticker = {"bid": 100.0, "ask": 101.0, "last": 100.5, "quoteVolume": 0, "timestamp": ts_ms}
        event = adapter._normalize_tick("BTC/USDT", ticker)
        assert event is not None

    def test_non_candle_events_keep_strict_tolerance(self) -> None:
        strict = ExchangeAdapter("binance", timestamp_tolerance=60)
        old_ts_ms = int((time.time() - 61) * 1000)
        ticker = {
            "bid": 100.0,
            "ask": 101.0,
            "last": 100.5,
            "quoteVolume": 0,
            "timestamp": old_ts_ms,
        }
        trade = {"id": "1", "price": 100.0, "amount": 1.0, "side": "buy", "timestamp": old_ts_ms}
        assert strict._normalize_tick("BTC/USDT", ticker) is None
        book = {
            "bids": [[100.0, 1.0]],
            "asks": [[101.0, 1.0]],
            "timestamp": old_ts_ms,
        }
        assert strict._normalize_trade("BTC/USDT", trade) is None
        assert strict._normalize_order_book("BTC/USDT", book) is None
        assert strict._stale_count == 3
        assert strict._malformed_count == 0


class TestMalformedPayloadHandling:
    def test_malformed_count_increments(self, adapter: ExchangeAdapter) -> None:
        adapter._normalize_tick("BTC/USDT", {})
        adapter._normalize_tick(
            "BTC/USDT", {"bid": None, "ask": None, "last": None, "timestamp": None}
        )
        assert adapter._malformed_count >= 2


# --- Reconnection tests ---


class _FlakyExchange:
    """Stands in for ccxt.pro: the first watch_ticker call fails, the other streams stay idle."""

    def __init__(self) -> None:
        self.ticker_calls = 0
        self._closed = asyncio.Event()

    async def watch_ticker(self, asset: str) -> dict:
        self.ticker_calls += 1
        if self.ticker_calls == 1:
            raise ccxt.NetworkError("down")
        await asyncio.sleep(0.01)  # a fake that never yields would starve the event loop
        return {
            "bid": 100.0,
            "ask": 101.0,
            "last": 100.5,
            "baseVolume": 1.0,
            "timestamp": int(time.time() * 1000),
        }

    async def watch_order_book(self, asset: str) -> dict:
        await self._closed.wait()
        return {}

    async def watch_trades(self, asset: str) -> list:
        await self._closed.wait()
        return []

    async def watch_ohlcv(self, asset: str, timeframe: str) -> list:
        await self._closed.wait()
        return []

    async def close(self) -> None:
        self._closed.set()


async def _connect(adapter: ExchangeAdapter) -> None:
    """Run connect() against a fake ccxt.pro."""
    mock_ccxtpro = MagicMock()
    mock_ccxtpro.binance = MagicMock(return_value=MagicMock())
    with patch.dict(sys.modules, {"ccxt.pro": mock_ccxtpro}):
        await adapter.connect()


class TestReconnectionStateTransitions:
    """Adapter state transitions and health alert emission on reconnection."""

    @pytest.mark.asyncio
    async def test_new_adapter_not_connected_and_first_update_is_silent(self) -> None:
        alerts: list = []
        adapter = ExchangeAdapter("binance", health_callback=alerts.append)
        assert adapter.status == AdapterStatus.RECONNECTING

        await _connect(adapter)
        assert adapter.status == AdapterStatus.RECONNECTING

        await adapter._mark_stream_ok("watch_ticker:BTC/USDT")
        assert adapter.status == AdapterStatus.CONNECTED
        assert alerts == []

    @pytest.mark.asyncio
    async def test_network_error_reconnect(self) -> None:
        """A NetworkError from a watch call reports reconnecting, the next success recovery."""
        transitions: list[tuple[str, AdapterStatus]] = []
        adapter = ExchangeAdapter(
            "binance",
            assets=["BTC/USDT"],
            timestamp_tolerance=120,
            health_callback=lambda a: transitions.append((a.alert_type, adapter.status)),
        )
        exchange = _FlakyExchange()
        adapter._exchange = exchange
        adapter._get_reconnect_delay = lambda attempt: 0.0  # no real backoff
        assert adapter.status == AdapterStatus.RECONNECTING  # nothing received yet

        task = asyncio.create_task(adapter.run())
        try:
            async with asyncio.timeout(2):
                while exchange.ticker_calls < 2:
                    await asyncio.sleep(0.01)
                await asyncio.sleep(0.05)
        finally:
            await adapter.stop()
            await asyncio.wait_for(task, 2)

        assert transitions == [
            ("ADAPTER_RECONNECTING", AdapterStatus.RECONNECTING),
            ("ADAPTER_RECOVERED", AdapterStatus.CONNECTED),
        ]
        assert adapter.status == AdapterStatus.CONNECTED

    @pytest.mark.asyncio
    async def test_reconnecting_to_down_after_max_attempts(self) -> None:
        adapter = ExchangeAdapter("binance", sandbox=True, max_reconnect_attempts=3)
        adapter.status = AdapterStatus.RECONNECTING
        await adapter._check_and_transition_to_down(3)
        assert adapter.status == AdapterStatus.DOWN

    @pytest.mark.asyncio
    async def test_recovered_from_reconnecting(self) -> None:
        alerts: list = []
        adapter = ExchangeAdapter(
            "binance",
            sandbox=True,
            health_callback=lambda a: alerts.append(a),
        )
        adapter.status = AdapterStatus.RECONNECTING
        adapter._stream_reconnect_attempts["watch_ticker:BTC/USDT"] = 2
        await adapter._transition_to_connected("watch_ticker:BTC/USDT")
        assert adapter.status == AdapterStatus.CONNECTED
        assert adapter._stream_reconnect_attempts == {}

    @pytest.mark.asyncio
    async def test_health_alerts_emitted_on_transitions(self) -> None:
        alerts: list = []
        adapter = ExchangeAdapter(
            "binance",
            sandbox=True,
            health_callback=lambda a: alerts.append(a),
        )

        # CONNECTED → RECONNECTING
        await adapter._transition_to_reconnecting()
        assert len(alerts) == 1
        assert alerts[0].alert_type == "ADAPTER_RECONNECTING"

        # RECONNECTING → CONNECTED (recovered)
        await adapter._transition_to_connected("watch_ticker:BTC/USDT")
        assert len(alerts) == 2
        assert alerts[1].alert_type == "ADAPTER_RECOVERED"

    @pytest.mark.asyncio
    async def test_async_health_callback_is_awaited(self) -> None:
        """Async health callbacks must be awaited — regression guard for Bug 1."""
        async_callback = AsyncMock()
        adapter = ExchangeAdapter("binance", sandbox=True, health_callback=async_callback)

        await adapter._transition_to_reconnecting()
        async_callback.assert_awaited_once()
        assert async_callback.call_args[0][0].alert_type == "ADAPTER_RECONNECTING"

        adapter.status = AdapterStatus.RECONNECTING
        await adapter._transition_to_connected("watch_ticker:BTC/USDT")
        assert async_callback.await_count == 2
        assert async_callback.call_args[0][0].alert_type == "ADAPTER_RECOVERED"

    @pytest.mark.asyncio
    async def test_per_stream_counters_are_independent(self) -> None:
        """Two streams failing simultaneously must each get their own counter.

        Regression guard for Bug 3.
        """
        adapter = ExchangeAdapter("binance", sandbox=True, max_reconnect_attempts=10)
        adapter.status = AdapterStatus.RECONNECTING

        try:
            from ccxt.base.errors import NetworkError
        except ImportError:
            pytest.skip("ccxt not installed")

        error = NetworkError("disconnected")
        with patch("asyncio.sleep", new_callable=AsyncMock):
            await adapter._handle_watch_error("watch_ticker", "BTC/USDT", error)
            await adapter._handle_watch_error("watch_order_book", "BTC/USDT", error)

        assert adapter._stream_reconnect_attempts["watch_ticker:BTC/USDT"] == 1
        assert adapter._stream_reconnect_attempts["watch_order_book:BTC/USDT"] == 1

    @pytest.mark.asyncio
    async def test_check_and_transition_to_down_below_threshold(self) -> None:
        """Status must stay RECONNECTING when attempts < max."""
        adapter = ExchangeAdapter("binance", sandbox=True, max_reconnect_attempts=5)
        adapter.status = AdapterStatus.RECONNECTING
        await adapter._check_and_transition_to_down(4)
        assert adapter.status == AdapterStatus.RECONNECTING

    @pytest.mark.asyncio
    async def test_exponential_backoff_timing(self) -> None:
        adapter = ExchangeAdapter("binance", sandbox=True, max_reconnect_attempts=5)
        # Verify backoff increases
        delays = [adapter._get_reconnect_delay(attempt) for attempt in range(5)]
        assert delays[0] < delays[1] < delays[2]
        assert all(d <= 60.0 for d in delays)

    def test_backoff_delay_stays_capped_after_many_attempts(self) -> None:
        """2**1024 does not fit in a float: hours of network errors must not raise."""
        adapter = ExchangeAdapter("binance", sandbox=True)
        assert adapter._get_reconnect_delay(1024) == 60.0

    @pytest.mark.asyncio
    async def test_new_run_forgets_reconnect_attempts(self) -> None:
        """A restarted adapter must not continue the backoff of the previous run."""
        adapter = ExchangeAdapter("binance", sandbox=True, assets=[])
        adapter._stream_reconnect_attempts["watch_ticker:BTC/USDT"] = 1024

        await adapter.run()

        assert adapter._stream_reconnect_attempts == {}

    @pytest.mark.asyncio
    async def test_only_recovered_stream_counter_is_cleared(self) -> None:
        """Counter for the recovering stream is removed; other streams are unaffected."""
        adapter = ExchangeAdapter("binance", sandbox=True)
        adapter.status = AdapterStatus.RECONNECTING
        adapter._stream_reconnect_attempts["watch_ticker:BTC/USDT"] = 3
        adapter._stream_reconnect_attempts["watch_order_book:BTC/USDT"] = 2

        await adapter._transition_to_connected("watch_ticker:BTC/USDT")

        assert "watch_ticker:BTC/USDT" not in adapter._stream_reconnect_attempts
        assert adapter._stream_reconnect_attempts["watch_order_book:BTC/USDT"] == 2

    @staticmethod
    async def _fail(adapter: ExchangeAdapter, method: str, error: Exception | None = None) -> float:
        """Report one failed watch call and return the backoff delay it asked for."""
        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            await adapter._handle_watch_error(
                method, "BTC/USDT", error or ccxt.NetworkError("stream down")
            )
        sleep.assert_awaited_once()
        return sleep.await_args.args[0]

    @pytest.mark.asyncio
    async def test_connected_to_reconnecting_on_network_error(self) -> None:
        alerts: list = []
        adapter = ExchangeAdapter("binance", health_callback=alerts.append)
        await _connect(adapter)
        assert adapter.status != AdapterStatus.CONNECTED

        await adapter._mark_stream_ok("watch_ticker:BTC/USDT")
        assert adapter.status == AdapterStatus.CONNECTED
        assert alerts == []

        await self._fail(adapter, "watch_ticker", ccxt.NetworkError("disconnected"))
        assert adapter.status == AdapterStatus.RECONNECTING
        assert [a.alert_type for a in alerts] == ["ADAPTER_RECONNECTING"]

    @pytest.mark.asyncio
    async def test_one_failing_stream_escalates_to_down_while_others_healthy(self) -> None:
        alerts: list = []
        adapter = ExchangeAdapter(
            "binance", max_reconnect_attempts=3, health_callback=alerts.append
        )
        await _connect(adapter)

        counters = []
        for _ in range(3):
            await adapter._mark_stream_ok("watch_ticker:BTC/USDT")
            await self._fail(adapter, "watch_trades")
            counters.append(adapter._stream_reconnect_attempts["watch_trades:BTC/USDT"])

        assert counters == [1, 2, 3]
        assert adapter.status == AdapterStatus.DOWN
        assert [a.alert_type for a in alerts] == ["ADAPTER_RECONNECTING", "ADAPTER_DOWN"]

    @pytest.mark.asyncio
    async def test_no_flapping_alerts(self) -> None:
        alerts: list = []
        adapter = ExchangeAdapter("binance", health_callback=alerts.append)
        await _connect(adapter)

        for _ in range(3):
            await self._fail(adapter, "watch_trades")
            for _ in range(50):
                await adapter._mark_stream_ok("watch_ticker:BTC/USDT")

        assert adapter._stream_reconnect_attempts == {"watch_trades:BTC/USDT": 3}
        assert adapter.status == AdapterStatus.RECONNECTING
        assert [a.alert_type for a in alerts] == ["ADAPTER_RECONNECTING"]

    @pytest.mark.asyncio
    async def test_backoff_uses_failing_streams_own_counter(self) -> None:
        adapter = ExchangeAdapter("binance")
        delays = []
        for _ in range(7):
            await adapter._mark_stream_ok("watch_ticker:BTC/USDT")
            delays.append(await self._fail(adapter, "watch_trades"))
        assert delays == [2.0, 4.0, 8.0, 16.0, 32.0, 60.0, 60.0]

    @pytest.mark.asyncio
    async def test_counter_cleared_on_success_even_if_connected(self) -> None:
        adapter = ExchangeAdapter("binance")
        adapter._stream_reconnect_attempts["watch_trades:BTC/USDT"] = 2
        adapter.status = AdapterStatus.CONNECTED

        await adapter._mark_stream_ok("watch_trades:BTC/USDT")

        assert adapter._stream_reconnect_attempts == {}

    @pytest.mark.asyncio
    async def test_recovered_sent_once_when_last_failing_stream_recovers(self) -> None:
        alerts: list = []
        adapter = ExchangeAdapter("binance", health_callback=alerts.append)
        await _connect(adapter)
        await self._fail(adapter, "watch_trades")
        await self._fail(adapter, "watch_ohlcv")

        await adapter._mark_stream_ok("watch_trades:BTC/USDT")
        assert adapter.status == AdapterStatus.RECONNECTING
        assert [a.alert_type for a in alerts] == ["ADAPTER_RECONNECTING"]

        await adapter._mark_stream_ok("watch_ohlcv:BTC/USDT")
        await adapter._mark_stream_ok("watch_trades:BTC/USDT")
        assert adapter.status == AdapterStatus.CONNECTED
        assert [a.alert_type for a in alerts] == ["ADAPTER_RECONNECTING", "ADAPTER_RECOVERED"]

    @pytest.mark.asyncio
    async def test_down_to_reconnecting_is_silent_while_another_stream_still_fails(self) -> None:
        alerts: list = []
        adapter = ExchangeAdapter(
            "binance", max_reconnect_attempts=2, health_callback=alerts.append
        )
        await _connect(adapter)
        await self._fail(adapter, "watch_trades")
        await self._fail(adapter, "watch_trades")
        await self._fail(adapter, "watch_ohlcv")
        assert adapter.status == AdapterStatus.DOWN

        await adapter._mark_stream_ok("watch_trades:BTC/USDT")

        assert adapter.status == AdapterStatus.RECONNECTING
        assert [a.alert_type for a in alerts] == ["ADAPTER_RECONNECTING", "ADAPTER_DOWN"]

    @pytest.mark.asyncio
    async def test_bad_symbol_counts_backs_off_and_ends_down(self) -> None:
        """A configuration error is not a NetworkError but must escalate the same way."""
        alerts: list = []
        adapter = ExchangeAdapter(
            "binance", max_reconnect_attempts=3, health_callback=alerts.append
        )
        await _connect(adapter)

        error = ccxt.BadSymbol("binance does not have market symbol BTC/USDTT")
        delays = [await self._fail(adapter, "watch_ticker", error) for _ in range(4)]

        assert delays == [2.0, 4.0, 8.0, 16.0]
        assert adapter.status == AdapterStatus.DOWN
        assert [a.alert_type for a in alerts] == ["ADAPTER_RECONNECTING", "ADAPTER_DOWN"]

    @pytest.mark.asyncio
    async def test_failure_during_first_update_phase_alerts_reconnecting_once(self) -> None:
        alerts: list = []
        adapter = ExchangeAdapter("binance", health_callback=alerts.append)
        await _connect(adapter)

        await self._fail(adapter, "watch_ticker")
        await self._fail(adapter, "watch_trades")
        assert [a.alert_type for a in alerts] == ["ADAPTER_RECONNECTING"]

        await adapter._mark_stream_ok("watch_ticker:BTC/USDT")
        await adapter._mark_stream_ok("watch_trades:BTC/USDT")
        assert [a.alert_type for a in alerts] == ["ADAPTER_RECONNECTING", "ADAPTER_RECOVERED"]

    @pytest.mark.asyncio
    async def test_recovered_sent_after_restart_following_down(self) -> None:
        alerts: list = []
        adapter = ExchangeAdapter(
            "binance", max_reconnect_attempts=1, health_callback=alerts.append
        )
        await _connect(adapter)
        await self._fail(adapter, "watch_ticker")
        assert [a.alert_type for a in alerts] == ["ADAPTER_DOWN"]

        await _connect(adapter)  # the supervisor restarts the adapter
        assert adapter.status == AdapterStatus.RECONNECTING
        await adapter._mark_stream_ok("watch_ticker:BTC/USDT")

        assert adapter.status == AdapterStatus.CONNECTED
        assert [a.alert_type for a in alerts] == ["ADAPTER_DOWN", "ADAPTER_RECOVERED"]

    @pytest.mark.asyncio
    async def test_failure_while_recovered_alert_is_sent_starts_a_new_incident(self) -> None:
        """Publishing an alert takes time; another stream can fail before it returns."""
        alerts: list[str] = []

        async def publish(alert: HealthAlert) -> None:
            alerts.append(alert.alert_type)
            if alert.alert_type == "ADAPTER_RECOVERED":
                await self._fail(adapter, "watch_ohlcv")

        adapter = ExchangeAdapter("binance", health_callback=publish)
        await _connect(adapter)
        await self._fail(adapter, "watch_trades")
        await adapter._mark_stream_ok("watch_trades:BTC/USDT")

        assert adapter.status == AdapterStatus.RECONNECTING
        assert alerts == ["ADAPTER_RECONNECTING", "ADAPTER_RECOVERED", "ADAPTER_RECONNECTING"]

    @staticmethod
    def _exchange_with_ticks(adapter: ExchangeAdapter, count: int) -> MagicMock:
        """An exchange whose ticker works; the adapter stops with the last of `count` ticks."""
        calls = 0

        async def watch_ticker(asset: str) -> dict:
            nonlocal calls
            calls += 1
            if calls == count:
                adapter._running = False
            now_ms = int(time.time() * 1000)
            return {"bid": 100.0, "ask": 101.0, "last": 100.5, "timestamp": now_ms}

        return MagicMock(watch_ticker=watch_ticker)

    @pytest.mark.asyncio
    async def test_processing_error_does_not_mark_stream_failed(self) -> None:
        """A failing consumer of the events is not an exchange outage."""
        alerts: list = []

        def failing_event_callback(event: MarketEvent) -> None:
            raise RuntimeError("redis is down")

        adapter = ExchangeAdapter(
            "binance", event_callback=failing_event_callback, health_callback=alerts.append
        )
        await _connect(adapter)
        adapter._exchange = self._exchange_with_ticks(adapter, 1)
        adapter._running = True

        with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
            await adapter._watch_ticker("BTC/USDT")

        assert adapter._stream_reconnect_attempts == {}
        assert adapter._error_count == 1
        assert adapter.status == AdapterStatus.CONNECTED
        assert alerts == []
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_cancelled_error_from_a_consumer_does_not_end_the_stream(self) -> None:
        events: list[MarketEvent] = []

        def cancelled_once(event: MarketEvent) -> None:
            events.append(event)
            if len(events) == 1:
                raise asyncio.CancelledError

        adapter = ExchangeAdapter("binance", event_callback=cancelled_once)
        adapter._exchange = self._exchange_with_ticks(adapter, 2)
        adapter._running = True

        await adapter._watch_ticker("BTC/USDT")

        assert len(events) == 2
        assert adapter._error_count == 1
        assert adapter._stream_reconnect_attempts == {}  # the exchange stream itself works

    @pytest.mark.asyncio
    async def test_failing_recovery_alert_does_not_end_the_stream(self) -> None:
        events: list[MarketEvent] = []

        def failing_health_callback(alert: HealthAlert) -> None:
            raise RuntimeError("redis is down")

        adapter = ExchangeAdapter(
            "binance", event_callback=events.append, health_callback=failing_health_callback
        )
        adapter._unhealthy_alerted = True
        adapter._exchange = self._exchange_with_ticks(adapter, 2)
        adapter._running = True

        with patch("asyncio.sleep", new_callable=AsyncMock):
            await adapter._watch_ticker("BTC/USDT")

        assert adapter.status == AdapterStatus.CONNECTED
        assert len(events) == 1  # the update after the failed alert is delivered


class TestAdapterDownFloodGuard:
    @pytest.mark.asyncio
    async def test_adapter_down_emitted_once_not_again_when_already_down(self) -> None:
        """ADAPTER_DOWN must fire only on RECONNECTING→DOWN; silent when already DOWN."""
        alerts: list = []
        adapter = ExchangeAdapter(
            "binance",
            sandbox=True,
            max_reconnect_attempts=1,
            health_callback=lambda a: alerts.append(a),
        )
        adapter.status = AdapterStatus.RECONNECTING

        # First call: RECONNECTING → DOWN, alert emitted
        await adapter._check_and_transition_to_down(1)
        assert adapter.status == AdapterStatus.DOWN
        assert len([a for a in alerts if a.alert_type == "ADAPTER_DOWN"]) == 1

        # Subsequent calls while already DOWN: silent
        await adapter._check_and_transition_to_down(2)
        await adapter._check_and_transition_to_down(3)
        assert len([a for a in alerts if a.alert_type == "ADAPTER_DOWN"]) == 1


class TestOrderBookTimestamp:
    def test_missing_timestamp_takes_the_receive_time(self, adapter: ExchangeAdapter) -> None:
        """binance spot: a book built from the REST snapshot alone has no timestamp."""
        ob = {"bids": [[67234.50, 1.5]], "asks": [[67235.10, 0.8]], "timestamp": None}
        before = datetime.now(UTC)

        event = adapter._normalize_order_book("BTC/USDT", ob)

        assert event is not None
        assert before - timedelta(seconds=1) <= event.timestamp <= datetime.now(UTC)
        assert adapter._malformed_count == 0

    def test_stale_timestamp_returns_none(self, adapter: ExchangeAdapter) -> None:
        old_ts_ms = int((time.time() - 300) * 1000)  # 5 minutes ago, outside 120s tolerance
        ob = {"bids": [[67234.50, 1.5]], "asks": [[67235.10, 0.8]], "timestamp": old_ts_ms}
        event = adapter._normalize_order_book("BTC/USDT", ob)
        assert event is None
        assert adapter._stale_count == 1
        assert adapter._malformed_count == 0


class TestConnect:
    """Tests for ExchangeAdapter.connect() — patches ccxt.pro via sys.modules."""

    def _patch_ccxtpro(self, exchange_id: str, exchange_instance: object) -> object:
        import sys
        from unittest.mock import MagicMock

        mock_ccxtpro = MagicMock()
        setattr(mock_ccxtpro, exchange_id, MagicMock(return_value=exchange_instance))
        return patch.dict(sys.modules, {"ccxt.pro": mock_ccxtpro})

    @pytest.mark.asyncio
    async def test_connect_creates_exchange_instance(self) -> None:
        import sys

        adapter = ExchangeAdapter("binance", sandbox=True)
        mock_exchange = MagicMock()
        mock_ccxtpro = MagicMock()
        mock_ccxtpro.binance = MagicMock(return_value=mock_exchange)

        with patch.dict(sys.modules, {"ccxt.pro": mock_ccxtpro}):
            await adapter.connect()

        assert adapter._exchange is mock_exchange
        mock_exchange.set_sandbox_mode.assert_called_once_with(True)

    @pytest.mark.asyncio
    async def test_connect_passes_api_credentials(self) -> None:
        import sys

        from pydantic import SecretStr

        adapter = ExchangeAdapter(
            "binance",
            api_key=SecretStr("key123"),
            api_secret=SecretStr("secret456"),
            sandbox=False,
        )
        mock_exchange = MagicMock()
        mock_exchange_class = MagicMock(return_value=mock_exchange)
        mock_ccxtpro = MagicMock()
        mock_ccxtpro.binance = mock_exchange_class

        with patch.dict(sys.modules, {"ccxt.pro": mock_ccxtpro}):
            await adapter.connect()

        config = mock_exchange_class.call_args[0][0]
        assert config["apiKey"] == "key123"  # pragma: allowlist secret
        assert config["secret"] == "secret456"  # pragma: allowlist secret

    @pytest.mark.asyncio
    async def test_connect_unsupported_exchange_raises(self) -> None:
        import sys

        adapter = ExchangeAdapter("notarealexchange", sandbox=True)
        # spec=[] → attribute access raises AttributeError → getattr(obj, name, None) returns None
        mock_ccxtpro = MagicMock(spec=[])

        with patch.dict(sys.modules, {"ccxt.pro": mock_ccxtpro}):
            with pytest.raises(ValueError, match="Unsupported exchange"):
                await adapter.connect()

    @pytest.mark.asyncio
    async def test_connect_logs_the_id_of_an_unsupported_exchange(self) -> None:
        """The supervisor logs only the type of the exception, so the id is logged here."""
        with capture_logs() as logs:
            adapter = ExchangeAdapter("notarealexchange")
            with patch.dict(sys.modules, {"ccxt.pro": MagicMock(spec=[])}):
                with pytest.raises(ValueError, match="Unsupported exchange"):
                    await adapter.connect()

        assert [(r["event"], r["exchange_id"]) for r in logs] == [
            ("unsupported_exchange", "notarealexchange")
        ]

    @pytest.mark.asyncio
    async def test_connect_does_not_mark_connected(self) -> None:
        """connect() only creates the ccxt object; nothing has proved the exchange reachable."""
        alerts: list = []
        adapter = ExchangeAdapter("binance", sandbox=True, health_callback=alerts.append)

        await _connect(adapter)

        assert adapter.status == AdapterStatus.RECONNECTING
        assert alerts == []

    @pytest.mark.asyncio
    async def test_connect_skips_sandbox_when_false(self) -> None:
        import sys

        adapter = ExchangeAdapter("binance", sandbox=False)
        mock_exchange = MagicMock()
        mock_ccxtpro = MagicMock()
        mock_ccxtpro.binance = MagicMock(return_value=mock_exchange)

        with patch.dict(sys.modules, {"ccxt.pro": mock_ccxtpro}):
            await adapter.connect()

        mock_exchange.set_sandbox_mode.assert_not_called()


class TestStop:
    @pytest.mark.asyncio
    async def test_stop_sets_running_false(self) -> None:
        adapter = ExchangeAdapter("binance", sandbox=True)
        adapter._running = True
        adapter._exchange = None
        await adapter.stop()
        assert not adapter._running

    @pytest.mark.asyncio
    async def test_stop_closes_exchange(self) -> None:
        adapter = ExchangeAdapter("binance", sandbox=True)
        mock_exchange = AsyncMock()
        adapter._exchange = mock_exchange
        await adapter.stop()
        mock_exchange.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_stop_handles_exchange_close_error(self) -> None:
        adapter = ExchangeAdapter("binance", sandbox=True)
        mock_exchange = AsyncMock()
        mock_exchange.close.side_effect = RuntimeError("close failed")
        adapter._exchange = mock_exchange
        # Must not raise
        await adapter.stop()

    @pytest.mark.asyncio
    async def test_stop_no_exchange_does_not_raise(self) -> None:
        adapter = ExchangeAdapter("binance", sandbox=True)
        adapter._exchange = None
        await adapter.stop()


class TestRun:
    @pytest.mark.asyncio
    async def test_run_creates_tasks_per_asset(self) -> None:
        adapter = ExchangeAdapter("binance", sandbox=True, assets=["BTC/USDT", "ETH/USDT"])
        adapter._exchange = AsyncMock()

        created_tasks: list[str] = []

        async def cancelled_by_stop(*args: object) -> None:
            await adapter.stop()
            raise asyncio.CancelledError

        import asyncio
        from unittest.mock import patch as _patch

        # Track task names; stop immediately so run() completes
        original_create_task = asyncio.create_task

        def fake_create_task(coro: object, *, name: str | None = None) -> asyncio.Task:  # type: ignore[type-arg]
            if name:
                created_tasks.append(name)
            t = original_create_task(coro, name=name)  # type: ignore[arg-type]
            return t

        with _patch("asyncio.create_task", side_effect=fake_create_task):
            # stop adapter after first iteration to avoid infinite loops
            adapter._running = True
            # Stop the adapter from the first call of every watch method
            adapter._exchange.watch_ticker.side_effect = cancelled_by_stop
            adapter._exchange.watch_order_book.side_effect = cancelled_by_stop
            adapter._exchange.watch_trades.side_effect = cancelled_by_stop
            adapter._exchange.watch_ohlcv.side_effect = cancelled_by_stop
            await adapter.run()

        # 4 streams x 2 assets = 8 tasks
        assert len(created_tasks) == 8
        assert any("watch_ticker:BTC/USDT" in t for t in created_tasks)
        assert any("watch_ohlcv:ETH/USDT" in t for t in created_tasks)

    @pytest.mark.asyncio
    async def test_cancel_run_cancels_watch_tasks(self) -> None:
        adapter = ExchangeAdapter("binance", sandbox=True, assets=["BTC/USDT", "ETH/USDT"])
        never_set = asyncio.Event()
        waiting: list[str] = []

        async def block(asset: str, *args: object) -> None:
            waiting.append(asset)
            await never_set.wait()

        adapter._exchange = MagicMock(
            watch_ticker=block, watch_order_book=block, watch_trades=block, watch_ohlcv=block
        )
        before = asyncio.all_tasks()
        runner = asyncio.create_task(adapter.run())
        for _ in range(5):
            await asyncio.sleep(0)
        watchers = asyncio.all_tasks() - before - {runner}
        assert len(waiting) == len(watchers) == 8

        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)
        alive = [t for t in watchers if not t.done()]
        for task in alive:  # do not leak them into other tests when the assertion fails
            task.cancel()
        await asyncio.gather(*alive, return_exceptions=True)

        assert runner.cancelled()
        assert alive == []

    @pytest.mark.asyncio
    async def test_failed_watch_task_is_logged_without_its_message(self) -> None:
        from ccxt.base.errors import NetworkError

        def failing_health_callback(alert: object) -> None:
            raise RuntimeError("apiKey=topsecret")

        never_set = asyncio.Event()

        async def disconnected(*args: object) -> None:
            raise NetworkError("connection lost")

        async def block(*args: object) -> None:
            await never_set.wait()

        adapter = ExchangeAdapter("binance", sandbox=True, health_callback=failing_health_callback)
        adapter._exchange = MagicMock(
            watch_ticker=disconnected,
            watch_order_book=block,
            watch_trades=block,
            watch_ohlcv=block,
        )
        adapter._logger = MagicMock()
        runner = asyncio.create_task(adapter.run())
        for _ in range(5):
            await asyncio.sleep(0)

        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)

        # Only the task that died is reported; the three cancelled ones are not.
        adapter._logger.error.assert_called_once_with(
            "watch_task_failed", task="watch_ticker:BTC/USDT", error_type="RuntimeError"
        )

    @pytest.mark.asyncio
    async def test_run_raises_when_a_watch_task_crashes(self) -> None:
        """The supervisor can only restart an adapter whose run() raises."""
        adapter = ExchangeAdapter("binance", sandbox=True)
        completed: list[str] = []

        async def crash(asset: str) -> None:
            raise RuntimeError("bug in the watch loop")

        async def finish(asset: str) -> None:
            await asyncio.sleep(0.01)  # still running when the sibling crashes
            completed.append(asset)

        with (
            patch.object(adapter, "_watch_ticker", crash),
            patch.object(adapter, "_watch_order_book", finish),
            patch.object(adapter, "_watch_trades", finish),
            patch.object(adapter, "_watch_ohlcv", finish),
            pytest.raises(RuntimeError, match="bug in the watch loop"),
        ):
            await adapter.run()

        assert completed == ["BTC/USDT"] * 3

    @pytest.mark.asyncio
    async def test_crashed_watch_task_is_logged_while_other_streams_run(self) -> None:
        adapter = ExchangeAdapter("binance", sandbox=True)
        adapter._logger = MagicMock()
        never_set = asyncio.Event()

        async def crash(asset: str) -> None:
            raise RuntimeError("apiKey=topsecret")

        async def block(asset: str) -> None:
            await never_set.wait()

        with (
            patch.object(adapter, "_watch_ticker", crash),
            patch.object(adapter, "_watch_order_book", block),
            patch.object(adapter, "_watch_trades", block),
            patch.object(adapter, "_watch_ohlcv", block),
        ):
            runner = asyncio.create_task(adapter.run())
            for _ in range(5):
                await asyncio.sleep(0)
            logged_while_running = list(adapter._logger.error.call_args_list)
            still_running = not runner.done()
            runner.cancel()
            await asyncio.gather(runner, return_exceptions=True)

        assert still_running
        assert logged_while_running == [
            call("watch_task_failed", task="watch_ticker:BTC/USDT", error_type="RuntimeError")
        ]
        assert adapter._logger.error.call_count == 1  # not reported again when run() ends

    @staticmethod
    def _exchange_failing_on_close() -> MagicMock:
        """Watch calls that stay in flight until close(), which makes them raise."""
        from ccxt.base.errors import NetworkError

        closed = asyncio.Event()

        async def in_flight(*args: object) -> None:
            await closed.wait()
            raise NetworkError("connection closed")

        async def close() -> None:
            closed.set()

        return MagicMock(
            watch_ticker=in_flight,
            watch_order_book=in_flight,
            watch_trades=in_flight,
            watch_ohlcv=in_flight,
            close=close,
        )

    @pytest.mark.asyncio
    async def test_watch_error_after_stop_is_silent(self) -> None:
        alerts: list = []
        adapter = ExchangeAdapter("binance", sandbox=True, health_callback=alerts.append)
        adapter._exchange = self._exchange_failing_on_close()
        adapter.status = AdapterStatus.CONNECTED  # as after a first update
        runner = asyncio.create_task(adapter.run())
        for _ in range(5):
            await asyncio.sleep(0)

        await adapter.stop()
        # Shorter than the first reconnect delay: run() must end without a backoff sleep.
        await asyncio.wait_for(runner, timeout=0.5)

        assert alerts == []
        assert adapter.health.error_count == 0
        assert adapter.status == AdapterStatus.CONNECTED

    @pytest.mark.asyncio
    async def test_watch_errors_reported_again_after_restart(self) -> None:
        alerts: list = []
        adapter = ExchangeAdapter("binance", sandbox=True, health_callback=alerts.append)
        await adapter.stop()  # the supervisor stops an adapter before it runs it again
        adapter._exchange = self._exchange_failing_on_close()
        runner = asyncio.create_task(adapter.run())
        for _ in range(5):
            await asyncio.sleep(0)

        await adapter._exchange.close()  # the connection drops while the adapter runs
        for _ in range(5):
            await asyncio.sleep(0)
        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)

        assert [a.alert_type for a in alerts] == ["ADAPTER_RECONNECTING"]
        assert adapter.health.error_count == 4

    @staticmethod
    def _exchange_on_ccxt_client(calls: list[str]) -> MagicMock:
        """Watch calls that wait on a real ccxt client, whose close() cancels them."""
        from ccxt.async_support.base.ws.client import Client

        client = Client("wss://example.invalid", *[lambda *args: None] * 4)

        def watch(method: str) -> Callable[..., Awaitable[object]]:
            async def fetch(*args: object) -> object:
                calls.append(method)
                return await client.future(method)

            return fetch

        methods = ("watch_ticker", "watch_order_book", "watch_trades", "watch_ohlcv")
        return MagicMock(close=client.close, **{method: watch(method) for method in methods})

    @pytest.mark.asyncio
    async def test_streams_cancelled_by_the_exchange_are_counted_and_retried(self) -> None:
        alerts: list[HealthAlert] = []
        calls: list[str] = []
        adapter = ExchangeAdapter("binance", sandbox=True, health_callback=alerts.append)
        adapter._exchange = self._exchange_on_ccxt_client(calls)
        adapter.status = AdapterStatus.CONNECTED  # as after a first update

        with patch.object(adapter, "_get_reconnect_delay", return_value=0.0):
            runner = asyncio.create_task(adapter.run())
            await asyncio.sleep(0.01)
            await adapter._exchange.close()  # ccxt does this itself, e.g. without a book snapshot
            await asyncio.sleep(0.01)
            still_running = not runner.done()
            runner.cancel()
            await asyncio.gather(runner, return_exceptions=True)

        assert still_running
        assert calls == ["watch_ticker", "watch_order_book", "watch_trades", "watch_ohlcv"] * 2
        assert adapter.health.error_count == 4
        assert adapter.status == AdapterStatus.RECONNECTING
        assert [a.alert_type for a in alerts] == ["ADAPTER_RECONNECTING"]

    @pytest.mark.asyncio
    async def test_streams_cancelled_by_stop_end_silently(self) -> None:
        alerts: list[HealthAlert] = []
        calls: list[str] = []
        adapter = ExchangeAdapter("binance", sandbox=True, health_callback=alerts.append)
        adapter._exchange = self._exchange_on_ccxt_client(calls)
        adapter.status = AdapterStatus.CONNECTED  # as after a first update

        with capture_logs() as logs:
            adapter._logger = structlog.get_logger()
            runner = asyncio.create_task(adapter.run())
            await asyncio.sleep(0.01)
            await adapter.stop()
            await asyncio.wait_for(runner, timeout=0.5)

        assert len(calls) == 4  # nothing is retried
        assert adapter.health.error_count == 0
        assert adapter.status == AdapterStatus.CONNECTED
        assert alerts == []
        assert logs == []


class TestWatchLoops:
    """Test the _watch_* loops for event emission, CancelledError exit, and error handling."""

    def _make_running_adapter(self) -> ExchangeAdapter:
        events: list[MarketEvent] = []
        adapter = ExchangeAdapter(
            "binance",
            sandbox=True,
            assets=["BTC/USDT"],
            timestamp_tolerance=300,
            event_callback=lambda e: events.append(e),
        )
        adapter._running = True
        adapter._captured_events = events  # type: ignore[attr-defined]
        return adapter

    @pytest.mark.asyncio
    async def test_watch_ticker_emits_event_then_stops(self) -> None:
        adapter = self._make_running_adapter()
        ts_ms = int(time.time() * 1000)
        ticker = {"bid": 100.0, "ask": 101.0, "last": 100.5, "quoteVolume": 0, "timestamp": ts_ms}
        call_count = 0

        async def fake_watch_ticker(asset: str) -> dict:  # type: ignore[type-arg]
            nonlocal call_count
            call_count += 1
            adapter._running = False  # stop after first tick
            return ticker

        adapter._exchange = AsyncMock()
        adapter._exchange.watch_ticker = fake_watch_ticker
        await adapter._watch_ticker("BTC/USDT")
        assert len(adapter._captured_events) == 1  # type: ignore[attr-defined]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "method", ["watch_ticker", "watch_order_book", "watch_trades", "watch_ohlcv"]
    )
    async def test_cancelled_watch_task_exits_silently(self, method: str) -> None:
        adapter = self._make_running_adapter()
        never_set = asyncio.Event()

        async def block(*args: object) -> None:
            await never_set.wait()

        adapter._exchange = MagicMock(**{method: block})
        task = asyncio.create_task(getattr(adapter, f"_{method}")("BTC/USDT"))
        await asyncio.sleep(0)
        task.cancel()
        # Must exit cleanly, not propagate
        await asyncio.wait_for(task, timeout=0.5)

        assert adapter.health.error_count == 0

    @pytest.mark.asyncio
    async def test_watch_ticker_exception_calls_handle_error(self) -> None:
        adapter = self._make_running_adapter()
        call_count = 0

        async def fake_watch_ticker(asset: str) -> None:
            nonlocal call_count
            call_count += 1
            adapter._running = False
            raise RuntimeError("boom")

        adapter._exchange = AsyncMock()
        adapter._exchange.watch_ticker = fake_watch_ticker

        with patch("asyncio.sleep", new_callable=AsyncMock):
            await adapter._watch_ticker("BTC/USDT")

        assert adapter._error_count >= 1

    @pytest.mark.asyncio
    async def test_watch_trades_emits_multiple_events(self) -> None:
        adapter = self._make_running_adapter()
        ts_ms = int(time.time() * 1000)
        trades = [
            {"id": "1", "price": 100.0, "amount": 0.1, "side": "buy", "timestamp": ts_ms},
            {"id": "2", "price": 101.0, "amount": 0.2, "side": "sell", "timestamp": ts_ms},
        ]

        async def fake_watch_trades(asset: str) -> list:  # type: ignore[type-arg]
            adapter._running = False
            return trades

        adapter._exchange = AsyncMock()
        adapter._exchange.watch_trades = fake_watch_trades
        await adapter._watch_trades("BTC/USDT")
        assert len(adapter._captured_events) == 2  # type: ignore[attr-defined]

    @pytest.mark.asyncio
    async def test_watch_ohlcv_emits_candle_events(self) -> None:
        adapter = self._make_running_adapter()
        ts_ms = int(time.time() * 1000)
        ohlcv_list = [[ts_ms, 100.0, 110.0, 90.0, 105.0, 500.0]]

        async def fake_watch_ohlcv(asset: str, timeframe: str) -> list:  # type: ignore[type-arg]
            adapter._running = False
            return ohlcv_list

        adapter._exchange = AsyncMock()
        adapter._exchange.watch_ohlcv = fake_watch_ohlcv
        await adapter._watch_ohlcv("BTC/USDT")
        assert len(adapter._captured_events) == 1  # type: ignore[attr-defined]

    @pytest.mark.asyncio
    async def test_watch_ticker_transitions_to_connected_when_reconnecting(self) -> None:
        from nexus_common.schemas.enums import AdapterStatus

        alerts: list = []
        adapter = ExchangeAdapter(
            "binance",
            sandbox=True,
            timestamp_tolerance=300,
            health_callback=lambda a: alerts.append(a),
        )
        adapter._running = True
        adapter.status = AdapterStatus.RECONNECTING
        ts_ms = int(time.time() * 1000)
        ticker = {"bid": 100.0, "ask": 101.0, "last": 100.5, "quoteVolume": 0, "timestamp": ts_ms}

        async def fake_watch_ticker(asset: str) -> dict:  # type: ignore[type-arg]
            adapter._running = False
            return ticker

        adapter._exchange = AsyncMock()
        adapter._exchange.watch_ticker = fake_watch_ticker
        await adapter._watch_ticker("BTC/USDT")
        assert adapter.status == AdapterStatus.CONNECTED
        assert any(a.alert_type == "ADAPTER_RECOVERED" for a in alerts)


class TestNormalizationEdgeCases:
    """Cover exception-path branches (lines 201-204, 229-232, 267-270, 304-307)."""

    def test_normalize_tick_exception_returns_none(self, adapter: ExchangeAdapter) -> None:
        # Pass an object that raises on .get() to trigger the except branch
        class BadTicker:
            def get(self, *args: object, **kwargs: object) -> object:
                raise RuntimeError("unexpected error")

        event = adapter._normalize_tick("BTC/USDT", BadTicker())  # type: ignore[arg-type]
        assert event is None
        assert adapter._malformed_count >= 1

    def test_normalize_order_book_exception_returns_none(self, adapter: ExchangeAdapter) -> None:
        class BadOrderBook:
            def get(self, *args: object, **kwargs: object) -> object:
                raise RuntimeError("unexpected error")

        event = adapter._normalize_order_book("BTC/USDT", BadOrderBook())  # type: ignore[arg-type]
        assert event is None

    def test_normalize_trade_negative_amount_returns_none(self, adapter: ExchangeAdapter) -> None:
        trade = {
            "id": "1",
            "price": 100.0,
            "amount": -1.0,
            "side": "buy",
            "timestamp": int(time.time() * 1000),
        }
        event = adapter._normalize_trade("BTC/USDT", trade)
        assert event is None
        assert adapter._malformed_count >= 1

    def test_normalize_trade_missing_side_returns_none(self, adapter: ExchangeAdapter) -> None:
        trade = {
            "id": "1",
            "price": 100.0,
            "amount": 1.0,
            "side": None,
            "timestamp": int(time.time() * 1000),
        }
        event = adapter._normalize_trade("BTC/USDT", trade)
        assert event is None

    def test_normalize_trade_exception_returns_none(self, adapter: ExchangeAdapter) -> None:
        class BadTrade:
            def get(self, *args: object, **kwargs: object) -> object:
                raise RuntimeError("boom")

        event = adapter._normalize_trade("BTC/USDT", BadTrade())  # type: ignore[arg-type]
        assert event is None

    def test_normalize_candle_zero_open_returns_none(self, adapter: ExchangeAdapter) -> None:
        ts_ms = int(time.time() * 1000)
        event = adapter._normalize_candle("BTC/USDT", [ts_ms, 0, 110.0, 90.0, 105.0, 500.0])
        assert event is None
        assert adapter._malformed_count >= 1

    def test_normalize_candle_none_value_returns_none(self, adapter: ExchangeAdapter) -> None:
        ts_ms = int(time.time() * 1000)
        event = adapter._normalize_candle("BTC/USDT", [ts_ms, None, 110.0, 90.0, 105.0, 500.0])
        assert event is None

    def test_normalize_candle_exception_returns_none(self, adapter: ExchangeAdapter) -> None:
        event = adapter._normalize_candle("BTC/USDT", "not-a-list")  # type: ignore[arg-type]
        assert event is None

    def test_parse_timestamp_overflow_returns_none(self, adapter: ExchangeAdapter) -> None:
        # An absurdly large timestamp triggers OverflowError/OSError
        result = adapter._check_timestamp(9999999999999999)
        assert result == (None, "invalid_timestamp")

    def test_normalize_trade_stale_timestamp_returns_none(self, adapter: ExchangeAdapter) -> None:
        """Covers the ts is None branch inside _normalize_trade (stale timestamp path)."""
        old_ts_ms = int((time.time() - 300) * 1000)
        trade = {
            "id": "1",
            "price": 100.0,
            "amount": 1.0,
            "side": "buy",
            "timestamp": old_ts_ms,
        }
        event = adapter._normalize_trade("BTC/USDT", trade)
        assert event is None
        assert adapter._stale_count == 1
        assert adapter._malformed_count == 0

    def test_normalize_candle_stale_timestamp_returns_none(self, adapter: ExchangeAdapter) -> None:
        """Covers the ts is None branch inside _normalize_candle (stale timestamp path)."""
        old_ts_ms = int((time.time() - 300) * 1000)
        event = adapter._normalize_candle("BTC/USDT", [old_ts_ms, 100.0, 110.0, 90.0, 105.0, 500.0])
        assert event is None
        assert adapter._stale_count == 1
        assert adapter._malformed_count == 0


class TestTransitionNoCallback:
    """Cover branches where health_callback is None."""

    @pytest.mark.asyncio
    async def test_transition_to_reconnecting_no_callback(self) -> None:
        adapter = ExchangeAdapter("binance", sandbox=True, health_callback=None)
        await adapter._transition_to_reconnecting()
        from nexus_common.schemas.enums import AdapterStatus

        assert adapter.status == AdapterStatus.RECONNECTING

    @pytest.mark.asyncio
    async def test_check_and_transition_to_down_no_callback(self) -> None:
        adapter = ExchangeAdapter(
            "binance", sandbox=True, max_reconnect_attempts=1, health_callback=None
        )
        adapter.status = __import__(
            "nexus_common.schemas.enums", fromlist=["AdapterStatus"]
        ).AdapterStatus.RECONNECTING
        await adapter._check_and_transition_to_down(1)
        from nexus_common.schemas.enums import AdapterStatus

        assert adapter.status == AdapterStatus.DOWN

    @pytest.mark.asyncio
    async def test_check_and_transition_to_down_async_callback_awaited(self) -> None:
        """Covers the asyncio.iscoroutine branch in _check_and_transition_to_down."""
        async_cb = AsyncMock()
        adapter = ExchangeAdapter(
            "binance", sandbox=True, max_reconnect_attempts=1, health_callback=async_cb
        )
        from nexus_common.schemas.enums import AdapterStatus

        adapter.status = AdapterStatus.RECONNECTING
        await adapter._check_and_transition_to_down(1)
        async_cb.assert_awaited_once()


def _now_ms() -> int:
    return int(time.time() * 1000)


class TestDropReporting:
    """Dropped events are counted with a reason, logged and reported."""

    def test_malformed_callback_called_with_adapter_id_and_reason(self) -> None:
        calls: list[tuple[str, str]] = []
        a = ExchangeAdapter("binance", malformed_callback=lambda i, r: calls.append((i, r)))

        a._normalize_tick("BTC/USDT", {"bid": None, "ask": None, "last": 1.0})

        assert calls == [("binance:exchange", "invalid_price")]

    def test_callback_exception_does_not_break_adapter(self) -> None:
        def broken(adapter_id: str, reason: str) -> None:
            raise RuntimeError("callback bug")

        a = ExchangeAdapter("binance", malformed_callback=broken)

        with capture_logs() as logs:
            event = a._normalize_trade("BTC/USDT", {"price": None})

        assert event is None
        assert a.health.malformed_count == 1
        assert [e["event"] for e in logs if e["log_level"] == "error"] == [
            "malformed_callback_failed"
        ]

    def test_warning_logged_once_per_minute_per_reason(self) -> None:
        a = ExchangeAdapter("binance")
        clock = "nexus_ingestion.adapters.base.time.monotonic"

        with capture_logs() as logs:
            with patch(clock, return_value=1000.0):
                a.record_malformed("invalid_price")
                a.record_malformed("invalid_price")
                a.record_malformed("empty_book")
            with patch(clock, return_value=1059.0):
                a.record_malformed("invalid_price")
            with patch(clock, return_value=1060.0):
                a.record_malformed("invalid_price")
            with patch(clock, return_value=1061.0):
                a.record_malformed("invalid_price")

        warnings = [
            (e["event"], e["adapter_id"], e["reason"], e["dropped"])
            for e in logs
            if e["log_level"] == "warning"
        ]
        assert warnings == [
            ("event_dropped_malformed", "binance:exchange", "invalid_price", 1),
            ("event_dropped_malformed", "binance:exchange", "empty_book", 1),
            ("event_dropped_malformed", "binance:exchange", "invalid_price", 3),
        ]

    @pytest.mark.parametrize(
        ("ts", "problem"),
        [
            (None, "missing_timestamp"),
            (9999999999999999, "invalid_timestamp"),
            (float("nan"), "invalid_timestamp"),
            (0, "stale_timestamp"),
            (4102444800000, "stale_timestamp"),  # year 2100: too far in the future
        ],
    )
    def test_check_timestamp_reasons(
        self, adapter: ExchangeAdapter, ts: float | None, problem: str
    ) -> None:
        assert adapter._check_timestamp(ts) == (None, problem)

    def test_check_timestamp_accepts_current_time(self, adapter: ExchangeAdapter) -> None:
        ts_ms = int(time.time() * 1000)

        dt, problem = adapter._check_timestamp(ts_ms)

        assert problem is None
        assert dt == datetime.fromtimestamp(ts_ms / 1000, tz=UTC)

    def test_stale_not_counted_as_malformed(self) -> None:
        calls: list[tuple[str, str]] = []
        a = ExchangeAdapter("binance", malformed_callback=lambda i, r: calls.append((i, r)))
        ticker = {"bid": 1.0, "ask": 1.1, "last": 1.0, "timestamp": _now_ms() - 300_000}

        with capture_logs() as logs:
            assert a._normalize_tick("BTC/USDT", ticker) is None

        assert a.health.stale_count == 1
        assert a.health.malformed_count == 0
        assert a.health.malformed_by_reason == {}
        assert calls == []
        assert [(e["event"], e["reason"]) for e in logs if e["log_level"] == "warning"] == [
            ("event_dropped_stale", "stale_timestamp")
        ]

    @pytest.mark.parametrize(
        ("method", "data", "reason"),
        [
            ("_normalize_tick", {"bid": None, "ask": 1.0, "last": 1.0}, "invalid_price"),
            ("_normalize_tick", {"bid": 1.0, "ask": 0, "last": 1.0}, "invalid_price"),
            ("_normalize_order_book", {"bids": [], "asks": []}, "empty_book"),
            ("_normalize_trade", {"price": 1.0, "amount": 1.0, "side": None}, "missing_field"),
            ("_normalize_trade", {"price": 0, "amount": 1.0, "side": "buy"}, "non_positive_value"),
            ("_normalize_trade", {"price": 1.0, "amount": -1, "side": "buy"}, "non_positive_value"),
            ("_normalize_candle", [1, 2, 3], "short_row"),
            ("_normalize_candle", [0, None, 1.0, 1.0, 1.0, 1.0], "non_positive_value"),
            ("_normalize_candle", [0, 1.0, 0, 1.0, 1.0, 1.0], "non_positive_value"),
            ("_normalize_tick", {"bid": 1.0, "ask": 1.1, "last": 1.0}, "missing_timestamp"),
            (
                "_normalize_trade",
                {"price": 1.0, "amount": 1.0, "side": "buy", "timestamp": 9999999999999999},
                "invalid_timestamp",
            ),
            ("_normalize_candle", [None, 1.0, 1.0, 1.0, 1.0, 1.0], "missing_timestamp"),
            ("_normalize_tick", "not-a-dict", "normalize_error"),
            ("_normalize_order_book", "not-a-dict", "normalize_error"),
            ("_normalize_trade", "not-a-dict", "normalize_error"),
            ("_normalize_candle", None, "normalize_error"),
        ],
    )
    def test_malformed_reason_recorded(
        self, adapter: ExchangeAdapter, method: str, data: object, reason: str
    ) -> None:
        with capture_logs() as logs:
            assert getattr(adapter, method)("BTC/USDT", data) is None

        assert adapter.health.malformed_by_reason == {reason: 1}
        assert [e["reason"] for e in logs if e["log_level"] == "warning"] == [reason]

    async def test_invalid_payload_reason_recorded(self, adapter: ExchangeAdapter) -> None:
        with capture_logs() as logs:
            assert await adapter._emit_event(_tick_event(ask=0.5)) is False

        assert adapter.health.malformed_by_reason == {"invalid_payload": 1}
        assert [e["reason"] for e in logs if e["log_level"] == "warning"] == ["invalid_payload"]

    def test_suppressed_drops_flushed_once_interval_ends(self) -> None:
        a = ExchangeAdapter("binance")
        clock = "nexus_ingestion.adapters.base.time.monotonic"

        with capture_logs() as logs:
            with patch(clock, return_value=1000.0):
                for _ in range(5):
                    a.record_malformed("invalid_price")
                    a.record_stale()
            with patch(clock, return_value=1059.0):
                a.flush_drop_logs()
            assert len(logs) == 2  # the first drop of each reason
            with patch(clock, return_value=1060.0):
                a.flush_drop_logs()
                a.flush_drop_logs()
            with patch(clock, return_value=2000.0):
                a.flush_drop_logs()

        assert [(e["log_level"], e["event"], e["reason"], e["dropped"]) for e in logs[2:]] == [
            ("warning", "event_dropped_malformed", "invalid_price", 4),
            ("warning", "event_dropped_stale", "stale_timestamp", 4),
        ]

    @pytest.mark.parametrize("age_s", [300, -300])
    def test_stale_warning_has_age(self, adapter: ExchangeAdapter, age_s: int) -> None:
        ticker = {"bid": 1.0, "ask": 1.1, "last": 1.0, "timestamp": _now_ms() - age_s * 1000}

        with capture_logs() as logs:
            assert adapter._normalize_tick("BTC/USDT", ticker) is None

        assert [e["age_s"] for e in logs] == [pytest.approx(age_s, abs=5)]


_SIGNED_REQUEST_ERROR = "binance GET https://api.example/v3/listenKey?signature=ABC123"


class TestExchangeErrorTextNotLogged:
    """ccxt quotes the signed request URL in the text of its exceptions."""

    @staticmethod
    async def _run_with_failing_ticker(health_callback: Callable[[HealthAlert], object]) -> None:
        never_set = asyncio.Event()

        async def fail(*args: object) -> None:
            raise ccxt.RequestTimeout(_SIGNED_REQUEST_ERROR)

        async def block(*args: object) -> None:
            await never_set.wait()

        adapter = ExchangeAdapter("binance", health_callback=health_callback)
        adapter._exchange = MagicMock(
            watch_ticker=fail, watch_order_book=block, watch_trades=block, watch_ohlcv=block
        )
        runner = asyncio.create_task(adapter.run())
        await asyncio.sleep(0.01)
        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)

    @pytest.mark.asyncio
    async def test_watch_error_names_the_exception_type_not_its_text(self) -> None:
        alerts: list[HealthAlert] = []
        with capture_logs() as logs:
            await self._run_with_failing_ticker(alerts.append)

        (record,) = [r for r in logs if r["event"] == "watch_error"]
        assert record["error_type"] == "RequestTimeout"
        assert (record["method"], record["asset"]) == ("watch_ticker", "BTC/USDT")
        assert "ABC123" not in str(logs)
        assert len(alerts) == 1
        assert "ABC123" not in str(alerts)

    @pytest.mark.asyncio
    async def test_traceback_of_a_failed_alert_does_not_quote_the_exchange_error(self) -> None:
        """HealthPublisher logs a traceback, and that includes the exception being handled."""
        redis = AsyncMock()
        redis.xadd.side_effect = ConnectionError("redis down")
        with capture_logs(processors=[structlog.processors.format_exc_info]) as logs:
            await self._run_with_failing_ticker(HealthPublisher(redis, "health").publish)

        (record,) = [r for r in logs if r["event"] == "health_alert_publish_failed"]
        assert "redis down" in record["exception"]
        assert "ABC123" not in str(logs)

    @pytest.mark.asyncio
    async def test_close_error_names_the_exception_type_not_its_text(self) -> None:
        with capture_logs(processors=[structlog.processors.format_exc_info]) as logs:
            adapter = ExchangeAdapter("binance")
            adapter._exchange = AsyncMock()
            adapter._exchange.close.side_effect = ccxt.NetworkError(_SIGNED_REQUEST_ERROR)
            await adapter.stop()

        (record,) = [r for r in logs if r["event"] == "exchange_close_error"]
        assert record["error_type"] == "NetworkError"
        assert "ABC123" not in str(logs)
