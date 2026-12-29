"""Property-based schema tests using Hypothesis.

These tests validate MarketEvent + payload types respect constraints:
- Price positivity
- OrderBook ordering
- Semver schema_version
- Credential exclusion in serialized output
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta, timezone

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from nexus_common.schemas.enums import EventType, Severity
from nexus_common.schemas.health_alert import AdapterHealth, HealthAlert
from nexus_common.schemas.market_event import (
    Candle,
    MarketEvent,
    NewsArticle,
    OrderBookUpdate,
    SentimentScore,
    Tick,
    Trade,
)
from pydantic import ValidationError

# --- Strategies ---

positive_float = st.floats(min_value=0.01, max_value=1e9, allow_nan=False, allow_infinity=False)
non_negative_float = st.floats(min_value=0.0, max_value=1e9, allow_nan=False, allow_infinity=False)


@st.composite
def tick_strategy(draw: st.DrawFn) -> Tick:
    bid = draw(positive_float)
    spread = draw(st.floats(min_value=0.0, max_value=100.0, allow_nan=False, allow_infinity=False))
    ask = bid + spread
    last = draw(positive_float)
    volume = draw(non_negative_float)
    return Tick(bid=bid, ask=ask, last=last, volume_24h=volume)


@st.composite
def orderbook_strategy(draw: st.DrawFn) -> OrderBookUpdate:
    n = draw(st.integers(min_value=1, max_value=10))
    bid_prices = sorted(draw(st.lists(positive_float, min_size=n, max_size=n)), reverse=True)
    ask_prices = sorted(draw(st.lists(positive_float, min_size=n, max_size=n)))
    bid_qtys = draw(st.lists(non_negative_float, min_size=n, max_size=n))
    ask_qtys = draw(st.lists(non_negative_float, min_size=n, max_size=n))
    bids = [[p, q] for p, q in zip(bid_prices, bid_qtys, strict=False)]
    asks = [[p, q] for p, q in zip(ask_prices, ask_qtys, strict=False)]
    return OrderBookUpdate(bids=bids, asks=asks, depth=n)


@st.composite
def trade_strategy(draw: st.DrawFn) -> Trade:
    return Trade(
        trade_id=draw(
            st.text(
                min_size=1, max_size=20, alphabet=st.characters(whitelist_categories=("L", "N"))
            )
        ),
        price=draw(positive_float),
        amount=draw(positive_float),
        side=draw(st.sampled_from(["buy", "sell"])),
        taker_or_maker=draw(st.sampled_from(["taker", "maker", None])),
    )


@st.composite
def candle_strategy(draw: st.DrawFn) -> Candle:
    o = draw(positive_float)
    c = draw(positive_float)
    h = max(o, c) + draw(
        st.floats(min_value=0.0, max_value=100.0, allow_nan=False, allow_infinity=False)
    )
    l_ = min(o, c) - draw(
        st.floats(
            min_value=0.0,
            max_value=min(o, c) - 0.01 if min(o, c) > 0.01 else 0.0,
            allow_nan=False,
            allow_infinity=False,
        )
    )
    if l_ <= 0:
        l_ = 0.01
    return Candle(
        open=o,
        high=h,
        low=l_,
        close=c,
        volume=draw(non_negative_float),
        timeframe=draw(st.sampled_from(["1m", "5m", "15m", "1h", "4h", "1d"])),
    )


# --- Property Tests: Tick ---


class TestTickProperties:
    @given(tick_strategy())
    @settings(max_examples=50)
    def test_tick_always_valid(self, tick: Tick) -> None:
        assert tick.bid > 0
        assert tick.ask > 0
        assert tick.ask >= tick.bid
        assert tick.last > 0
        assert tick.volume_24h >= 0

    def test_tick_rejects_negative_bid(self) -> None:
        with pytest.raises(ValueError):
            Tick(bid=-1.0, ask=2.0, last=1.5, volume_24h=0)

    def test_tick_rejects_ask_less_than_bid(self) -> None:
        with pytest.raises(ValueError):
            Tick(bid=100.0, ask=99.0, last=99.5, volume_24h=0)

    def test_tick_rejects_zero_price(self) -> None:
        with pytest.raises(ValueError):
            Tick(bid=0, ask=1.0, last=0.5, volume_24h=0)


# --- Property Tests: OrderBookUpdate ---


class TestOrderBookProperties:
    @given(orderbook_strategy())
    @settings(max_examples=50)
    def test_orderbook_always_valid(self, ob: OrderBookUpdate) -> None:
        bid_prices = [b[0] for b in ob.bids]
        ask_prices = [a[0] for a in ob.asks]
        assert bid_prices == sorted(bid_prices, reverse=True)
        assert ask_prices == sorted(ask_prices)

    def test_orderbook_rejects_unsorted_bids(self) -> None:
        with pytest.raises(ValueError, match="descending"):
            OrderBookUpdate(
                bids=[[100.0, 1.0], [200.0, 1.0]],
                asks=[[300.0, 1.0]],
                depth=2,
            )

    def test_orderbook_rejects_unsorted_asks(self) -> None:
        with pytest.raises(ValueError, match="ascending"):
            OrderBookUpdate(
                bids=[[200.0, 1.0]],
                asks=[[300.0, 1.0], [200.0, 1.0]],
                depth=1,
            )


# --- Property Tests: Trade ---


class TestOrderBookFiniteNumbers:
    @pytest.mark.parametrize(
        "value", [float("nan"), float("inf"), float("-inf")], ids=["nan", "inf", "-inf"]
    )
    @pytest.mark.parametrize("position", [0, 1], ids=["price", "quantity"])
    @pytest.mark.parametrize("side", ["bids", "asks"])
    def test_non_finite_level_rejected(self, side: str, position: int, value: float) -> None:
        level = [1.0, 1.0]
        level[position] = value
        payload: dict[str, object] = {"bids": [], "asks": [], "depth": 1, side: [level]}

        with pytest.raises(ValueError, match="finite number"):
            OrderBookUpdate.model_validate(payload)


_VALID_PAYLOADS: dict[type[Tick | Trade | Candle | SentimentScore], dict[str, object]] = {
    Tick: {"bid": 1.0, "ask": 2.0, "last": 1.0, "volume_24h": 1.0},
    Trade: {"trade_id": "1", "price": 1.0, "amount": 1.0, "side": "buy"},
    Candle: {"open": 2.0, "high": 3.0, "low": 1.0, "close": 2.0, "volume": 1.0, "timeframe": "1m"},
    SentimentScore: {
        "article_url": "https://example.com/a",
        "score": 0.0,
        "confidence": 0.5,
        "sentiment_label": "neutral",
        "model_id": "vader",
    },
}


class TestScalarFiniteNumbers:
    @pytest.mark.parametrize(
        "value", [float("nan"), float("inf"), float("-inf")], ids=["nan", "inf", "-inf"]
    )
    @pytest.mark.parametrize(
        ("model", "field"),
        [
            (Tick, "bid"),
            (Tick, "ask"),
            (Tick, "last"),
            (Tick, "volume_24h"),
            (Trade, "price"),
            (Trade, "amount"),
            (Candle, "open"),
            (Candle, "high"),
            (Candle, "low"),
            (Candle, "close"),
            (Candle, "volume"),
            (SentimentScore, "score"),
            (SentimentScore, "confidence"),
        ],
    )
    def test_non_finite_field_rejected(
        self, model: type[Tick | Trade | Candle | SentimentScore], field: str, value: float
    ) -> None:
        with pytest.raises(ValueError, match="finite number"):
            model.model_validate(_VALID_PAYLOADS[model] | {field: value})


class TestTradeProperties:
    @given(trade_strategy())
    @settings(max_examples=50)
    def test_trade_always_valid(self, trade: Trade) -> None:
        assert trade.price > 0
        assert trade.amount > 0
        assert trade.side in ("buy", "sell")

    def test_trade_rejects_empty_id(self) -> None:
        with pytest.raises(ValueError):
            Trade(trade_id="", price=100.0, amount=1.0, side="buy")


# --- Property Tests: Candle ---


class TestCandleProperties:
    @given(candle_strategy())
    @settings(max_examples=50)
    def test_candle_always_valid(self, candle: Candle) -> None:
        assert candle.high >= candle.open
        assert candle.high >= candle.close
        assert candle.low <= candle.open
        assert candle.low <= candle.close
        assert candle.volume >= 0

    def test_candle_rejects_high_below_open(self) -> None:
        with pytest.raises(ValueError):
            Candle(open=100.0, high=99.0, low=98.0, close=99.5, volume=1.0, timeframe="1m")


# --- Property Tests: MarketEvent ---


class TestMarketEventProperties:
    def test_schema_version_must_be_semver(self) -> None:
        with pytest.raises(ValueError, match="semver"):
            MarketEvent(
                source="test:exchange",
                asset="BTC/USDT",
                timestamp=datetime.now(UTC),
                event_type=EventType.TICK,
                schema_version="not-semver",
                payload={"bid": 1.0, "ask": 2.0, "last": 1.5, "volume_24h": 0},
            )

    def test_valid_semver_accepted(self) -> None:
        event = MarketEvent(
            source="test:exchange",
            asset="BTC/USDT",
            timestamp=datetime.now(UTC),
            event_type=EventType.TICK,
            schema_version="1.0.0",
            payload={"bid": 1.0, "ask": 2.0, "last": 1.5, "volume_24h": 0},
        )
        assert event.schema_version == "1.0.0"

    def test_validated_payload_returns_correct_type(self) -> None:
        event = MarketEvent(
            source="binance:exchange",
            asset="BTC/USDT",
            timestamp=datetime.now(UTC),
            event_type=EventType.TICK,
            schema_version="1.0.0",
            payload={"bid": 100.0, "ask": 101.0, "last": 100.5, "volume_24h": 1000.0},
        )
        tick = event.validated_payload()
        assert isinstance(tick, Tick)

    def test_to_redis_fields_excludes_credentials(self) -> None:
        """No credentials in serialized output."""
        event = MarketEvent(
            source="binance:exchange",
            asset="BTC/USDT",
            timestamp=datetime.now(UTC),
            event_type=EventType.TICK,
            schema_version="1.0.0",
            payload={"bid": 100.0, "ask": 101.0, "last": 100.5, "volume_24h": 1000.0},
        )
        fields = event.to_redis_fields()
        all_values = " ".join(str(v) for v in fields.values())
        # Ensure no API key patterns leak into serialized output
        assert "api_key" not in all_values.lower()
        assert "api_secret" not in all_values.lower()
        assert "password" not in all_values.lower()

    def test_round_trip_redis_serialization(self) -> None:
        original = MarketEvent(
            source="binance:exchange",
            asset="BTC/USDT",
            timestamp=datetime(2026, 3, 22, 14, 30, 0, tzinfo=UTC),
            event_type=EventType.TICK,
            schema_version="1.0.0",
            payload={"bid": 100.0, "ask": 101.0, "last": 100.5, "volume_24h": 1000.0},
        )
        fields = original.to_redis_fields()
        restored = MarketEvent.from_redis_fields(fields)
        assert restored.source == original.source
        assert restored.asset == original.asset
        assert restored.event_type == original.event_type
        assert restored.schema_version == original.schema_version
        assert restored.payload == original.payload


# --- Timestamps are always UTC ---


def _market_event(timestamp: datetime) -> MarketEvent:
    return MarketEvent(
        source="s", asset=None, timestamp=timestamp, event_type=EventType.TICK, payload={}
    )


def _health_alert(timestamp: datetime) -> HealthAlert:
    return HealthAlert(
        alert_type="DATA_GAP",
        adapter_id="a",
        severity=Severity.LOW,
        timestamp=timestamp,
        message="m",
    )


@pytest.mark.parametrize("make", [_market_event, _health_alert], ids=["event", "alert"])
class TestTimestampsAreUtc:
    @pytest.mark.parametrize(("offset_hours", "utc_hour"), [(2, 10), (-5, 17)])
    def test_aware_timestamp_is_converted_to_utc(
        self,
        make: Callable[[datetime], MarketEvent | HealthAlert],
        offset_hours: int,
        utc_hour: int,
    ) -> None:
        local = datetime(2026, 1, 1, 12, 0, tzinfo=timezone(timedelta(hours=offset_hours)))

        result = make(local)

        assert result.timestamp == datetime(2026, 1, 1, utc_hour, 0, tzinfo=UTC)
        assert result.timestamp.isoformat() == f"2026-01-01T{utc_hour}:00:00+00:00"
        assert result.to_redis_fields()["timestamp"] == f"2026-01-01T{utc_hour}:00:00+00:00"

    def test_naive_timestamp_still_taken_as_utc(
        self, make: Callable[[datetime], MarketEvent | HealthAlert]
    ) -> None:
        result = make(datetime(2026, 1, 1, 12, 0))

        assert result.timestamp.isoformat() == "2026-01-01T12:00:00+00:00"


# --- Property Tests: NewsArticle ---


class TestNewsArticleProperties:
    def test_body_summary_max_length(self) -> None:
        with pytest.raises(ValueError):
            NewsArticle(
                headline="Test",
                body_summary="x" * 1001,
                url="https://example.com",
                source_name="test",
                published_at=datetime.now(UTC),
            )

    def test_valid_news_article(self) -> None:
        article = NewsArticle(
            headline="Bitcoin Surges",
            body_summary="Bitcoin prices reached...",
            url="https://example.com/article",
            source_name="coindesk",
            published_at=datetime(2026, 3, 22, 10, 15, 0, tzinfo=UTC),
            related_assets=["BTC/USDT"],
        )
        assert article.headline == "Bitcoin Surges"
        assert article.related_assets == ["BTC/USDT"]

    def test_url_max_length(self) -> None:
        def article(url: str) -> NewsArticle:
            return NewsArticle(
                headline="Test",
                body_summary="",
                url=url,
                source_name="test",
                published_at=datetime.now(UTC),
            )

        longest = "https://example.com/" + "a" * 2028  # 2,048 characters
        assert article(longest).url == longest
        with pytest.raises(ValueError, match="at most 2048 characters"):
            article(longest + "a")

    def test_invalid_url_raises_validation_error(self) -> None:
        """url must start with http:// or https:// — bare strings rejected."""
        with pytest.raises(ValueError):
            NewsArticle(
                headline="Test",
                body_summary="",
                url="not-a-url",
                source_name="test",
                published_at=datetime.now(UTC),
            )

    def test_http_url_accepted(self) -> None:
        article = NewsArticle(
            headline="Test",
            body_summary="",
            url="http://example.com/article",
            source_name="test",
            published_at=datetime.now(UTC),
        )
        assert article.url == "http://example.com/article"

    @pytest.mark.parametrize(
        "url",
        ["https://example.com/a\x00b", "https://example.com/a\nb", "https://example.com/a\x7fb"],
    )
    def test_url_rejects_control_characters(self, url: str) -> None:
        with pytest.raises(ValueError, match="control characters"):
            _article(url)

    @pytest.mark.parametrize(
        "url", ["https://example.com/a b", "https://example.com/a\tb", "https://exa mple.com"]
    )
    def test_url_rejects_whitespace(self, url: str) -> None:
        with pytest.raises(ValueError, match="whitespace"):
            _article(url)

    def test_url_error_message_does_not_embed_raw_control_characters(self) -> None:
        with pytest.raises(ValueError) as exc_info:
            _article("https://example.com/a\nINJECTED log line\x00")
        message = str(exc_info.value).split("[type=")[0]
        assert "\n" not in message.split("Value error,")[1]
        assert "\x00" not in message

    @pytest.mark.parametrize(
        "url",
        [
            "https://example.com/search?q=btc&page=2#top",
            "https://münchen.example/straße/größe",
            "HTTP://EXAMPLE.COM/A",
        ],
    )
    def test_url_accepts_query_fragment_and_unicode_host_path(self, url: str) -> None:
        assert _article(url).url == url


def _article(url: str) -> NewsArticle:
    return NewsArticle(
        headline="Test",
        body_summary="",
        url=url,
        source_name="test",
        published_at=datetime.now(UTC),
    )


class TestAdapterHealth:
    def test_drop_counter_defaults(self) -> None:
        health = AdapterHealth(adapter_id="binance:exchange", adapter_type="exchange")

        assert health.stale_count == 0
        assert health.malformed_by_reason == {}


def _article_published(published_at: datetime | str) -> NewsArticle:
    return NewsArticle(
        headline="h",
        body_summary="",
        url="https://example.com/a",
        source_name="s",
        published_at=published_at,
    )


@pytest.mark.parametrize("value", ["2026-03-22T12:15:00+02:00", "2026-03-22T10:15:00"])
def test_news_article_published_at_is_utc(value: str) -> None:
    published_at = _article_published(value).published_at

    assert published_at.isoformat() == "2026-03-22T10:15:00+00:00"


@pytest.mark.parametrize("value", ["0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00"])
def test_timestamp_outside_the_utc_range_is_a_validation_error(value: str) -> None:
    builders: list[Callable[[], object]] = [
        lambda: _article_published(value),
        lambda: MarketEvent(source="s", timestamp=value, event_type=EventType.TICK, payload={}),
        lambda: HealthAlert(
            alert_type="A", adapter_id="a", severity=Severity.LOW, timestamp=value, message="m"
        ),
    ]
    for build in builders:
        with pytest.raises(ValidationError, match="out of range"):
            build()


def test_schema_version_with_too_many_digits_is_rejected() -> None:
    with pytest.raises(ValidationError, match="semver"):
        MarketEvent(
            source="s",
            timestamp=datetime.now(UTC),
            event_type=EventType.TICK,
            schema_version="9" * 5000 + ".0.0",
            payload={},
        )
