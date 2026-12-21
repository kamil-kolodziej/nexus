"""Unit tests for the sentiment TimescaleWriter (what is specific to sentiment_scores)."""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock

from nexus_common.persistence.batch_writer import BatchWriter
from nexus_common.schemas.enums import EventType
from nexus_common.schemas.market_event import MarketEvent, SentimentScore
from nexus_sentiment.persistence.timescale_writer import TimescaleWriter


def _score_event(asset: str = "BTC/USDT", url: str = "https://example.com/a") -> MarketEvent:
    payload = SentimentScore(
        article_url=url,
        asset=asset,
        score=0.5,
        confidence=0.5,
        sentiment_label="positive",
        model_id="vader:3.3.2",
    )
    return MarketEvent(
        source="nexus-sentiment:vader",
        asset=asset,
        timestamp=datetime(2026, 4, 1, 12, 0, 0, tzinfo=UTC),
        event_type=EventType.SENTIMENT_SCORE,
        schema_version="1.0.0",
        payload=payload.model_dump(),
    )


def _invalid_payload_event() -> MarketEvent:
    """A SENTIMENT_SCORE envelope with payload that fails SentimentScore validation."""
    return MarketEvent.model_construct(
        source="nexus-sentiment:vader",
        asset=None,
        timestamp=datetime(2026, 4, 1, 12, 0, 0, tzinfo=UTC),
        event_type=EventType.SENTIMENT_SCORE,
        schema_version="1.0.0",
        payload={"not": "a valid sentiment score"},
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


class TestTimescaleWriter:
    async def test_is_a_batch_writer(self):
        assert issubclass(TimescaleWriter, BatchWriter)

    async def test_writes_records_with_correct_columns(self):
        copy = AsyncMock()
        pool = _make_pool(copy)
        writer = TimescaleWriter(dsn="postgresql://x")
        writer._pool = pool

        ev = _score_event()
        await writer._write_batch([ev])

        copy.assert_awaited_once()
        kwargs = copy.await_args.kwargs
        assert kwargs["columns"] == [
            "time",
            "source",
            "asset",
            "article_url",
            "score",
            "confidence",
            "sentiment_label",
            "model_id",
            "schema_version",
        ]
        (record,) = kwargs["records"]
        assert record[0] == ev.timestamp
        assert record[1] == "nexus-sentiment:vader"
        assert record[2] == "BTC/USDT"
        assert record[3] == "https://example.com/a"
        assert record[4] == 0.5
        assert record[5] == 0.5
        assert record[6] == "positive"
        assert record[7] == "vader:3.3.2"
        assert record[8] == "1.0.0"

    async def test_skips_invalid_payload(self):
        copy = AsyncMock()
        pool = _make_pool(copy)
        writer = TimescaleWriter(dsn="postgresql://x")
        writer._pool = pool

        good = _score_event(asset="BTC/USDT")
        bad = _invalid_payload_event()
        await writer._write_batch([bad, good])

        copy.assert_awaited_once()
        records = copy.await_args.kwargs["records"]
        assert len(records) == 1
        assert records[0][2] == "BTC/USDT"

    async def test_skips_when_all_records_invalid(self):
        copy = AsyncMock()
        pool = _make_pool(copy)
        writer = TimescaleWriter(dsn="postgresql://x")
        writer._pool = pool

        await writer._write_batch([_invalid_payload_event()])

        copy.assert_not_awaited()

    async def test_alert_adapter_id_is_nexus_sentiment(self):
        captured: list = []
        writer = TimescaleWriter(dsn="postgresql://x", health_callback=captured.append)

        await writer._emit_persistence_error(queue_depth=1, error_msg="boom")

        assert captured[0].adapter_id == "nexus-sentiment"

    async def test_task_name(self, monkeypatch):
        pool = _make_pool(AsyncMock())
        monkeypatch.setattr("asyncpg.create_pool", AsyncMock(return_value=pool))
        writer = TimescaleWriter(dsn="postgresql://x", flush_interval=10.0)

        await writer.start()
        try:
            assert writer._task is not None
            assert writer._task.get_name() == "sentiment-timescale-writer"
        finally:
            await writer.stop()

    async def test_constructor_forwards_options(self):
        def callback(_alert) -> None:
            return None

        writer = TimescaleWriter(
            dsn="postgresql://x",
            batch_size=7,
            flush_interval=1.5,
            queue_maxsize=11,
            health_callback=callback,
        )

        assert writer._batch_size == 7
        assert writer._flush_interval == 1.5
        assert writer._queue.maxsize == 11
        assert writer._health_callback is callback
