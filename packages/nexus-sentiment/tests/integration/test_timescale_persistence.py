"""Integration test for TimescaleDB persistence of sentiment scores."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import asyncpg
from nexus_common.schemas.enums import EventType
from nexus_common.schemas.market_event import MarketEvent
from nexus_sentiment.persistence.timescale_writer import TimescaleWriter


class TestTimescalePersistence:
    """Integration: verify SentimentScore batch write to sentiment_scores table."""

    async def test_batch_write(self, schema_dsn):
        writer = TimescaleWriter(schema_dsn, batch_size=10, flush_interval=1.0)
        await writer.start()

        event = MarketEvent(
            source="nexus-sentiment:vader",
            asset="BTC/USDT",
            timestamp=datetime.now(UTC),
            event_type=EventType.SENTIMENT_SCORE,
            schema_version="1.0.0",
            payload={
                "article_url": "https://example.com/btc",
                "asset": "BTC/USDT",
                "score": 0.75,
                "confidence": 0.85,
                "sentiment_label": "positive",
                "model_id": "vader:3.3.2",
            },
        )
        writer.enqueue(event)
        await asyncio.sleep(2)  # wait for flush
        await writer.stop()

        conn = await asyncpg.connect(schema_dsn)
        rows = await conn.fetch("SELECT * FROM sentiment_scores")
        await conn.close()

        assert len(rows) == 1
        assert rows[0]["asset"] == "BTC/USDT"
        assert rows[0]["score"] == 0.75
        assert rows[0]["model_id"] == "vader:3.3.2"
