"""Integration tests for TimescaleDB persistence.

Tests batch write via writer, verifies record count and field values.
"""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime

import pytest
from nexus_common.schemas.enums import EventType
from nexus_common.schemas.market_event import MarketEvent
from nexus_ingestion.persistence.timescale_writer import TimescaleWriter


def _make_event(n: int = 0) -> MarketEvent:
    return MarketEvent(
        source="binance:exchange",
        asset="BTC/USDT",
        timestamp=datetime(2026, 3, 22, 14, 30, n % 60, tzinfo=UTC),
        event_type=EventType.TICK,
        schema_version="1.0.0",
        payload={"bid": 100.0 + n, "ask": 101.0 + n, "last": 100.5 + n, "volume_24h": float(n)},
    )


async def test_init_sql_creates_only_the_expected_tables(schema_dsn: str) -> None:
    import asyncpg

    conn = await asyncpg.connect(schema_dsn)
    try:
        # TimescaleDB keeps its own tables in other schemas
        rows = await conn.fetch("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
    finally:
        await conn.close()

    assert {row["tablename"] for row in rows} == {"market_events", "sentiment_scores"}


class TestTimescaleDBPersistence:
    @pytest.mark.asyncio
    async def test_batch_write_persists_records(self, schema_dsn: str) -> None:
        writer = TimescaleWriter(schema_dsn, batch_size=10, flush_interval=1.0)
        await writer.start()

        for i in range(5):
            writer.enqueue(_make_event(i))

        # Wait for flush
        await asyncio.sleep(2.0)
        await writer.stop()

        # Verify records
        import asyncpg

        conn = await asyncpg.connect(schema_dsn)
        try:
            count = await conn.fetchval("SELECT COUNT(*) FROM market_events")
            assert count == 5

            rows = await conn.fetch("SELECT * FROM market_events ORDER BY time")
            assert len(rows) == 5
            assert rows[0]["source"] == "binance:exchange"
            assert rows[0]["asset"] == "BTC/USDT"
            assert rows[0]["event_type"] == "TICK"

            payload = json.loads(rows[0]["payload"])
            assert "bid" in payload
        finally:
            await conn.close()

    @pytest.mark.asyncio
    async def test_large_batch_triggers_flush(self, schema_dsn: str) -> None:
        import asyncpg

        writer = TimescaleWriter(schema_dsn, batch_size=5, flush_interval=60.0)
        conn = await asyncpg.connect(schema_dsn)
        try:
            await writer.start()
            try:
                # Enqueue exactly batch_size events — should trigger flush
                for i in range(5):
                    writer.enqueue(_make_event(i + 10))

                # Query while the writer is running: stop() would flush the rows itself, and
                # the 60 s interval is too long to be the trigger.
                query = (
                    "SELECT COUNT(*) FROM market_events WHERE (payload->>'volume_24h')::float >= 10"
                )
                loop = asyncio.get_running_loop()
                deadline = loop.time() + 5.0
                while (count := await conn.fetchval(query)) < 5 and loop.time() < deadline:
                    await asyncio.sleep(0.05)
                assert count == 5
            finally:
                await writer.stop()
        finally:
            await conn.close()
