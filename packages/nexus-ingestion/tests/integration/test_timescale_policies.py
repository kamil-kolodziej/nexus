"""Integration tests for `docker/timescaledb/policies.sql` (compression and retention).

Each test runs inside one transaction that is rolled back: the database is shared with tests
that insert old rows, and committed jobs would convert or delete them.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from nexus_common.schemas.enums import EventType
from nexus_common.schemas.market_event import MarketEvent
from nexus_ingestion.persistence.timescale_writer import COLUMNS, event_to_record

POLICIES_SQL = Path(__file__).parents[4] / "docker" / "timescaledb" / "policies.sql"


@pytest.fixture
async def conn(schema_dsn: str) -> AsyncIterator[Any]:
    """Connection with an open transaction; nothing done through it is committed."""
    import asyncpg

    connection = await asyncpg.connect(schema_dsn)
    transaction = connection.transaction()
    await transaction.start()
    try:
        yield connection
    finally:
        await transaction.rollback()
        await connection.close()


def _record(asset: str | None, second: int) -> tuple[Any, ...]:
    event = MarketEvent(
        source="binance:exchange",
        asset=asset,
        timestamp=datetime(2026, 3, 22, 14, 30, second, tzinfo=UTC),
        event_type=EventType.TICK,
        schema_version="1.0.0",
        payload={"n": second},
    )
    return event_to_record(event)


async def _payload_numbers(conn: Any, condition: str, *args: Any) -> list[int]:
    query = f"SELECT payload FROM market_events WHERE {condition} ORDER BY time"
    return [json.loads(row["payload"])["n"] for row in await conn.fetch(query, *args)]


async def _policy_jobs(conn: Any) -> list[tuple[str, str, str]]:
    """(table, job, age) of every policy job on a hypertable."""
    rows = await conn.fetch(
        "SELECT hypertable_name, proc_name, "
        "coalesce(config->>'compress_after', config->>'drop_after') AS age "
        "FROM timescaledb_information.jobs WHERE hypertable_name IS NOT NULL "
        "ORDER BY hypertable_name, proc_name"
    )
    return [(row["hypertable_name"], row["proc_name"], row["age"]) for row in rows]


class TestTimescalePolicies:
    async def test_policies_are_applied_and_idempotent(self, conn: Any) -> None:
        await conn.execute(POLICIES_SQL.read_text())
        await conn.execute(POLICIES_SQL.read_text())

        assert await _policy_jobs(conn) == [
            ("market_events", "policy_compression", "7 days"),
            ("market_events", "policy_retention", "90 days"),
            ("sentiment_scores", "policy_compression", "30 days"),
        ]
        # now() is the start of this transaction, so the delay is exact.
        first_run_in = await conn.fetchval(
            "SELECT next_start - now() FROM timescaledb_information.jobs "
            "WHERE proc_name = 'policy_retention'"
        )
        assert first_run_in == timedelta(days=1)
        settings = await conn.fetch(
            "SELECT hypertable::text, segmentby, orderby "
            "FROM timescaledb_information.hypertable_columnstore_settings ORDER BY 1"
        )
        assert [tuple(row) for row in settings] == [
            ("health_alerts", None, None),  # listed by the view, not configured by the file
            ("market_events", "asset,event_type", '"time" DESC'),
            ("sentiment_scores", "asset", '"time" DESC'),
        ]

    async def test_converted_chunk_keeps_rows_and_accepts_late_ones(self, conn: Any) -> None:
        await conn.execute(POLICIES_SQL.read_text())
        await conn.copy_records_to_table(
            "market_events",
            records=[_record("BTC/USDT", 1), _record(None, 2)],
            columns=list(COLUMNS),
        )
        chunk = await conn.fetchval("SELECT show_chunks('market_events')::text")

        await conn.execute(f"CALL convert_to_columnstore('{chunk}')")

        converted = await conn.fetchval(
            "SELECT is_compressed FROM timescaledb_information.chunks "
            "WHERE hypertable_name = 'market_events'"
        )
        assert converted is True
        assert await _payload_numbers(conn, "asset = $1", "BTC/USDT") == [1]
        assert await _payload_numbers(conn, "asset IS NULL") == [2]

        await conn.copy_records_to_table(
            "market_events",
            records=[_record("BTC/USDT", 3), _record(None, 4)],
            columns=list(COLUMNS),
        )

        assert await conn.fetchval("SELECT count(*) FROM show_chunks('market_events')") == 1
        assert await _payload_numbers(conn, "asset = $1", "BTC/USDT") == [1, 3]
        assert await _payload_numbers(conn, "asset IS NULL") == [2, 4]

    async def test_file_without_retention_line_only_compresses(self, conn: Any) -> None:
        lines = POLICIES_SQL.read_text().splitlines(keepends=True)
        compression_only = "".join(line for line in lines if "add_retention_policy" not in line)

        await conn.execute(compression_only)

        assert await _policy_jobs(conn) == [
            ("market_events", "policy_compression", "7 days"),
            ("sentiment_scores", "policy_compression", "30 days"),
        ]
