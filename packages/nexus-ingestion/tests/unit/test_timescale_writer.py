"""Unit tests for the ingestion TimescaleWriter (what is specific to market_events)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, patch

from nexus_common.persistence.batch_writer import BatchWriter
from nexus_common.schemas.enums import EventType
from nexus_common.schemas.market_event import MarketEvent
from nexus_ingestion.persistence.timescale_writer import TimescaleWriter


def _make_event(asset: str | None = "BTC/USDT") -> MarketEvent:
    return MarketEvent(
        source="test:exchange",
        asset=asset,
        timestamp=datetime(2026, 3, 22, 14, 30, 0, tzinfo=UTC),
        event_type=EventType.TICK,
        schema_version="1.0.0",
        payload={"bid": 100.0, "ask": 101.0, "last": 100.5, "volume_24h": 0},
    )


def _pool_with(copy: AsyncMock) -> MagicMock:
    conn = MagicMock()
    conn.copy_records_to_table = copy
    acquire_cm = MagicMock()
    acquire_cm.__aenter__ = AsyncMock(return_value=conn)
    acquire_cm.__aexit__ = AsyncMock(return_value=False)
    pool = MagicMock()
    pool.acquire = MagicMock(return_value=acquire_cm)
    return pool


def test_is_a_batch_writer() -> None:
    assert issubclass(TimescaleWriter, BatchWriter)


async def test_columns_and_table() -> None:
    copy = AsyncMock()
    writer = TimescaleWriter("postgresql://test")
    writer._pool = _pool_with(copy)

    await writer._write_batch([_make_event()])

    assert copy.await_args.args == ("market_events",)
    assert copy.await_args.kwargs["columns"] == [
        "time",
        "source",
        "asset",
        "event_type",
        "payload",
        "schema_version",
    ]


async def test_record_has_json_payload_string_and_none_asset() -> None:
    copy = AsyncMock()
    writer = TimescaleWriter("postgresql://test")
    writer._pool = _pool_with(copy)

    event = _make_event(asset=None)
    await writer._write_batch([event])

    (record,) = copy.await_args.kwargs["records"]
    assert record[0] == event.timestamp
    assert record[1] == "test:exchange"
    assert record[2] is None
    assert record[3] == "TICK"
    assert isinstance(record[4], str)
    assert json.loads(record[4]) == event.payload
    assert record[5] == "1.0.0"


async def test_alert_adapter_id_is_timescale_writer() -> None:
    alerts: list = []
    writer = TimescaleWriter("postgresql://test", health_callback=alerts.append)

    await writer._emit_persistence_error(1, "boom")

    assert alerts[0].adapter_id == "timescale-writer"


async def test_task_name() -> None:
    writer = TimescaleWriter("postgresql://test", flush_interval=10.0)
    pool = _pool_with(AsyncMock())
    pool.close = AsyncMock()
    with patch("asyncpg.create_pool", AsyncMock(return_value=pool)):
        await writer.start()
    try:
        assert writer._task is not None
        assert writer._task.get_name() == "timescale-writer"
    finally:
        await writer.stop()


def test_constructor_forwards_options() -> None:
    def callback(_alert: object) -> None:
        return None

    writer = TimescaleWriter(
        "postgresql://test",
        batch_size=7,
        flush_interval=1.5,
        queue_maxsize=11,
        health_callback=callback,
    )

    assert writer._batch_size == 7
    assert writer._flush_interval == 1.5
    assert writer._queue.maxsize == 11
    assert writer._health_callback is callback
