"""TimescaleDB writer for ingested market events (table ``market_events``)."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from nexus_common.persistence.batch_writer import BatchWriter
from nexus_common.schemas.health_alert import HealthAlert
from nexus_common.schemas.market_event import MarketEvent

COLUMNS: tuple[str, ...] = ("time", "source", "asset", "event_type", "payload", "schema_version")


def event_to_record(event: MarketEvent) -> tuple[Any, ...]:
    """One ``market_events`` row; the payload is stored as a JSON string."""
    return (
        event.timestamp,
        event.source,
        event.asset,
        event.event_type.value,
        json.dumps(event.payload),
        event.schema_version,
    )


class TimescaleWriter(BatchWriter):
    """Batches every event into the ``market_events`` hypertable."""

    def __init__(
        self,
        dsn: str,
        *,
        batch_size: int = 500,
        flush_interval: float = 5.0,
        queue_maxsize: int = 50000,
        health_callback: Callable[[HealthAlert], Any] | None = None,
    ) -> None:
        super().__init__(
            dsn,
            table="market_events",
            columns=COLUMNS,
            to_record=event_to_record,
            adapter_id="timescale-writer",
            task_name="timescale-writer",
            batch_size=batch_size,
            flush_interval=flush_interval,
            queue_maxsize=queue_maxsize,
            health_callback=health_callback,
        )
