"""TimescaleDB writer for sentiment scores (table ``sentiment_scores``)."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import structlog
from nexus_common.persistence.batch_writer import BatchWriter
from nexus_common.schemas.health_alert import HealthAlert
from nexus_common.schemas.market_event import MarketEvent, SentimentScore

logger = structlog.get_logger()

COLUMNS: tuple[str, ...] = (
    "time",
    "source",
    "asset",
    "article_url",
    "score",
    "confidence",
    "sentiment_label",
    "model_id",
    "schema_version",
)


def score_to_record(event: MarketEvent) -> tuple[Any, ...] | None:
    """One ``sentiment_scores`` row, or None when the payload is not a valid SentimentScore."""
    try:
        payload = SentimentScore.model_validate(event.payload)
    except Exception:
        logger.warning("timescale_invalid_payload_skipped", event_type=event.event_type)
        return None
    return (
        event.timestamp,
        event.source,
        payload.asset,
        payload.article_url,
        payload.score,
        payload.confidence,
        payload.sentiment_label,
        payload.model_id,
        event.schema_version,
    )


class TimescaleWriter(BatchWriter):
    """Batches sentiment scores into the ``sentiment_scores`` hypertable."""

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
            table="sentiment_scores",
            columns=COLUMNS,
            to_record=score_to_record,
            adapter_id="nexus-sentiment",
            task_name="sentiment-timescale-writer",
            batch_size=batch_size,
            flush_interval=flush_interval,
            queue_maxsize=queue_maxsize,
            health_callback=health_callback,
        )
