"""Both services together: an RSS document becomes scores on Redis and rows in TimescaleDB.

Everything between the HTTP response and the database is real: the news adapter, both services,
Redis, TimescaleDB and the VADER model.
"""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import AsyncIterator, Iterator
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest
from nexus_common.redis_client import create_redis_client
from nexus_common.schemas.market_event import MarketEvent
from nexus_ingestion.adapters.news_adapter import NewsAdapter
from nexus_ingestion.config import IngestionConfig
from nexus_ingestion.persistence.timescale_writer import TimescaleWriter as IngestionWriter
from nexus_ingestion.publishers.health_publisher import HealthPublisher as IngestionHealthPublisher
from nexus_ingestion.publishers.redis_publisher import RedisPublisher
from nexus_ingestion.service import IngestionService
from nexus_sentiment.config import SentimentConfig
from nexus_sentiment.extraction.asset_extractor import AssetExtractor
from nexus_sentiment.persistence.timescale_writer import TimescaleWriter as SentimentWriter
from nexus_sentiment.processors.vader_processor import VaderProcessor
from nexus_sentiment.publishers.health_publisher import HealthPublisher as SentimentHealthPublisher
from nexus_sentiment.publishers.score_publisher import ScorePublisher
from nexus_sentiment.service import SentimentService

ASSET_DICTIONARY = Path(__file__).parents[2] / "data" / "asset_dictionary.yaml"
BTC_URL = "https://news.example/btc-1"
MACRO_URL = "https://news.example/macro-1"
RSS = f"""<rss version="2.0"><channel><title>t</title>
<item><title>Bitcoin surges to a record high as ETF demand grows</title><link>{BTC_URL}</link>
      <description>&lt;p&gt;Strong inflows lifted BTC.&lt;/p&gt;</description>
      <pubDate>Sat, 19 Dec 2026 09:00:00 GMT</pubDate></item>
<item><title>Central bank keeps rates unchanged</title><link>{MACRO_URL}</link>
      <description>No change.</description><pubDate>Sat, 19 Dec 2026 09:05:00 GMT</pubDate></item>
</channel></rss>""".encode()


@pytest.fixture(autouse=True)
def _isolated_config(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Keep the developer's `config.toml` and `NEXUS_*` variables out of both configs."""
    for key in [k for k in os.environ if k.upper().startswith("NEXUS_")]:
        monkeypatch.delenv(key)
    monkeypatch.chdir(tmp_path)  # no ./config.toml


@pytest.fixture(scope="module")
def redis_url() -> Iterator[str]:
    redis = pytest.importorskip("testcontainers.redis")
    with redis.RedisContainer("redis:7-alpine") as container:
        yield f"redis://localhost:{container.get_exposed_port(6379)}"


async def _row_counts(dsn: str) -> tuple[int, int]:
    conn = await asyncpg.connect(dsn)
    try:
        return (
            await conn.fetchval("SELECT count(*) FROM market_events"),
            await conn.fetchval("SELECT count(*) FROM sentiment_scores"),
        )
    finally:
        await conn.close()


def _rss_session(body: bytes) -> MagicMock:
    """A stand-in for the aiohttp session: every `get()` answers with `body`."""

    async def iter_chunked(_size: int) -> AsyncIterator[bytes]:
        yield body

    response = MagicMock()
    response.status = 200
    response.content_length = len(body)
    response.headers = {"Content-Type": "application/rss+xml"}
    response.content.iter_chunked = iter_chunked
    session = MagicMock()
    session.get.return_value.__aenter__ = AsyncMock(return_value=response)
    session.get.return_value.__aexit__ = AsyncMock(return_value=False)
    session.close = AsyncMock()
    return session


async def test_rss_article_becomes_score_and_rows(redis_url: str, schema_dsn: str) -> None:
    config = SentimentConfig(
        redis_url=redis_url,
        timescaledb_dsn=schema_dsn,
        active_assets=["BTC/USDT"],
        asset_dictionary_path=str(ASSET_DICTIONARY),
    )
    redis = await create_redis_client(
        redis_url,
        encoding_errors="replace",
        max_retries=0,
        socket_timeout=config.redis_socket_timeout,
    )
    processor = VaderProcessor()
    await processor.load()
    health_publisher = SentimentHealthPublisher(redis, config.health_stream)
    sentiment = SentimentService(
        config=config,
        redis=redis,
        processor=processor,
        score_publisher=ScorePublisher(redis, config.output_stream),
        health_publisher=health_publisher,
        timescale_writer=SentimentWriter(schema_dsn, health_callback=health_publisher.publish),
        asset_extractor=AssetExtractor(
            dictionary_path=config.asset_dictionary_path,
            active_assets=set(config.active_assets),
        ),
    )

    ingestion_config = IngestionConfig(redis_url=redis_url, timescaledb_dsn=schema_dsn)
    ingestion = IngestionService(ingestion_config)
    ingestion_redis = await create_redis_client(redis_url)
    ingestion.set_publishers(
        ingestion_redis,
        RedisPublisher(ingestion_redis, ingestion_config.market_events_stream),
        IngestionHealthPublisher(ingestion_redis, ingestion_config.health_events_stream),
        RedisPublisher(ingestion_redis, ingestion_config.news_events_stream),
    )
    ingestion.set_timescale_writer(
        IngestionWriter(schema_dsn, health_callback=ingestion.handle_health_alert)
    )
    adapter = NewsAdapter(
        "test-feed",
        "https://news.example/rss",
        event_callback=ingestion.handle_event,
        health_callback=ingestion.handle_health_alert,
    )
    adapter._session = _rss_session(RSS)

    try:
        try:
            # Sentiment first: it creates the consumer group, which only sees later articles.
            await sentiment.start()
            await ingestion.start()
            await adapter._poll_rss()

            async with asyncio.timeout(10):
                while await redis.xlen(config.output_stream) < 2:
                    await asyncio.sleep(0.05)
                # `stop()` during a running COPY can write its batch twice: let the writers finish.
                while min(await _row_counts(schema_dsn)) < 2:
                    await asyncio.sleep(0.05)
            entries = [fields for _id, fields in await redis.xrange(config.output_stream)]
            pending = await redis.xpending(config.input_stream, config.consumer_group)
        finally:
            await ingestion.stop()  # both stops flush the database writers
            await sentiment.stop()
    finally:
        await redis.aclose()

    assert len(entries) == 2
    scores = {
        event.payload["article_url"]: (fields["asset"], event.payload)
        for fields, event in ((f, MarketEvent.from_redis_fields(f)) for f in entries)
    }
    assert set(scores) == {BTC_URL, MACRO_URL}
    wire_asset, score = scores[BTC_URL]
    assert wire_asset == "BTC/USDT"
    assert score["sentiment_label"] in {"positive", "negative", "neutral"}
    assert -1 <= score["score"] <= 1
    assert score["model_id"].startswith("vader:")
    assert scores[MACRO_URL][0] == ""  # no asset matched
    assert pending["pending"] == 0

    conn = await asyncpg.connect(schema_dsn)
    try:
        events = await conn.fetch("SELECT event_type, payload FROM market_events")
        rows = await conn.fetch("SELECT article_url, asset FROM sentiment_scores")
    finally:
        await conn.close()
    assert [row["event_type"] for row in events] == ["NEWS_ARTICLE", "NEWS_ARTICLE"]
    summaries = {p["url"]: p["body_summary"] for p in (json.loads(r["payload"]) for r in events)}
    assert summaries[BTC_URL] == "Strong inflows lifted BTC."  # markup stripped
    assert sorted((row["article_url"], row["asset"]) for row in rows) == [
        (BTC_URL, "BTC/USDT"),
        (MACRO_URL, None),
    ]
