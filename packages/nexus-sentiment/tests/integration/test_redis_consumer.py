"""Integration test for Redis Stream consumer/producer round-trip."""

from __future__ import annotations

import asyncio
import threading
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

import pytest

try:
    from testcontainers.community.redis import RedisContainer
except ImportError:
    pytest.skip("testcontainers not installed", allow_module_level=True)

from nexus_common.health_publisher import HealthPublisher
from nexus_common.redis_client import create_redis_client
from nexus_common.schemas.enums import EventType
from nexus_common.schemas.market_event import MarketEvent, NewsArticle, SentimentScore
from nexus_sentiment.config import SentimentConfig
from nexus_sentiment.processors.base import SentimentResult
from nexus_sentiment.processors.vader_processor import VaderProcessor
from nexus_sentiment.publishers.score_publisher import ScorePublisher
from nexus_sentiment.service import SentimentService


@pytest.fixture(scope="module")
def redis_container():
    with RedisContainer("redis:7-alpine") as container:
        yield container


@pytest.fixture
def redis_url(redis_container) -> str:
    return f"redis://localhost:{redis_container.get_exposed_port(6379)}"


@pytest.fixture
async def redis_client(redis_url):
    """A client with the options that main.py uses."""
    client = await create_redis_client(redis_url, encoding_errors="replace", max_retries=0)
    yield client
    await client.aclose()


class TestRedisConsumerRoundTrip:
    """Integration: publish NewsArticle, verify SentimentScore in output stream."""

    async def test_vader_end_to_end(self, redis_client, monkeypatch, tmp_path):
        monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)
        monkeypatch.chdir(tmp_path)
        config = SentimentConfig(
            redis_url="unused",
            active_assets=["BTC/USDT"],
        )

        processor = VaderProcessor()
        await processor.load()

        score_publisher = ScorePublisher(redis_client, config.output_stream, maxlen=1000)
        health_publisher = HealthPublisher(redis_client, config.health_stream, maxlen=100)

        service = SentimentService(
            config=config,
            redis=redis_client,
            processor=processor,
            score_publisher=score_publisher,
            health_publisher=health_publisher,
        )

        # Create consumer group
        try:
            await redis_client.xgroup_create(
                config.input_stream, config.consumer_group, id="$", mkstream=True
            )
        except Exception:
            pass

        # Publish a NewsArticle
        article_event = MarketEvent(
            source="test:news",
            asset=None,
            timestamp=datetime.now(UTC),
            event_type=EventType.NEWS_ARTICLE,
            schema_version="1.0.0",
            payload=NewsArticle(
                headline="Bitcoin surges past $100K on institutional demand",
                body_summary="BTC rallied strongly.",
                url="https://example.com/btc-rally",
                source_name="test",
                published_at=datetime.now(UTC),
                related_assets=["BTC/USDT"],
            ).model_dump(),
        )
        await redis_client.xadd(config.input_stream, article_event.to_redis_fields())

        # Start service, process one message, stop
        await service.start()
        await asyncio.sleep(1)
        await service.stop()

        # Read output stream
        entries = await redis_client.xrange(config.output_stream, "-", "+")
        assert len(entries) >= 1

        _entry_id, fields = entries[0]
        output_event = MarketEvent.from_redis_fields(fields)
        assert output_event.event_type == EventType.SENTIMENT_SCORE
        assert output_event.source == "nexus-sentiment:vader"

        payload = SentimentScore.model_validate(output_event.payload)
        assert payload.asset == "BTC/USDT"
        assert payload.score > 0  # positive news
        assert payload.model_id.startswith("vader:")

        await processor.close()


class _Processor:
    """A processor under the control of the test."""

    model_id = "test:1"

    def __init__(self, on_analyze: Callable[[], None] = lambda: None) -> None:
        self._on_analyze = on_analyze
        self.calls = 0

    def analyze(self, _text: str) -> SentimentResult:
        self.calls += 1
        self._on_analyze()
        return SentimentResult(label="positive", score=0.5, confidence=0.5)

    async def close(self) -> None:
        return None


async def _eventually(condition: Callable[[], Awaitable[bool]], timeout: float = 8.0) -> None:
    async with asyncio.timeout(timeout):
        while not await condition():
            await asyncio.sleep(0.05)


class TestDelivery:
    """An article is delivered completely or stays pending and is scored again."""

    @pytest.fixture
    async def config(self, redis_client, monkeypatch, tmp_path):
        """Settings with streams of their own and an existing consumer group."""
        monkeypatch.delenv("NEXUS_CONFIG_FILE", raising=False)
        monkeypatch.chdir(tmp_path)
        prefix = f"test:{uuid.uuid4().hex}"
        config = SentimentConfig(
            input_stream=f"{prefix}:in",
            output_stream=f"{prefix}:out",
            health_stream=f"{prefix}:health",
            active_assets=["BTC/USDT", "ETH/USDT"],
            block_timeout=200,
            claim_sweep_interval=1,
        )
        await redis_client.xgroup_create(
            config.input_stream, config.consumer_group, id="0", mkstream=True
        )
        return config

    @staticmethod
    def _service(redis, config, processor) -> SentimentService:
        return SentimentService(
            config=config,
            redis=redis,
            processor=processor,
            score_publisher=ScorePublisher(redis, config.output_stream),
            health_publisher=HealthPublisher(redis, config.health_stream),
        )

    @staticmethod
    async def _add_article(redis, config) -> None:
        event = MarketEvent(
            source="test:news",
            timestamp=datetime.now(UTC),
            event_type=EventType.NEWS_ARTICLE,
            payload=NewsArticle(
                headline="Bitcoin and Ethereum rally",
                body_summary="",
                url="https://example.com/rally",
                source_name="test",
                published_at=datetime.now(UTC),
                related_assets=["BTC/USDT", "ETH/USDT"],
            ).model_dump(),
        )
        await redis.xadd(config.input_stream, event.to_redis_fields())

    @staticmethod
    async def _pending(redis, config) -> int:
        summary = await redis.xpending(config.input_stream, config.consumer_group)
        return summary["pending"]

    @staticmethod
    async def _scored_assets(redis, config) -> list[str]:
        return [fields["asset"] for _id, fields in await redis.xrange(config.output_stream)]

    async def _run_until_nothing_is_pending(self, redis, config) -> None:
        """Run a new service instance until every pending message is ACKed."""

        async def nothing_pending() -> bool:
            return await self._pending(redis, config) == 0

        service = self._service(redis, config, _Processor())
        await service.start()
        try:
            await _eventually(nothing_pending)
        finally:
            await service.stop()

    async def test_pending_message_of_dead_consumer_is_scored(self, redis_client, config):
        config.pending_claim_threshold = 1
        await self._add_article(redis_client, config)
        await redis_client.xreadgroup(
            config.consumer_group, "dead-consumer", {config.input_stream: ">"}
        )
        assert await self._pending(redis_client, config) == 1

        await self._run_until_nothing_is_pending(redis_client, config)

        assert await self._scored_assets(redis_client, config) == ["BTC/USDT", "ETH/USDT"]
        assert await redis_client.xlen(config.health_stream) == 0

    async def test_trimmed_pending_news_raises_one_alert(self, redis_client, config):
        config.pending_claim_threshold = 0
        for _ in range(2):
            await self._add_article(redis_client, config)
        [[_stream, entries]] = await redis_client.xreadgroup(
            config.consumer_group, "dead-consumer", {config.input_stream: ">"}
        )
        await redis_client.xtrim(config.input_stream, maxlen=0, approximate=False)

        async def alerted() -> bool:
            return await redis_client.xlen(config.health_stream) > 0

        service = self._service(redis_client, config, _Processor())
        await service.start()
        try:
            await _eventually(alerted)
        finally:
            await service.stop()

        assert await self._pending(redis_client, config) == 0
        [[_id, alert]] = await redis_client.xrange(config.health_stream)
        assert alert["alert_type"] == "PENDING_NEWS_TRIMMED"
        assert alert["message"] == (
            "2 pending news message(s) trimmed from the stream before scoring, "
            f"latest message_id {entries[-1][0]}"
        )

    async def test_stop_during_sweep_costs_no_delivery_of_other_messages(
        self, redis_client, config
    ):
        config.pending_claim_threshold = 0
        config.shutdown_timeout = 0.2
        for _ in range(3):
            await self._add_article(redis_client, config)
        await redis_client.xreadgroup(
            config.consumer_group, "dead-consumer", {config.input_stream: ">"}
        )
        started, release = threading.Event(), threading.Event()

        def hang() -> None:
            started.set()
            release.wait(timeout=30)

        service = self._service(redis_client, config, _Processor(hang))
        await service.start()
        try:
            assert await asyncio.to_thread(started.wait, 5)
            await service.stop()
        finally:
            release.set()

        pending = await redis_client.xpending_range(
            config.input_stream, config.consumer_group, min="-", max="+", count=10
        )
        assert [entry["times_delivered"] for entry in pending] == [2, 1, 1]

    async def test_pending_entry_with_invalid_utf8_does_not_block_the_sweep(
        self, redis_url, redis_client, config
    ):
        config.pending_claim_threshold = 0
        await redis_client.xadd(config.input_stream, {"payload": b"\xff\xfe"})
        await self._add_article(redis_client, config)
        raw = await create_redis_client(redis_url, decode_responses=False)
        await raw.xreadgroup(config.consumer_group, "dead-consumer", {config.input_stream: ">"})
        await raw.aclose()
        assert await self._pending(redis_client, config) == 2

        await self._run_until_nothing_is_pending(redis_client, config)

        assert await self._scored_assets(redis_client, config) == ["BTC/USDT", "ETH/USDT"]

    async def test_fan_out_and_ack_are_atomic(self, redis_client, config):
        started, release = threading.Event(), threading.Event()

        def wait_for_release() -> None:
            started.set()
            release.wait(timeout=10)

        service = self._service(redis_client, config, _Processor(wait_for_release))
        await service.start()
        try:
            await self._add_article(redis_client, config)
            assert await asyncio.to_thread(started.wait, 5)
            await redis_client.config_set("maxmemory-policy", "noeviction")
            await redis_client.config_set("maxmemory", 1)
            release.set()

            async def publish_failed() -> bool:
                return service._errors == 1

            await _eventually(publish_failed)
        finally:
            release.set()
            await redis_client.config_set("maxmemory", 0)
            await service.stop()

        assert await self._scored_assets(redis_client, config) == []
        assert await self._pending(redis_client, config) == 1

        config.pending_claim_threshold = 0
        await self._run_until_nothing_is_pending(redis_client, config)

        assert await self._scored_assets(redis_client, config) == ["BTC/USDT", "ETH/USDT"]

    async def test_dead_letter_after_max_deliveries(self, redis_client, config):
        config.pending_claim_threshold = 0
        config.max_deliveries = 2

        def fail() -> None:
            raise RuntimeError("inference boom")

        processor = _Processor(fail)
        service = self._service(redis_client, config, processor)
        await service.start()
        try:
            # With a threshold of 0 the first sweep could claim the article while it is being
            # scored, which uses up a delivery; add it between two sweeps.
            await asyncio.sleep(0.3)
            await self._add_article(redis_client, config)

            async def dead_lettered() -> bool:
                alerts = await redis_client.xrange(config.health_stream)
                acked = await self._pending(redis_client, config) == 0
                return acked and "DEAD_LETTER_CLAIMED" in [a["alert_type"] for _id, a in alerts]

            await _eventually(dead_lettered)
        finally:
            await service.stop()

        assert processor.calls == 2
        assert await self._scored_assets(redis_client, config) == []

    async def test_restart_during_scoring_scores_the_article(self, redis_client, config):
        config.pending_claim_threshold = 1
        config.shutdown_timeout = 0.2
        started, release = threading.Event(), threading.Event()

        def hang() -> None:
            started.set()
            release.wait(timeout=30)

        first = self._service(redis_client, config, _Processor(hang))
        await first.start()
        await self._add_article(redis_client, config)
        assert await asyncio.to_thread(started.wait, 5)
        await first.stop()
        release.set()  # the abandoned inference ends, its result must not be published
        assert await self._pending(redis_client, config) == 1

        await self._run_until_nothing_is_pending(redis_client, config)

        assert await self._scored_assets(redis_client, config) == ["BTC/USDT", "ETH/USDT"]

    async def test_wrongtype_output_key_stops_start(self, redis_client, config):
        await redis_client.set(config.output_stream, "not a stream")
        service = self._service(redis_client, config, _Processor())

        with pytest.raises(RuntimeError, match="not a stream"):
            await service.start()

        assert service._consumer_task is None
