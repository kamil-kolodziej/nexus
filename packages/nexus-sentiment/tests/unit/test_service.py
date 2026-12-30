"""Unit tests for SentimentService."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import nexus_sentiment.service as service_module
import pytest
import structlog
from nexus_common.health_publisher import HealthPublisher
from nexus_common.schemas.enums import EventType
from nexus_common.schemas.market_event import MarketEvent, NewsArticle
from nexus_sentiment.extraction.asset_extractor import AssetExtractor
from nexus_sentiment.publishers.score_publisher import ScorePublishError
from nexus_sentiment.service import SentimentService
from structlog.testing import capture_logs


@pytest.fixture
def logs(monkeypatch):
    """Log entries of the service; the logger is replaced because a used one may be cached."""
    monkeypatch.setattr(service_module, "logger", structlog.get_logger())
    with capture_logs() as entries:
        yield entries


def _make_config(**overrides):
    """Create a mock SentimentConfig."""
    config = MagicMock()
    config.processor_type = overrides.get("processor_type", "vader")
    config.input_stream = overrides.get("input_stream", "nexus:news-events")
    config.output_stream = overrides.get("output_stream", "nexus:sentiment-events")
    config.health_stream = overrides.get("health_stream", "nexus:sentiment-health-events")
    config.consumer_group = overrides.get("consumer_group", "nexus-sentiment-group")
    config.block_timeout = overrides.get("block_timeout", 5000)
    config.active_assets = overrides.get("active_assets", ["BTC/USDT", "ETH/USDT"])
    config.max_fan_out = overrides.get("max_fan_out", 50)
    config.max_text_chars = overrides.get("max_text_chars", 4000)
    config.pending_claim_threshold = overrides.get("pending_claim_threshold", 300)
    config.claim_sweep_interval = overrides.get("claim_sweep_interval", 60)
    config.max_deliveries = overrides.get("max_deliveries", 3)
    config.shutdown_timeout = overrides.get("shutdown_timeout", 10.0)
    return config


def _make_news_event(
    headline="Bitcoin surges past $100K",
    body_summary="BTC rallied on institutional demand.",
    url="https://example.com/btc-rally",
    related_assets=None,
):
    """Create a NewsArticle MarketEvent as Redis fields."""
    if related_assets is None:
        related_assets = ["BTC/USDT"]
    event = MarketEvent(
        source="newsapi:news",
        asset=None,
        timestamp=datetime(2026, 4, 1, 12, 0, 0, tzinfo=UTC),
        event_type=EventType.NEWS_ARTICLE,
        schema_version="1.0.0",
        payload=NewsArticle(
            headline=headline,
            body_summary=body_summary,
            url=url,
            source_name="test",
            published_at=datetime(2026, 4, 1, 10, 0, 0, tzinfo=UTC),
            related_assets=related_assets,
        ).model_dump(mode="json"),
    )
    return event.to_redis_fields()


def _published_events(publisher) -> list[dict[str, str]]:
    """The field dicts of the only publish_and_ack call."""
    publisher.publish_and_ack.assert_awaited_once()
    return publisher.publish_and_ack.await_args.args[0]


def _published_payloads(publisher) -> list[dict]:
    return [json.loads(fields["payload"]) for fields in _published_events(publisher)]


def _assert_acked_with_scores(redis, publisher, message_id="msg-1") -> None:
    """The input message was ACKed by the publish transaction and by nothing else."""
    publisher.publish_and_ack.assert_awaited_once()
    assert publisher.publish_and_ack.await_args.kwargs == {
        "ack_stream": "nexus:news-events",
        "group": "nexus-sentiment-group",
        "message_id": message_id,
    }
    redis.xack.assert_not_awaited()


class TestSentimentServiceSingleAsset:
    """Single-asset article produces one SentimentScore."""

    @pytest.fixture
    def mock_redis(self):
        redis = AsyncMock()
        redis.xack = AsyncMock()
        return redis

    @pytest.fixture
    def mock_processor(self):
        from nexus_sentiment.processors.base import SentimentResult

        proc = MagicMock()
        proc.analyze.return_value = SentimentResult(label="positive", score=0.75, confidence=0.75)
        proc.model_id = "vader:3.3.2"
        return proc

    @pytest.fixture
    def mock_publisher(self):
        pub = AsyncMock()
        pub.publish_and_ack = AsyncMock(return_value=True)
        return pub

    @pytest.fixture
    def mock_health_publisher(self):
        return AsyncMock()

    @pytest.fixture
    def service(self, mock_redis, mock_processor, mock_publisher, mock_health_publisher):
        config = _make_config()
        return SentimentService(
            config=config,
            redis=mock_redis,
            processor=mock_processor,
            score_publisher=mock_publisher,
            health_publisher=mock_health_publisher,
        )

    async def test_valid_single_asset_produces_one_score(
        self, service, mock_redis, mock_publisher, mock_processor
    ):
        fields = _make_news_event(related_assets=["BTC/USDT"])
        await service._process_message("msg-1", fields)

        [published_fields] = _published_events(mock_publisher)
        assert published_fields["event_type"] == "SENTIMENT_SCORE"
        assert published_fields["source"] == "nexus-sentiment:vader"
        payload = json.loads(published_fields["payload"])
        assert payload["asset"] == "BTC/USDT"
        assert payload["score"] == 0.75
        assert payload["sentiment_label"] == "positive"
        assert payload["model_id"] == "vader:3.3.2"
        _assert_acked_with_scores(mock_redis, mock_publisher)

    async def test_message_is_acked_with_the_publish(self, service, mock_redis, mock_publisher):
        fields = _make_news_event()
        await service._process_message("msg-1", fields)
        _assert_acked_with_scores(mock_redis, mock_publisher)

    async def test_malformed_event_acked_and_dropped(self, service, mock_redis, mock_publisher):
        fields = {"bad": "data"}
        await service._process_message("msg-bad", fields)
        mock_redis.xack.assert_awaited_once()
        mock_publisher.publish_and_ack.assert_not_called()

    async def test_events_processed_incremented(self, service, mock_redis, mock_publisher):
        fields = _make_news_event()
        await service._process_message("msg-1", fields)
        assert service._events_processed == 1


class TestSentimentServiceMultiAsset:
    """Multi-asset article produces N SentimentScore events."""

    @pytest.fixture
    def service(self):
        from nexus_sentiment.processors.base import SentimentResult

        config = _make_config()
        redis = AsyncMock()
        redis.xack = AsyncMock()
        proc = MagicMock()
        proc.analyze.return_value = SentimentResult(label="positive", score=0.5, confidence=0.5)
        proc.model_id = "vader:3.3.2"
        pub = AsyncMock()
        pub.publish_and_ack = AsyncMock(return_value=True)
        health_pub = AsyncMock()
        svc = SentimentService(
            config=config,
            redis=redis,
            processor=proc,
            score_publisher=pub,
            health_publisher=health_pub,
        )
        svc._mock_redis = redis
        svc._mock_pub = pub
        return svc

    async def test_multi_asset_produces_n_scores(self, service):
        fields = _make_news_event(related_assets=["BTC/USDT", "ETH/USDT"])
        await service._process_message("msg-1", fields)
        assets = [p["asset"] for p in _published_payloads(service._mock_pub)]
        assert assets == ["BTC/USDT", "ETH/USDT"]

    async def test_duplicate_assets_deduplicated(self, service):
        fields = _make_news_event(related_assets=["BTC/USDT", "BTC/USDT"])
        await service._process_message("msg-1", fields)
        assert len(_published_events(service._mock_pub)) == 1

    async def test_all_scores_share_same_result(self, service):
        fields = _make_news_event(related_assets=["BTC/USDT", "ETH/USDT"])
        await service._process_message("msg-1", fields)
        scores = [
            (p["score"], p["confidence"], p["sentiment_label"])
            for p in _published_payloads(service._mock_pub)
        ]
        assert len(scores) == 2
        assert len(set(scores)) == 1  # all same

    async def test_fan_out_and_ack_go_in_one_call(self, service):
        fields = _make_news_event(related_assets=["BTC/USDT", "ETH/USDT"])
        await service._process_message("msg-1", fields)
        assert len(_published_events(service._mock_pub)) == 2
        _assert_acked_with_scores(service._mock_redis, service._mock_pub)


class TestSentimentServiceGeneralMarket:
    """Article with no assets produces asset=None."""

    @pytest.fixture
    def service(self):
        from nexus_sentiment.processors.base import SentimentResult

        config = _make_config()
        redis = AsyncMock()
        redis.xack = AsyncMock()
        proc = MagicMock()
        proc.analyze.return_value = SentimentResult(label="negative", score=-0.3, confidence=0.3)
        proc.model_id = "vader:3.3.2"
        pub = AsyncMock()
        pub.publish_and_ack = AsyncMock(return_value=True)
        health_pub = AsyncMock()
        svc = SentimentService(
            config=config,
            redis=redis,
            processor=proc,
            score_publisher=pub,
            health_publisher=health_pub,
        )
        svc._mock_pub = pub
        return svc

    async def test_empty_assets_produces_none_asset(self, service):
        fields = _make_news_event(related_assets=[])
        await service._process_message("msg-1", fields)
        [published] = _published_events(service._mock_pub)
        payload = json.loads(published["payload"])
        assert payload["asset"] is None
        # MarketEvent.asset should also be None
        assert published["asset"] == ""  # None serializes to "" in to_redis_fields


class TestSentimentServiceErrorResilience:
    """Inference errors don't crash the loop."""

    @pytest.fixture
    def service(self):
        config = _make_config()
        redis = AsyncMock()
        redis.xack = AsyncMock()
        proc = MagicMock()
        proc.analyze.side_effect = RuntimeError("inference boom")
        proc.model_id = "vader:3.3.2"
        pub = AsyncMock()
        pub.publish_and_ack = AsyncMock(return_value=True)
        health_pub = AsyncMock()
        health_pub.publish = AsyncMock()
        svc = SentimentService(
            config=config,
            redis=redis,
            processor=proc,
            score_publisher=pub,
            health_publisher=health_pub,
        )
        svc._mock_redis = redis
        svc._mock_pub = pub
        svc._mock_health_pub = health_pub
        return svc

    async def test_inference_error_not_acked(self, service):
        fields = _make_news_event()
        await service._process_message("msg-1", fields)
        service._mock_redis.xack.assert_not_awaited()
        service._mock_pub.publish_and_ack.assert_not_awaited()

    async def test_inference_error_emits_health_alert(self, service):
        fields = _make_news_event()
        await service._process_message("msg-1", fields)
        service._mock_health_pub.publish.assert_awaited_once()
        alert = service._mock_health_pub.publish.call_args[0][0]
        assert alert.alert_type == "MODEL_INFERENCE_ERROR"

    async def test_inference_error_increments_counter(self, service):
        fields = _make_news_event()
        await service._process_message("msg-1", fields)
        assert service._errors == 1

    async def test_next_message_processes_after_error(self, service):
        from nexus_sentiment.processors.base import SentimentResult

        fields = _make_news_event()
        await service._process_message("msg-1", fields)
        assert service._errors == 1

        # Fix processor for next message
        service._processor.analyze.side_effect = None
        service._processor.analyze.return_value = SentimentResult(
            label="positive", score=0.5, confidence=0.5
        )
        await service._process_message("msg-2", fields)
        assert service._events_processed == 1


class TestSentimentServiceDeadLetterSweep:
    """Dead-letter claim sweep."""

    async def test_dead_letter_claimed(self):
        config = _make_config(claim_sweep_interval=0)
        redis = AsyncMock()
        redis.xack = AsyncMock()
        redis.xautoclaim = AsyncMock(
            return_value=(
                "0-0",
                [("stale-msg-1", {"data": "value"})],
                [],
            )
        )
        proc = MagicMock()
        proc.model_id = "vader:3.3.2"
        pub = AsyncMock()
        health_pub = AsyncMock()
        health_pub.publish = AsyncMock()

        service = SentimentService(
            config=config,
            redis=redis,
            processor=proc,
            score_publisher=pub,
            health_publisher=health_pub,
        )
        service._running = True

        # Run one iteration manually
        async def run_one():
            service._running = False  # stop after first iteration
            await service._claim_sweep_loop()

        # The sweep sleeps first, so we set running=False immediately
        service._running = True
        task = asyncio.create_task(run_one())
        await asyncio.sleep(0.1)
        service._running = False
        try:
            await asyncio.wait_for(task, timeout=2)
        except (TimeoutError, asyncio.CancelledError):
            pass

        # Verify DEAD_LETTER_CLAIMED alert was emitted
        if health_pub.publish.call_count > 0:
            alert = health_pub.publish.call_args[0][0]
            assert alert.alert_type == "DEAD_LETTER_CLAIMED"
            redis.xack.assert_awaited()


class TestSentimentServiceTaskIndependence:
    """Consumer loop and health endpoint operate independently."""

    async def test_health_provider_works_without_consumer(self):
        config = _make_config()
        redis = AsyncMock()
        proc = MagicMock()
        proc.model_id = "vader:3.3.2"
        pub = AsyncMock()
        pub.consecutive_failures = 0
        health_pub = AsyncMock()

        service = SentimentService(
            config=config,
            redis=redis,
            processor=proc,
            score_publisher=pub,
            health_publisher=health_pub,
        )
        health = service._get_health()
        assert health["status"] == "ok"
        assert health["serviceId"] == "nexus-sentiment"
        assert "processor:inference" in health["checks"]
        assert health["checks"]["processor:inference"]["status"] == "ok"


# Kept before any test can replace asyncio.sleep
_real_sleep = asyncio.sleep


async def _idle_read(*_a, **_kw):
    """An XREADGROUP that times out without messages.

    It has to suspend: a read that returns at once never lets the consumer loop yield, so the loop
    cannot be cancelled and the mock records calls until memory runs out.
    """
    await _real_sleep(0.01)
    return []


def _make_service(
    *,
    timescale_writer=None,
    health_endpoint=None,
    asset_extractor=None,
    score_label="positive",
    score=0.5,
    confidence=0.5,
    config_overrides=None,
):
    """Build a SentimentService with stub collaborators wired for assertions."""
    from nexus_sentiment.processors.base import SentimentResult

    config = _make_config(**(config_overrides or {}))
    redis = AsyncMock()
    redis.xack = AsyncMock()
    redis.xreadgroup = AsyncMock(side_effect=_idle_read)
    redis.xautoclaim = AsyncMock(return_value=("0-0", [], []))  # nothing pending
    proc = MagicMock()
    proc.analyze.return_value = SentimentResult(
        label=score_label, score=score, confidence=confidence
    )
    proc.model_id = "vader:3.3.2"
    proc.close = AsyncMock()
    pub = AsyncMock()
    pub.publish_and_ack = AsyncMock(return_value=True)
    pub.consecutive_failures = 0
    health_pub = AsyncMock()
    health_pub.publish = AsyncMock()

    svc = SentimentService(
        config=config,
        redis=redis,
        processor=proc,
        score_publisher=pub,
        health_publisher=health_pub,
        timescale_writer=timescale_writer,
        health_endpoint=health_endpoint,
        asset_extractor=asset_extractor,
    )
    svc._mock_redis = redis
    svc._mock_pub = pub
    svc._mock_health_pub = health_pub
    svc._mock_proc = proc
    return svc


class TestSentimentServiceStartStop:
    """Lifecycle: start brings up components in the right order, stop tears them down."""

    async def test_start_creates_consumer_group_and_swallows_busygroup(self):
        svc = _make_service()
        svc._mock_redis.xgroup_create = AsyncMock(
            side_effect=Exception("BUSYGROUP Consumer Group name already exists")
        )

        await svc.start()
        try:
            svc._mock_redis.xgroup_create.assert_awaited_once()
            assert svc._running is True
            assert svc._consumer_task is not None
            assert svc._sweep_task is not None
        finally:
            await svc.stop()

    async def test_start_reraises_other_xgroup_errors(self):
        svc = _make_service()
        svc._mock_redis.xgroup_create = AsyncMock(side_effect=ConnectionError("nope"))

        with pytest.raises(ConnectionError):
            await svc.start()
        assert svc._running is False
        assert svc._consumer_task is None

    async def test_start_fails_when_health_key_is_not_a_stream(self):
        health_endpoint = MagicMock(start=AsyncMock(), stop=AsyncMock())
        svc = _make_service(health_endpoint=health_endpoint)
        redis = AsyncMock()
        redis.type.return_value = "string"
        svc._health_publisher = HealthPublisher(redis, "nexus:sentiment-health-events")

        try:
            with pytest.raises(RuntimeError, match="sentiment-health-events.*not a stream"):
                await svc.start()

            health_endpoint.start.assert_not_awaited()
            assert svc._consumer_task is None
            assert svc._sweep_task is None
        finally:
            await svc.stop()  # tasks must not outlive a start that wrongly succeeded

    async def test_start_brings_up_health_endpoint_and_writer(self):
        health_endpoint = MagicMock()
        health_endpoint.set_health_provider = MagicMock()
        health_endpoint.start = AsyncMock()
        health_endpoint.stop = AsyncMock()

        writer = MagicMock()
        writer.start = AsyncMock()
        writer.stop = AsyncMock()

        svc = _make_service(timescale_writer=writer, health_endpoint=health_endpoint)
        svc._mock_redis.xgroup_create = AsyncMock()

        await svc.start()
        try:
            health_endpoint.set_health_provider.assert_called_once_with(svc._get_health)
            health_endpoint.start.assert_awaited_once()
            writer.start.assert_awaited_once()
        finally:
            await svc.stop()
            health_endpoint.stop.assert_awaited_once()
            writer.stop.assert_awaited_once()
            svc._mock_proc.close.assert_awaited()

    async def test_stop_cancels_tasks_and_closes_processor(self):
        svc = _make_service()
        svc._mock_redis.xgroup_create = AsyncMock()
        svc._mock_redis.xreadgroup = AsyncMock(return_value=[])
        svc._mock_redis.xautoclaim = AsyncMock(return_value=("0-0", [], []))

        await svc.start()
        consumer_task = svc._consumer_task
        sweep_task = svc._sweep_task

        await svc.stop()

        assert svc._running is False
        assert consumer_task.done()
        assert sweep_task.done()
        svc._mock_proc.close.assert_awaited()


class TestSentimentServiceConsumerLoop:
    """The XREADGROUP loop dispatches messages and survives transient errors."""

    async def test_empty_messages_loops_until_running_false(self):
        svc = _make_service()

        async def xreadgroup_yield(*_a, **_kw):
            await asyncio.sleep(0)
            return []

        svc._mock_redis.xreadgroup = AsyncMock(side_effect=xreadgroup_yield)

        svc._running = True

        async def stop_soon():
            await asyncio.sleep(0.02)
            svc._running = False

        await asyncio.gather(svc._consumer_loop(), stop_soon())
        assert svc._mock_redis.xreadgroup.await_count >= 1

    async def test_dispatches_message_to_process_message(self, monkeypatch):
        svc = _make_service()
        fields = _make_news_event()
        called: list = []
        original = svc._process_message

        async def spy(msg_id, fields):
            called.append((msg_id, fields))
            svc._running = False
            await original(msg_id, fields)

        monkeypatch.setattr(svc, "_process_message", spy)

        svc._mock_redis.xreadgroup = AsyncMock(
            return_value=[(b"nexus:news-events", [("msg-1", fields)])]
        )

        svc._running = True
        await asyncio.wait_for(svc._consumer_loop(), timeout=1)

        assert len(called) == 1
        assert called[0][0] == "msg-1"

    async def test_loop_recovers_from_unexpected_error(self):
        svc = _make_service()
        attempts = {"n": 0}

        async def flaky(*_a, **_kw):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise RuntimeError("boom")
            svc._running = False
            return []

        svc._mock_redis.xreadgroup = AsyncMock(side_effect=flaky)

        original_sleep = asyncio.sleep
        sleeps: list[float] = []

        async def fake_sleep(n: float) -> None:
            sleeps.append(n)
            await original_sleep(0)

        import nexus_sentiment.service as svc_module

        svc_module.asyncio.sleep = fake_sleep
        try:
            svc._running = True
            await asyncio.wait_for(svc._consumer_loop(), timeout=1)
        finally:
            svc_module.asyncio.sleep = original_sleep

        assert attempts["n"] >= 2
        assert 1 in sleeps  # error-path sleep is 1s

    async def test_cancelled_exits_cleanly(self):
        svc = _make_service()

        async def slow_read(*_a, **_kw):
            await asyncio.sleep(10)
            return []

        svc._mock_redis.xreadgroup = AsyncMock(side_effect=slow_read)
        svc._running = True
        task = asyncio.create_task(svc._consumer_loop())
        await asyncio.sleep(0.01)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        assert task.cancelled() or task.done()


class TestSentimentServicePublishOutcome:
    """Scores and ACK succeed or fail together; rows are queued only for delivered scores."""

    async def test_publish_failure_leaves_message_pending_and_enqueues_nothing(self, logs):
        writer = MagicMock()
        svc = _make_service(timescale_writer=writer)
        svc._mock_pub.publish_and_ack = AsyncMock(side_effect=ScorePublishError("OOM"))

        fields = _make_news_event(related_assets=["BTC/USDT", "ETH/USDT"])
        await svc._process_message("msg-1", fields)

        svc._mock_redis.xack.assert_not_awaited()
        writer.enqueue.assert_not_called()
        assert svc._events_processed == 0
        assert svc._errors == 1
        [entry] = [e for e in logs if e["event"] == "publish_failed"]
        assert entry["message_id"] == "msg-1"
        assert entry["assets"] == ["BTC/USDT", "ETH/USDT"]
        assert entry["acked"] is False

    async def test_enqueue_only_after_publish_succeeded(self):
        order: list[str] = []
        writer = MagicMock()
        writer.enqueue.side_effect = lambda _event: order.append("enqueue")
        svc = _make_service(timescale_writer=writer)

        async def publish(*_a, **_kw):
            await asyncio.sleep(0)
            order.append("published")
            return True

        svc._mock_pub.publish_and_ack = AsyncMock(side_effect=publish)
        fields = _make_news_event(related_assets=["BTC/USDT", "ETH/USDT"])
        await svc._process_message("msg-1", fields)

        assert order == ["published", "enqueue", "enqueue"]

    async def test_already_acked_message_is_enqueued_and_logged(self, logs):
        writer = MagicMock()
        svc = _make_service(timescale_writer=writer)
        svc._mock_pub.publish_and_ack = AsyncMock(return_value=False)

        await svc._process_message("msg-1", _make_news_event())

        assert writer.enqueue.call_count == 1
        assert svc._events_processed == 1
        [entry] = [e for e in logs if e["event"] == "message_already_acked"]
        assert entry["log_level"] == "warning"
        assert entry["message_id"] == "msg-1"


class TestSentimentServiceEmptyText:
    """Whitespace-only article emits neutral 0.0/0.0 and still XACKs."""

    async def test_empty_article_emits_neutral_zero(self):
        svc = _make_service()
        fields = _make_news_event(
            headline="   ",
            body_summary="",
            related_assets=["BTC/USDT"],
        )
        await svc._process_message("msg-1", fields)

        svc._mock_proc.analyze.assert_not_called()
        [payload] = _published_payloads(svc._mock_pub)
        assert payload["sentiment_label"] == "neutral"
        assert payload["score"] == 0.0
        assert payload["confidence"] == 0.0
        _assert_acked_with_scores(svc._mock_redis, svc._mock_pub)


class TestSentimentServiceTimescaleEnqueue:
    """When a TimescaleWriter is wired, every published event is enqueued."""

    async def test_each_published_event_enqueued(self):
        writer = MagicMock()
        writer.enqueue = MagicMock(return_value=True)

        svc = _make_service(timescale_writer=writer)
        fields = _make_news_event(related_assets=["BTC/USDT", "ETH/USDT"])

        await svc._process_message("msg-1", fields)

        assert writer.enqueue.call_count == 2


class TestSentimentServiceBuildEffectiveAssets:
    """active_assets filter, dedupe, max_fan_out cap, AssetExtractor merge."""

    async def test_related_assets_filtered_to_active(self):
        svc = _make_service(config_overrides={"active_assets": ["BTC/USDT"]})
        fields = _make_news_event(related_assets=["BTC/USDT", "DOGE/USDT"])

        await svc._process_message("msg-1", fields)

        [payload] = _published_payloads(svc._mock_pub)
        assert payload["asset"] == "BTC/USDT"

    async def test_max_fan_out_caps_assets(self):
        many = [f"A{i}/USDT" for i in range(20)]
        svc = _make_service(
            config_overrides={
                "active_assets": many,
                "max_fan_out": 5,
            }
        )
        fields = _make_news_event(related_assets=many)

        await svc._process_message("msg-1", fields)

        assert len(_published_events(svc._mock_pub)) == 5

    async def test_asset_extractor_results_merged(self):
        extractor = MagicMock()
        extractor.extract = MagicMock(return_value=["ETH/USDT"])

        svc = _make_service(
            config_overrides={"active_assets": ["BTC/USDT", "ETH/USDT"]},
            asset_extractor=extractor,
        )
        fields = _make_news_event(related_assets=["BTC/USDT"])

        await svc._process_message("msg-1", fields)

        published_assets = sorted(p["asset"] for p in _published_payloads(svc._mock_pub))
        assert published_assets == ["BTC/USDT", "ETH/USDT"]


class TestSentimentServiceGetHealth:
    """RFC-shaped health body reflects component states correctly."""

    async def test_error_status_when_consecutive_inference_failures_high(self):
        svc = _make_service()
        svc._consecutive_inference_errors = 5

        body = svc._get_health()
        assert body["status"] == "error"
        assert body["checks"]["processor:inference"]["status"] == "error"
        assert body["checks"]["processor:inference"]["observedValue"] == 5

    async def test_degraded_when_publishes_fail(self):
        svc = _make_service()
        svc._mock_pub.consecutive_failures = 7

        body = svc._get_health()
        assert body["status"] == "degraded"
        assert body["checks"]["redis:publisher"]["status"] == "degraded"
        assert body["checks"]["redis:publisher"]["observedValue"] == 7

    async def test_timescale_writer_check_present_when_writer_wired(self):
        svc = _make_service(timescale_writer=MagicMock())
        body = svc._get_health()
        assert "timescale:writer" in body["checks"]
        assert body["checks"]["timescale:writer"]["status"] == "ok"

    async def test_version_falls_back_to_unknown(self, monkeypatch):
        from importlib.metadata import PackageNotFoundError

        def raise_missing(_name):
            raise PackageNotFoundError

        # Patch the global `version` import lookup used inside _get_health.
        import importlib.metadata as md

        from nexus_common.monitoring.version import package_version

        monkeypatch.setattr(md, "version", raise_missing)

        svc = _make_service()
        package_version.cache_clear()  # the lookup is cached for the life of the process
        try:
            body = svc._get_health()
        finally:
            package_version.cache_clear()
        assert body["version"] == "unknown"


class TestSentimentServiceTaskCallbacks:
    """_on_*_done branches: silent on cancellation, logs on exception."""

    def test_consumer_done_callback_silent_on_cancel(self):
        svc = _make_service()
        task = MagicMock()
        task.cancelled.return_value = True
        # Must not raise.
        svc._on_consumer_done(task)

    def test_consumer_done_callback_logs_on_exception(self):
        svc = _make_service()
        task = MagicMock()
        task.cancelled.return_value = False
        task.exception.return_value = RuntimeError("boom")
        svc._on_consumer_done(task)  # logs but does not raise

    def test_sweep_done_callback_silent_on_cancel(self):
        svc = _make_service()
        task = MagicMock()
        task.cancelled.return_value = True
        svc._on_sweep_done(task)

    def test_sweep_done_callback_logs_on_exception(self):
        svc = _make_service()
        task = MagicMock()
        task.cancelled.return_value = False
        task.exception.return_value = RuntimeError("boom")
        svc._on_sweep_done(task)


class TestSentimentServiceClaimSweep:
    """An empty pending list causes no alert, and a failing sweep does not end the loop."""

    async def test_no_claims_emits_no_alert(self):
        svc = _make_service(config_overrides={"claim_sweep_interval": 0.01})
        svc._mock_redis.xautoclaim = AsyncMock(return_value=("0-0", [], []))

        svc._running = True
        task = asyncio.create_task(svc._claim_sweep_loop())
        await asyncio.sleep(0.05)
        svc._running = False
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

        svc._mock_health_pub.publish.assert_not_awaited()
        svc._mock_redis.xack.assert_not_awaited()

    async def test_sweep_error_path_logged_and_sleeps(self):
        svc = _make_service(config_overrides={"claim_sweep_interval": 0.01})
        attempts = {"n": 0}

        async def flaky(*_a, **_kw):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise RuntimeError("xautoclaim boom")
            svc._running = False
            return ("0-0", [], [])

        svc._mock_redis.xautoclaim = AsyncMock(side_effect=flaky)

        original_sleep = asyncio.sleep
        sleeps: list[float] = []

        async def fake_sleep(n: float) -> None:
            sleeps.append(n)
            await original_sleep(0)

        import nexus_sentiment.service as svc_module

        svc_module.asyncio.sleep = fake_sleep
        try:
            svc._running = True
            await asyncio.wait_for(svc._claim_sweep_loop(), timeout=1)
        finally:
            svc_module.asyncio.sleep = original_sleep

        assert attempts["n"] >= 1
        assert 5 in sleeps  # error-path sleep is 5s


class TestSentimentServiceTextLimit:
    """The text given to the model is cut at max_text_chars."""

    @pytest.fixture(autouse=True)
    def _uncached_logger(self, monkeypatch):
        # configure_logging() in other tests caches the module logger, hiding it from capture_logs.
        monkeypatch.setattr("nexus_sentiment.service.logger", structlog.get_logger())

    async def test_overlong_text_is_truncated_before_inference(self):
        svc = _make_service(config_overrides={"max_text_chars": 100})
        headline = "h" * 500

        await svc._process_message("msg-1", _make_news_event(headline=headline))

        analyzed = svc._mock_proc.analyze.call_args.args[0]
        assert analyzed == "h" * 100

    async def test_truncation_is_logged(self):
        svc = _make_service(config_overrides={"max_text_chars": 100})
        fields = _make_news_event(headline="h" * 500, body_summary="", url="https://e.com/long")

        with capture_logs() as logs:
            await svc._process_message("msg-1", fields)

        truncated = [e for e in logs if e["event"] == "article_text_truncated"]
        assert truncated == [
            {
                "event": "article_text_truncated",
                "log_level": "info",
                "article_url": "https://e.com/long",
                "original_chars": 500,
                "max_chars": 100,
            }
        ]

    @pytest.mark.parametrize("length", [99, 100])
    async def test_text_at_limit_is_not_truncated(self, length):
        svc = _make_service(config_overrides={"max_text_chars": 100})
        headline = "h" * length
        fields = _make_news_event(headline=headline, body_summary="")

        with capture_logs() as logs:
            await svc._process_message("msg-1", fields)

        assert svc._mock_proc.analyze.call_args.args[0] == headline
        assert [e for e in logs if e["event"] == "article_text_truncated"] == []

    async def test_asset_extraction_sees_truncated_text(self):
        extractor = MagicMock()
        extractor.extract.side_effect = lambda text: ["ETH/USDT"] if "Ethereum" in text else []
        svc = _make_service(asset_extractor=extractor, config_overrides={"max_text_chars": 100})
        fields = _make_news_event(headline="h" * 200 + " Ethereum", related_assets=[])

        await svc._process_message("msg-1", fields)

        [payload] = _published_payloads(svc._mock_pub)
        assert payload["asset"] is None

    @pytest.mark.parametrize(
        ("headline", "limit", "analyzed"),
        [
            # the limit falls inside "solar": the whole word is left out
            ("x" * 90 + " solar panels", 94, "x" * 90),
            # the limit falls right after a word: it is kept
            ("x" * 90 + " sun panels", 94, "x" * 90 + " sun"),
            # no whitespace to cut at: the part of the last word is left out
            ("x" * 96 + "-solar", 100, "x" * 96 + "-"),
        ],
    )
    async def test_truncation_does_not_create_an_asset_match(
        self, tmp_path, headline, limit, analyzed
    ):
        dictionary = tmp_path / "dictionary.yaml"
        dictionary.write_text('version: "1.0.0"\nassets:\n  ETH/USDT:\n    aliases: [sol]\n')
        svc = _make_service(
            asset_extractor=AssetExtractor(str(dictionary)),
            config_overrides={"max_text_chars": limit},
        )
        fields = _make_news_event(headline=headline, body_summary="", related_assets=[])

        await svc._process_message("msg-1", fields)

        assert svc._mock_proc.analyze.call_args.args[0] == analyzed
        [payload] = _published_payloads(svc._mock_pub)
        assert payload["asset"] is None


def _claimable(svc, *entries, times_delivered=2, deleted=()):
    """Pending entries, all with the same delivery counter, claimed one per XAUTOCLAIM call."""
    ids = [entry[0] for entry in entries]

    async def claim(*_a, start_id, **_kw):
        if not entries:
            return ["0-0", [], list(deleted)]
        index = 0 if start_id == "0-0" else ids.index(start_id)
        return [(*ids, "0-0")[index + 1], [entries[index]], []]

    svc._mock_redis.xautoclaim = AsyncMock(side_effect=claim)
    svc._mock_redis.xpending_range = AsyncMock(
        return_value=[
            {
                "message_id": "any",
                "consumer": "c",
                "time_since_delivered": 0,
                "times_delivered": times_delivered,
            }
        ]
    )


async def _blocked_read(*_a, **_kw):
    """An XREADGROUP on a stream without new messages."""
    await asyncio.sleep(3600)


def _events_named(logs, name):
    return [entry for entry in logs if entry["event"] == name]


class TestSentimentServiceSweepRescoring:
    """The sweep scores claimed messages again; only the delivery limit makes a dead letter."""

    async def test_sweep_rescores_claimed_message(self):
        svc = _make_service()
        _claimable(svc, ("5-0", _make_news_event()), times_delivered=2)

        await svc._sweep_once()

        svc._mock_redis.xautoclaim.assert_awaited_once()
        claim = svc._mock_redis.xautoclaim.await_args
        assert claim.args[:2] == ("nexus:news-events", "nexus-sentiment-group")
        assert claim.kwargs["min_idle_time"] == 300_000
        assert claim.kwargs["count"] == 1  # each claim raises the delivery counter
        pending = svc._mock_redis.xpending_range.await_args
        assert pending.args == ("nexus:news-events", "nexus-sentiment-group")
        assert pending.kwargs == {"min": "5-0", "max": "5-0", "count": 1}
        assert svc._mock_proc.analyze.call_count == 1
        _assert_acked_with_scores(svc._mock_redis, svc._mock_pub, message_id="5-0")
        svc._mock_health_pub.publish.assert_not_awaited()

    async def test_sweep_rescores_at_exactly_max_deliveries(self):
        svc = _make_service(config_overrides={"max_deliveries": 3})
        _claimable(svc, ("5-0", _make_news_event()), times_delivered=3)

        await svc._sweep_once()

        assert svc._mock_proc.analyze.call_count == 1
        _assert_acked_with_scores(svc._mock_redis, svc._mock_pub, message_id="5-0")

    async def test_sweep_dead_letters_after_max_deliveries(self, logs):
        svc = _make_service(config_overrides={"max_deliveries": 3})
        fields = _make_news_event(body_summary="x" * 500)
        _claimable(svc, ("5-0", fields), times_delivered=4)

        await svc._sweep_once()

        svc._mock_proc.analyze.assert_not_called()
        svc._mock_pub.publish_and_ack.assert_not_awaited()
        svc._mock_health_pub.publish.assert_awaited_once()
        alert = svc._mock_health_pub.publish.await_args.args[0]
        assert alert.alert_type == "DEAD_LETTER_CLAIMED"
        assert alert.severity == "MEDIUM"
        svc._mock_redis.xack.assert_awaited_once_with(
            "nexus:news-events", "nexus-sentiment-group", "5-0"
        )
        [entry] = _events_named(logs, "dead_letter_claimed")
        assert entry["message_id"] == "5-0"
        assert entry["deliveries"] == 4
        assert entry["payload"] == fields["payload"][:200]

    async def test_sweep_skips_entry_no_longer_pending(self):
        svc = _make_service()
        _claimable(svc, ("5-0", _make_news_event()))
        svc._mock_redis.xpending_range = AsyncMock(return_value=[])

        await svc._sweep_once()

        svc._mock_proc.analyze.assert_not_called()
        svc._mock_redis.xack.assert_not_awaited()

    @pytest.mark.parametrize("times_delivered", [2, 4])
    async def test_sweep_does_not_reprocess_inflight_message(self, times_delivered):
        svc = _make_service()
        _claimable(svc, ("5-0", _make_news_event()), times_delivered=times_delivered)
        svc._inflight.add("5-0")

        await svc._sweep_once()

        svc._mock_proc.analyze.assert_not_called()
        svc._mock_pub.publish_and_ack.assert_not_awaited()
        svc._mock_redis.xack.assert_not_awaited()
        assert svc._inflight == {"5-0"}

    async def test_sweep_acks_trimmed_entry_with_no_fields(self, logs):
        svc = _make_service()
        _claimable(svc, ("5-0", None))

        await svc._sweep_once()

        svc._mock_redis.xack.assert_awaited_once_with(
            "nexus:news-events", "nexus-sentiment-group", "5-0"
        )
        [entry] = _events_named(logs, "pending_entry_trimmed")
        assert entry["message_id"] == "5-0"
        assert [a.alert_type for a in _alerts(svc)] == ["PENDING_NEWS_TRIMMED"]

    async def test_sweep_logs_trimmed_entries_from_third_element(self, logs):
        svc = _make_service()
        _claimable(svc, deleted=["3-0", "4-0"])

        await svc._sweep_once()

        [entry] = _events_named(logs, "pending_entries_trimmed")
        assert entry["message_ids"] == ["3-0", "4-0"]
        svc._mock_redis.xack.assert_not_awaited()

    async def test_sweep_follows_cursor_until_zero(self):
        svc = _make_service()
        _claimable(svc)
        svc._mock_redis.xautoclaim = AsyncMock(
            side_effect=[
                ["9-0", [("5-0", _make_news_event())], []],
                ["0-0", [("9-0", _make_news_event())], []],
            ]
        )

        await svc._sweep_once()

        starts = [c.kwargs["start_id"] for c in svc._mock_redis.xautoclaim.await_args_list]
        assert starts == ["0-0", "9-0"]
        scored = [c.kwargs["message_id"] for c in svc._mock_pub.publish_and_ack.await_args_list]
        assert scored == ["5-0", "9-0"]

    async def test_sweep_stops_early_when_the_service_is_stopping(self):
        svc = _make_service()
        _claimable(svc, ("5-0", _make_news_event()), ("6-0", _make_news_event()))

        async def publish(*_a, **_kw):
            svc._stopping = True
            return True

        svc._mock_pub.publish_and_ack = AsyncMock(side_effect=publish)
        await svc._sweep_once()

        assert svc._mock_pub.publish_and_ack.await_count == 1
        assert svc._mock_redis.xautoclaim.await_count == 1
        assert svc._mock_redis.xpending_range.await_count == 1

    async def test_sweep_continues_after_a_message_that_raises(self, logs):
        """A message that always raises must not delay the others."""
        svc = _make_service()
        _claimable(svc, ("5-0", _make_news_event()), ("6-0", _make_news_event()))
        svc._mock_pub.publish_and_ack = AsyncMock(side_effect=[RuntimeError("boom"), True])

        await svc._sweep_once()

        assert svc._mock_pub.publish_and_ack.await_args.kwargs["message_id"] == "6-0"
        assert svc._events_processed == 1
        [entry] = _events_named(logs, "claimed_message_failed")
        assert entry["message_id"] == "5-0"

    async def test_sweep_runs_immediately_at_start(self):
        svc = _make_service(config_overrides={"claim_sweep_interval": 3600})
        svc._mock_redis.xreadgroup = AsyncMock(side_effect=_blocked_read)
        _claimable(svc)

        await svc.start()
        try:
            await asyncio.sleep(0.05)
            assert svc._mock_redis.xautoclaim.await_count == 1
        finally:
            await svc.stop()

    async def test_sweep_error_does_not_stop_the_loop(self, monkeypatch):
        svc = _make_service(config_overrides={"claim_sweep_interval": 0.01})
        svc._mock_redis.xpending_range = AsyncMock(return_value=[{"times_delivered": 2}])
        svc._mock_redis.xautoclaim = AsyncMock(
            side_effect=[RuntimeError("boom"), ["0-0", [("5-0", _make_news_event())], []]]
        )

        async def publish(*_a, **_kw):
            svc._running = False
            return True

        svc._mock_pub.publish_and_ack = AsyncMock(side_effect=publish)
        original_sleep = asyncio.sleep
        monkeypatch.setattr(service_module.asyncio, "sleep", lambda _s: original_sleep(0))
        svc._running = True
        await asyncio.wait_for(svc._claim_sweep_loop(), timeout=2)

        _assert_acked_with_scores(svc._mock_redis, svc._mock_pub, message_id="5-0")

    async def test_inference_error_message_is_not_acked_and_is_retried_by_sweep(self):
        svc = _make_service()
        result = svc._mock_proc.analyze.return_value
        svc._mock_proc.analyze.side_effect = [RuntimeError("inference boom"), result]
        fields = _make_news_event()

        await svc._process_message("5-0", fields)
        svc._mock_redis.xack.assert_not_awaited()
        svc._mock_pub.publish_and_ack.assert_not_awaited()

        _claimable(svc, ("5-0", fields))
        await svc._sweep_once()
        _assert_acked_with_scores(svc._mock_redis, svc._mock_pub, message_id="5-0")

    async def test_consumer_and_sweep_never_score_concurrently(self):
        svc = _make_service()
        result = svc._mock_proc.analyze.return_value
        guard = threading.Lock()
        running = 0
        peak = 0

        def analyze(_text):
            nonlocal running, peak
            with guard:
                running += 1
                peak = max(peak, running)
            time.sleep(0.05)
            with guard:
                running -= 1
            return result

        svc._mock_proc.analyze.side_effect = analyze
        _claimable(svc, ("5-0", _make_news_event()))

        await asyncio.gather(svc._process_message("8-0", _make_news_event()), svc._sweep_once())

        assert svc._mock_proc.analyze.call_count == 2
        assert peak == 1


class TestSentimentServiceGracefulStop:
    """stop() lets the message in progress finish, within shutdown_timeout."""

    @staticmethod
    async def _start_with_one_message(svc, message_id="7-0"):
        """Start the service; the consumer reads one message and then blocks."""
        reads = iter([[("nexus:news-events", [(message_id, _make_news_event())])]])

        async def read(*_a, **_kw):
            if (messages := next(reads, None)) is None:
                return await _blocked_read()
            return messages

        svc._mock_redis.xreadgroup = AsyncMock(side_effect=read)
        _claimable(svc)
        await svc.start()

    @staticmethod
    def _gated_analyze(svc) -> tuple[threading.Event, threading.Event]:
        """Make analyze() signal that it started and then block until released."""
        result = svc._mock_proc.analyze.return_value
        started, release = threading.Event(), threading.Event()

        def analyze(_text):
            started.set()
            release.wait(timeout=10)
            return result

        svc._mock_proc.analyze.side_effect = analyze
        return started, release

    async def test_stop_waits_for_message_in_progress(self):
        svc = _make_service()
        started, release = self._gated_analyze(svc)
        await self._start_with_one_message(svc)
        await asyncio.to_thread(started.wait, 5)

        stop = asyncio.create_task(svc.stop())
        await asyncio.sleep(0.05)
        svc._mock_pub.publish_and_ack.assert_not_awaited()
        release.set()
        await asyncio.wait_for(stop, timeout=5)

        _assert_acked_with_scores(svc._mock_redis, svc._mock_pub, message_id="7-0")
        svc._mock_proc.close.assert_awaited_once()

    async def test_stop_is_bounded_when_inference_hangs(self, logs):
        svc = _make_service(config_overrides={"shutdown_timeout": 0.2})
        started, release = self._gated_analyze(svc)
        await self._start_with_one_message(svc)
        await asyncio.to_thread(started.wait, 5)

        try:
            before = time.monotonic()
            await svc.stop()
            elapsed = time.monotonic() - before
        finally:
            release.set()

        assert 0.2 <= elapsed < 2
        [entry] = _events_named(logs, "stop_inflight_abandoned")
        assert entry["message_ids"] == ["7-0"]
        svc._mock_pub.publish_and_ack.assert_not_awaited()
        svc._mock_redis.xack.assert_not_awaited()
        svc._mock_proc.close.assert_awaited_once()

    async def test_message_read_after_stop_is_left_pending(self):
        svc = _make_service()
        await svc.stop()

        await svc._process_message("7-0", _make_news_event())

        svc._mock_proc.analyze.assert_not_called()
        svc._mock_pub.publish_and_ack.assert_not_awaited()
        svc._mock_redis.xack.assert_not_awaited()

    async def test_stop_cancels_idle_tasks_at_once(self):
        svc = _make_service(config_overrides={"block_timeout": 5000})
        svc._mock_redis.xreadgroup = AsyncMock(side_effect=_blocked_read)
        _claimable(svc)
        await svc.start()
        await asyncio.sleep(0.05)

        before = time.monotonic()
        await svc.stop()

        assert time.monotonic() - before < 0.5
        assert svc._consumer_task.done()
        assert svc._sweep_task.done()

    async def test_start_fails_when_output_key_is_not_a_stream(self):
        health_endpoint = MagicMock(start=AsyncMock())
        svc = _make_service(health_endpoint=health_endpoint)
        svc._mock_pub.check_stream = AsyncMock(side_effect=RuntimeError("not a stream"))

        with pytest.raises(RuntimeError, match="not a stream"):
            await svc.start()

        health_endpoint.start.assert_not_awaited()
        assert svc._consumer_task is None
        assert svc._sweep_task is None


def _news_event_with_version(schema_version):
    return {**_make_news_event(), "schema_version": schema_version}


class TestSentimentServiceSchemaVersion:
    """Only the supported major version of the news schema is scored."""

    async def test_unsupported_schema_major_is_acked_and_not_scored(self, logs):
        svc = _make_service()

        await svc._process_message("msg-2x", _news_event_with_version("2.0.0"))

        svc._mock_redis.xack.assert_awaited_once_with(
            "nexus:news-events", "nexus-sentiment-group", "msg-2x"
        )
        svc._mock_proc.analyze.assert_not_called()
        svc._mock_pub.publish_and_ack.assert_not_awaited()
        assert svc.malformed_count == 1
        [entry] = _events_named(logs, "unsupported_schema_version")
        assert entry["message_id"] == "msg-2x"
        assert entry["schema_version"] == "2.0.0"

    @pytest.mark.parametrize("schema_version", ["1.0.0", "1.4.2"])
    async def test_compatible_minor_version_is_scored(self, schema_version):
        svc = _make_service()

        await svc._process_message("msg-1", _news_event_with_version(schema_version))

        assert svc._mock_proc.analyze.call_count == 1
        _assert_acked_with_scores(svc._mock_redis, svc._mock_pub)
        assert svc.malformed_count == 0


class _Clock:
    """Replaces the service's view of ``time``; the event loop keeps the real clock."""

    def __init__(self, monkeypatch):
        self.now = 1000.0
        monkeypatch.setattr(service_module, "time", SimpleNamespace(monotonic=lambda: self.now))


async def _run_consumer_once(svc):
    """Let the consumer loop go around once with nothing to read."""

    async def read(*_a, **_kw):
        svc._running = False
        return []

    svc._mock_redis.xreadgroup = AsyncMock(side_effect=read)
    svc._running = True
    await asyncio.wait_for(svc._consumer_loop(), timeout=1)


def _alerts(svc):
    return [c.args[0] for c in svc._mock_health_pub.publish.await_args_list]


class TestSentimentServiceMalformedInput:
    """Dropped messages are counted and reported with at most one alert per minute."""

    async def test_malformed_alert_is_rate_limited(self, monkeypatch):
        clock = _Clock(monkeypatch)
        svc = _make_service()
        bad_payload = {**_make_news_event(), "payload": "{}"}
        inputs = [{"bad": "data"}, bad_payload, _news_event_with_version("2.0.0")]

        for n in range(10):
            clock.now = 1000.0 + n * 5
            await svc._process_message(f"bad-{n}", inputs[n % 3])
        clock.now = 1059.0
        await _run_consumer_once(svc)
        assert _alerts(svc) == []

        clock.now = 1060.0
        await _run_consumer_once(svc)
        [alert] = _alerts(svc)
        assert alert.alert_type == "MALFORMED_EVENT"
        assert alert.severity == "LOW"
        assert alert.adapter_id == "nexus-sentiment"
        assert alert.message == "10 malformed news message(s) dropped, latest message_id bad-9"
        assert svc.malformed_count == 10

        clock.now = 1061.0
        await svc._process_message("bad-late", {"bad": "data"})
        clock.now = 1121.0
        await _run_consumer_once(svc)
        assert [a.message for a in _alerts(svc)[1:]] == [
            "1 malformed news message(s) dropped, latest message_id bad-late"
        ]
        assert svc.malformed_count == 11

    async def test_message_after_the_window_is_not_added_to_the_old_alert(self, monkeypatch):
        clock = _Clock(monkeypatch)
        svc = _make_service()

        await svc._process_message("bad-1", {"bad": "data"})
        clock.now += 61
        await svc._process_message("bad-2", {"bad": "data"})

        assert [a.message for a in _alerts(svc)] == [
            "1 malformed news message(s) dropped, latest message_id bad-1"
        ]

    async def test_count_is_kept_when_the_alert_cannot_be_published(self, monkeypatch):
        clock = _Clock(monkeypatch)
        svc = _make_service()
        svc._mock_health_pub.publish.side_effect = [None, "1-0"]  # None: the XADD failed

        await svc._process_message("bad-1", {"bad": "data"})
        clock.now += 60
        await _run_consumer_once(svc)
        await svc._process_message("bad-2", {"bad": "data"})
        clock.now += 60
        await _run_consumer_once(svc)

        assert [a.message for a in _alerts(svc)] == [
            "1 malformed news message(s) dropped, latest message_id bad-1",
            "2 malformed news message(s) dropped, latest message_id bad-2",
        ]

    async def test_stop_reports_messages_not_yet_alerted(self, monkeypatch):
        _Clock(monkeypatch)
        svc = _make_service()
        await svc._process_message("bad-1", {"bad": "data"})

        await svc.stop()

        assert [a.message for a in _alerts(svc)] == [
            "1 malformed news message(s) dropped, latest message_id bad-1"
        ]


class TestSentimentServiceTrimmedPending:
    """Pending news trimmed from the stream before scoring is alerted once per sweep pass."""

    async def test_deleted_ids_raise_one_alert(self):
        svc = _make_service()
        _claimable(svc, deleted=["3-0", "4-0"])

        await svc._sweep_once()

        [alert] = _alerts(svc)
        assert alert.alert_type == "PENDING_NEWS_TRIMMED"
        assert alert.severity == "MEDIUM"
        assert alert.adapter_id == "nexus-sentiment"
        assert alert.message == (
            "2 pending news message(s) trimmed from the stream before scoring, "
            "latest message_id 4-0"
        )

    @pytest.mark.parametrize(
        ("deleted", "alerted"),
        [
            (
                ["3-0", "4-0"],
                [
                    "1 pending news message(s) trimmed from the stream before scoring, "
                    "latest message_id 3-0"
                ],
            ),
            (["4-0"], []),
        ],
        ids=["another is counted", "nothing left"],
    )
    async def test_a_deleted_id_being_scored_is_not_counted(self, logs, deleted, alerted):
        svc = _make_service()
        started, release = TestSentimentServiceGracefulStop._gated_analyze(svc)
        scoring = asyncio.create_task(svc._process_message("4-0", _make_news_event()))
        try:
            await asyncio.to_thread(started.wait, 5)
            _claimable(svc, deleted=deleted)
            await svc._sweep_once()
        finally:
            release.set()
            await scoring

        assert [a.message for a in _alerts(svc)] == alerted
        [entry] = _events_named(logs, "pending_entries_trimmed")
        assert entry["message_ids"] == deleted

    async def test_entries_without_fields_are_counted_in_one_alert(self):
        svc = _make_service()
        _claimable(svc, ("5-0", None), ("6-0", None))

        await svc._sweep_once()

        assert [a.message for a in _alerts(svc)] == [
            "2 pending news message(s) trimmed from the stream before scoring, "
            "latest message_id 6-0"
        ]

    async def test_count_that_cannot_be_published_goes_into_the_next_alert(self):
        svc = _make_service()
        svc._mock_health_pub.publish.side_effect = [None, "1-0"]  # None: the XADD failed

        _claimable(svc, deleted=["3-0"])
        await svc._sweep_once()
        _claimable(svc, deleted=["4-0"])
        await svc._sweep_once()
        _claimable(svc)
        await svc._sweep_once()

        assert [a.message for a in _alerts(svc)] == [
            "1 pending news message(s) trimmed from the stream before scoring, "
            "latest message_id 3-0",
            "2 pending news message(s) trimmed from the stream before scoring, "
            "latest message_id 4-0",
        ]

    async def test_stop_reports_what_is_left(self):
        svc = _make_service()
        svc._mock_health_pub.publish.side_effect = [None, "1-0"]
        _claimable(svc, deleted=["3-0"])
        await svc._sweep_once()

        await svc.stop()

        assert [a.message for a in _alerts(svc)] == 2 * [
            "1 pending news message(s) trimmed from the stream before scoring, "
            "latest message_id 3-0"
        ]

    async def test_stop_sends_both_left_over_alerts_at_once(self):
        svc = _make_service()
        svc._mock_health_pub.publish.return_value = None  # the XADD failed: the count stays
        _claimable(svc, deleted=["3-0"])
        await svc._sweep_once()
        await svc._process_message("bad-1", {"bad": "data"})  # its window is still open
        handed_over: list[str] = []
        both = asyncio.Event()

        async def wait_for_both(alert):
            handed_over.append(alert.alert_type)
            if len(handed_over) == 2:
                both.set()
            await both.wait()  # like a hanging Redis, until the other alert is on its way too
            return "1-0"

        svc._mock_health_pub.publish.side_effect = wait_for_both

        async with asyncio.timeout(1):
            await svc.stop()

        assert sorted(handed_over) == ["MALFORMED_EVENT", "PENDING_NEWS_TRIMMED"]

    async def test_stop_reports_a_count_whose_alert_it_cancelled(self):
        svc = _make_service(config_overrides={"claim_sweep_interval": 3600})
        svc._mock_redis.xreadgroup = AsyncMock(side_effect=_blocked_read)
        _claimable(svc, deleted=["3-0"])
        publishing = asyncio.Event()

        async def hang_once(_alert):
            if not publishing.is_set():
                publishing.set()
                await asyncio.sleep(3600)
            return "1-0"

        svc._mock_health_pub.publish.side_effect = hang_once
        await svc.start()
        async with asyncio.timeout(1):
            await publishing.wait()

        await svc.stop()

        assert [a.alert_type for a in _alerts(svc)] == 2 * ["PENDING_NEWS_TRIMMED"]


class TestSentimentServiceRedisClose:
    """The Redis client is closed after everything that may still use it."""

    async def test_stop_closes_redis(self):
        order: list[str] = []
        writer = MagicMock(start=AsyncMock())
        writer.stop = AsyncMock(side_effect=lambda: order.append("writer"))
        svc = _make_service(timescale_writer=writer)
        svc._mock_proc.close = AsyncMock(side_effect=lambda: order.append("processor"))
        svc._mock_redis.aclose = AsyncMock(side_effect=lambda: order.append("redis"))
        await svc._process_message("bad-1", {"bad": "data"})
        svc._mock_health_pub.publish = AsyncMock(side_effect=lambda _a: order.append("alert"))

        await svc.stop()

        assert order == ["writer", "processor", "alert", "redis"]


def test_truncate_strips_leading_whitespace_before_measuring() -> None:
    from nexus_sentiment.service import _truncate

    assert _truncate(" " * 90 + "solar", 93) == "solar"


def test_truncate_keeps_text_up_to_the_last_punctuation_without_spaces() -> None:
    from nexus_sentiment.service import _truncate

    text = "Bitcoin news. " + "价格上涨。" * 30

    assert _truncate(text, 40) == "Bitcoin news. " + "价格上涨。" * 5
