"""SentimentService — consumer loop orchestrator."""

from __future__ import annotations

import asyncio
import re
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import structlog
from nexus_common.monitoring.version import package_version
from nexus_common.schemas.enums import EventType, Severity
from nexus_common.schemas.health_alert import HealthAlert
from nexus_common.schemas.market_event import MarketEvent, NewsArticle, SentimentScore

from nexus_sentiment.publishers.score_publisher import ScorePublishError

if TYPE_CHECKING:
    from nexus_common.health_publisher import HealthPublisher
    from nexus_common.monitoring.health_endpoint import HealthEndpoint
    from redis.asyncio import Redis

    from nexus_sentiment.config import SentimentConfig
    from nexus_sentiment.extraction.asset_extractor import AssetExtractor
    from nexus_sentiment.persistence.timescale_writer import TimescaleWriter
    from nexus_sentiment.processors.base import BaseSentimentProcessor
    from nexus_sentiment.publishers.score_publisher import ScorePublisher

logger = structlog.get_logger()

# A new major version of the news schema may change the payload layout
SUPPORTED_NEWS_SCHEMA_MAJOR = 1
# Seconds over which dropped messages are collected into one alert
MALFORMED_ALERT_INTERVAL = 60.0


def _truncate(text: str, max_chars: int) -> str:
    """Cut ``text`` to at most ``max_chars`` characters without keeping part of a word.

    A cut word can match an asset that the full text does not mention ("sol" from "solar").
    """
    # Any non-word character is a safe place to cut: ``\b`` already matches there in the full text.
    # One character past the limit shows whether a word ends exactly at the limit.
    text = text.strip()
    if len(text) <= max_chars:
        return text
    words = re.match(r".*\W", text[: max_chars + 1], re.DOTALL)
    # A single word longer than the limit is cut where the limit falls
    return (words.group()[:max_chars].rstrip() if words else "") or text[:max_chars]


class SentimentService:
    """Orchestrates the sentiment pipeline: consume, analyze, fan-out, publish."""

    def __init__(
        self,
        config: SentimentConfig,
        redis: Redis[Any],
        processor: BaseSentimentProcessor,
        score_publisher: ScorePublisher,
        health_publisher: HealthPublisher,
        timescale_writer: TimescaleWriter | None = None,
        health_endpoint: HealthEndpoint | None = None,
        asset_extractor: AssetExtractor | None = None,
    ) -> None:
        self._config = config
        self._redis = redis
        self._processor = processor
        self._score_publisher = score_publisher
        self._health_publisher = health_publisher
        self._timescale_writer = timescale_writer
        self._health_endpoint = health_endpoint
        self._asset_extractor = asset_extractor

        self._events_processed = 0
        self._errors = 0
        self._consecutive_inference_errors = 0
        self._malformed_count = 0
        self._malformed_unreported = 0
        self._malformed_window_start = 0.0
        self._malformed_last_id = ""
        self._trimmed_unreported = 0
        self._trimmed_last_id = ""
        self._running = False
        self._stopping = False
        self._inflight: set[str] = set()
        self._process_lock = asyncio.Lock()
        self._consumer_task: asyncio.Task[None] | None = None
        self._health_task: asyncio.Task[None] | None = None
        self._sweep_task: asyncio.Task[None] | None = None
        self._consumer_name = f"consumer-{id(self)}"

    @property
    def malformed_count(self) -> int:
        """Messages dropped as malformed or of an unsupported schema since the start."""
        return self._malformed_count

    async def start(self) -> None:
        """Start consumer loop, health endpoint, and claim sweep as independent tasks."""
        # Create consumer group (ignore BUSYGROUP if exists)
        try:
            await self._redis.xgroup_create(
                self._config.input_stream,
                self._config.consumer_group,
                id="$",
                mkstream=True,
            )
        except Exception as e:
            if "BUSYGROUP" not in str(e):
                raise

        # A failed XADD does not undo the XACK of its transaction: rule out a wrong key type
        await self._score_publisher.check_stream()
        # Alerts written to such a key would only be dropped
        await self._health_publisher.check_stream()

        # Bring up supporting components first — if any of these raise, no
        # supervised tasks have been created yet, so the failure propagates
        # cleanly without orphaning the consumer loop. Mirrors the ordering
        # in nexus-ingestion's IngestionService.start().
        if self._health_endpoint:
            self._health_endpoint.set_health_provider(self._get_health)
            await self._health_endpoint.start()

        if self._timescale_writer:
            await self._timescale_writer.start()

        self._running = True

        # independent tasks with add_done_callback, no TaskGroup
        self._consumer_task = asyncio.create_task(self._consumer_loop(), name="sentiment-consumer")
        self._consumer_task.add_done_callback(self._on_consumer_done)

        self._sweep_task = asyncio.create_task(
            self._claim_sweep_loop(), name="sentiment-claim-sweep"
        )
        self._sweep_task.add_done_callback(self._on_sweep_done)

        logger.info(
            "sentiment_service_started",
            processor=self._config.processor_type,
            input_stream=self._config.input_stream,
            output_stream=self._config.output_stream,
        )

    async def stop(self) -> None:
        """Graceful shutdown: the message being scored may finish within ``shutdown_timeout``."""
        self._running = False
        self._stopping = True
        await self._wait_for_message_in_progress()

        if self._consumer_task and not self._consumer_task.done():
            self._consumer_task.cancel()
            try:
                await self._consumer_task
            except asyncio.CancelledError:
                pass

        if self._sweep_task and not self._sweep_task.done():
            self._sweep_task.cancel()
            try:
                await self._sweep_task
            except asyncio.CancelledError:
                pass

        if self._health_endpoint:
            await self._health_endpoint.stop()

        if self._timescale_writer:
            await self._timescale_writer.stop()

        await self._processor.close()

        # After the writer: a hanging Redis must not use up the time left for flushing rows.
        # Together, so that it costs one Redis timeout, not one per alert.
        await asyncio.gather(self._report_malformed(force=True), self._report_trimmed())
        # Last: the alerts above and the writer's alerts go through it
        await self._redis.aclose()  # type: ignore[attr-defined]
        logger.info("sentiment_service_stopped")

    async def _wait_for_message_in_progress(self) -> None:
        async def lock_released() -> None:
            async with self._process_lock:
                pass

        try:
            await asyncio.wait_for(lock_released(), timeout=self._config.shutdown_timeout)
        except TimeoutError:
            # Stays pending and is scored by the next instance
            logger.warning("stop_inflight_abandoned", message_ids=sorted(self._inflight))

    async def _consumer_loop(self) -> None:
        """Main consumer loop: read new messages one by one and process them."""
        while self._running:
            try:
                # The read blocks for at most block_timeout, so a due alert is not held for long
                await self._report_malformed()

                messages = await self._redis.xreadgroup(
                    self._config.consumer_group,
                    self._consumer_name,
                    {self._config.input_stream: ">"},
                    count=1,
                    block=self._config.block_timeout,
                )

                if not messages:
                    continue

                for _stream, entries in messages:
                    for message_id, fields in entries:
                        await self._process_message(message_id, fields)

            except asyncio.CancelledError:
                break
            except Exception:
                logger.error(
                    "consumer_loop_error",
                    events_processed=self._events_processed,
                    consecutive_inference_errors=self._consecutive_inference_errors,
                    input_stream=self._config.input_stream,
                    exc_info=True,
                )
                await asyncio.sleep(1)

    async def _process_message(self, message_id: str, fields: dict[str, str]) -> None:
        """Score one message and ACK it; on failure it stays pending for the sweep.

        The consumer loop and the sweep both call this. Messages are processed one at a time, and
        the sweep recognises a message that is still being processed by its id in ``_inflight``.
        """
        if message_id in self._inflight:
            return
        self._inflight.add(message_id)
        try:
            async with self._process_lock:
                if self._stopping:
                    return  # stays pending
                await self._process_locked(message_id, fields)
        finally:
            self._inflight.discard(message_id)

    async def _process_locked(self, message_id: str, fields: dict[str, str]) -> None:
        """Parse, score, fan out and ACK one message. The caller holds the process lock."""
        # Parse MarketEvent envelope
        try:
            event = MarketEvent.from_redis_fields(fields)
        except Exception:
            logger.warning("malformed_market_event", message_id=message_id, exc_info=True)
            await self._drop_malformed(message_id)
            return

        if int(event.schema_version.split(".")[0]) != SUPPORTED_NEWS_SCHEMA_MAJOR:
            logger.warning(
                "unsupported_schema_version",
                message_id=message_id,
                schema_version=event.schema_version,
            )
            await self._drop_malformed(message_id)
            return

        # Validate NewsArticle payload
        try:
            article = NewsArticle.model_validate(event.payload)
        except Exception:
            logger.warning(
                "malformed_news_article",
                message_id=message_id,
                exc_info=True,
            )
            await self._drop_malformed(message_id)
            return

        # Combine headline + body_summary
        if article.body_summary:
            combined_text = f"{article.headline}. {article.body_summary}"
        else:
            combined_text = article.headline

        if len(combined_text) > self._config.max_text_chars:
            logger.info(
                "article_text_truncated",
                article_url=article.url,
                original_chars=len(combined_text),
                max_chars=self._config.max_text_chars,
            )
            combined_text = _truncate(combined_text, self._config.max_text_chars)

        # Edge case: empty text
        if not combined_text.strip():
            logger.warning("empty_article_text", article_url=article.url)
            result_label = "neutral"
            result_score = 0.0
            result_confidence = 0.0
        else:
            # Run inference in thread pool
            try:
                loop = asyncio.get_running_loop()
                result = await loop.run_in_executor(None, self._processor.analyze, combined_text)
                result_label = result.label
                result_score = result.score
                result_confidence = result.confidence
                self._consecutive_inference_errors = 0
            except Exception:
                logger.error(
                    "inference_error",
                    article_url=article.url,
                    message_id=message_id,
                    exc_info=True,
                )
                self._errors += 1
                self._consecutive_inference_errors += 1
                await self._emit_health_alert(
                    "MODEL_INFERENCE_ERROR",
                    Severity.HIGH,
                    f"Inference failed for {article.url}",
                )
                # do NOT XACK — leave pending for retry/claim
                return

        # Build effective asset list
        effective_assets: list[str | None] = list(
            self._build_effective_assets(article, combined_text)
        )

        # Fan-out: one SentimentScore per asset (or asset=None for general market)
        if not effective_assets:
            effective_assets = [None]

        events = [
            MarketEvent(
                source=f"nexus-sentiment:{self._config.processor_type}",
                asset=asset,
                timestamp=datetime.now(UTC),
                event_type=EventType.SENTIMENT_SCORE,
                schema_version="1.0.0",
                payload=SentimentScore(
                    article_url=article.url,
                    asset=asset,
                    score=result_score,
                    confidence=result_confidence,
                    sentiment_label=result_label,
                    model_id=self._processor.model_id,
                ).model_dump(),
            )
            for asset in effective_assets
        ]

        # All scores and the XACK are applied together or not at all
        try:
            acked = await self._score_publisher.publish_and_ack(
                [event.to_redis_fields() for event in events],
                ack_stream=self._config.input_stream,
                group=self._config.consumer_group,
                message_id=message_id,
            )
        except ScorePublishError as exc:
            self._errors += 1
            logger.warning(
                "publish_failed",
                message_id=message_id,
                article_url=article.url,
                assets=effective_assets,
                acked=exc.acked,
                error=str(exc),
            )
            # message stays pending; the sweep scores it again
            return

        if not acked:
            logger.warning("message_already_acked", message_id=message_id, article_url=article.url)

        # Queue for TimescaleDB only what is in the output stream
        if self._timescale_writer:
            for event in events:
                self._timescale_writer.enqueue(event)
        self._events_processed += 1

    def _build_effective_assets(self, article: Any, combined_text: str) -> list[str]:
        """Build deduplicated, active-asset-filtered effective asset list."""
        active = set(self._config.active_assets)
        assets: list[str] = []

        # related_assets from the article — filter against active_assets
        if article.related_assets:
            assets.extend(a for a in article.related_assets if a in active)

        # AssetExtractor already filters against active_assets internally
        if self._asset_extractor:
            assets.extend(self._asset_extractor.extract(combined_text))

        # Deduplicate preserving order
        seen: set[str] = set()
        unique: list[str] = []
        for a in assets:
            if a not in seen:
                seen.add(a)
                unique.append(a)

        # Cap at max_fan_out
        if len(unique) > self._config.max_fan_out:
            logger.warning(
                "max_fan_out_exceeded",
                total=len(unique),
                max_fan_out=self._config.max_fan_out,
            )
            unique = unique[: self._config.max_fan_out]

        return unique

    async def _claim_sweep_loop(self) -> None:
        """Sweep the pending list at start and then every ``claim_sweep_interval`` seconds."""
        while self._running:
            try:
                await self._sweep_once()
                await asyncio.sleep(self._config.claim_sweep_interval)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.error("claim_sweep_error", exc_info=True)
                await asyncio.sleep(5)

    async def _sweep_once(self) -> None:
        """Claim every stale pending message via XAUTOCLAIM and score it again."""
        cursor = "0-0"
        while not self._stopping:
            # One entry per call: each claim counts as a delivery, so a larger page would use up
            # deliveries of messages that a stop or a crash leaves unscored.
            # XAUTOCLAIM returns (next_cursor, [(id, fields), ...], [deleted_ids]).
            cursor, claimed, *rest = await self._redis.xautoclaim(
                self._config.input_stream,
                self._config.consumer_group,
                self._consumer_name,
                min_idle_time=self._config.pending_claim_threshold * 1000,  # ms
                start_id=cursor,
                count=1,
            )
            if rest and rest[0]:
                # Redis 7 has already removed these from the pending list
                logger.warning("pending_entries_trimmed", message_ids=rest[0])
                # The one being scored right now is not lost
                self._record_trimmed([i for i in rest[0] if i not in self._inflight])

            for message_id, fields in claimed:
                try:
                    await self._handle_claimed(message_id, fields)
                except Exception:
                    # One bad message must not end the pass
                    logger.error("claimed_message_failed", message_id=message_id, exc_info=True)

            if cursor == "0-0":
                break
        await self._report_trimmed()

    async def _handle_claimed(self, message_id: str, fields: dict[str, str] | None) -> None:
        """Score a claimed message again, or ACK it when that is pointless."""
        if message_id in self._inflight:
            return

        if fields is None:
            # Redis 6.2 returns entries that were trimmed from the stream without fields
            logger.warning("pending_entry_trimmed", message_id=message_id)
            await self._ack(message_id)
            self._record_trimmed([message_id])
            return

        pending = await self._redis.xpending_range(
            self._config.input_stream,
            self._config.consumer_group,
            min=message_id,
            max=message_id,
            count=1,
        )
        if not pending:
            return  # ACKed in the meantime

        deliveries = pending[0]["times_delivered"]  # includes the claim that just happened
        if deliveries > self._config.max_deliveries:
            logger.warning(
                "dead_letter_claimed",
                message_id=message_id,
                deliveries=deliveries,
                payload=fields.get("payload", "")[:200],
            )
            await self._emit_health_alert(
                "DEAD_LETTER_CLAIMED",
                Severity.MEDIUM,
                f"Gave up on pending message {message_id} after {deliveries - 1} deliveries",
            )
            await self._ack(message_id)
            return

        await self._process_message(message_id, fields)

    async def _ack(self, message_id: str) -> None:
        """ACK an input message that will not be scored."""
        await self._redis.xack(  # type: ignore[no-untyped-call]
            self._config.input_stream, self._config.consumer_group, message_id
        )

    async def _drop_malformed(self, message_id: str) -> None:
        """ACK and count a message that cannot be scored."""
        await self._ack(message_id)
        # A window that has ended is reported before this message opens the next one
        await self._report_malformed()
        if not self._malformed_unreported:
            self._malformed_window_start = time.monotonic()
        self._malformed_unreported += 1
        self._malformed_count += 1
        self._malformed_last_id = message_id

    async def _report_malformed(self, *, force: bool = False) -> None:
        """Alert about the dropped messages once their window has ended (at once with ``force``)."""
        if not self._malformed_unreported:
            return
        if not force and time.monotonic() - self._malformed_window_start < MALFORMED_ALERT_INTERVAL:
            return
        count = self._malformed_unreported
        latest = self._malformed_last_id
        message = f"{count} malformed news message(s) dropped, latest message_id {latest}"
        # Reset before the await: the consumer loop and the sweep both get here
        self._malformed_unreported = 0
        if await self._emit_health_alert("MALFORMED_EVENT", Severity.LOW, message) is None:
            # Not published: report these with the next alert, one window from now
            self._malformed_unreported += count
            self._malformed_window_start = time.monotonic()

    def _record_trimmed(self, message_ids: list[str]) -> None:
        """Count pending messages that left the stream before they were scored."""
        if not message_ids:
            return
        self._trimmed_unreported += len(message_ids)
        self._trimmed_last_id = message_ids[-1]

    async def _report_trimmed(self) -> None:
        """Send one alert for the trimmed messages not yet reported."""
        count, self._trimmed_unreported = self._trimmed_unreported, 0
        if not count:
            return
        message = (
            f"{count} pending news message(s) trimmed from the stream before scoring, "
            f"latest message_id {self._trimmed_last_id}"
        )
        try:
            published = await self._emit_health_alert(
                "PENDING_NEWS_TRIMMED", Severity.MEDIUM, message
            )
        except asyncio.CancelledError:
            self._trimmed_unreported += count  # stop() cancels the sweep and reports it
            raise
        if published is None:
            self._trimmed_unreported += count

    async def _emit_health_alert(
        self, alert_type: str, severity: Severity, message: str
    ) -> str | None:
        """Emit a health alert via HealthPublisher."""
        alert = HealthAlert(
            alert_type=alert_type,
            adapter_id="nexus-sentiment",
            severity=severity,
            timestamp=datetime.now(UTC),
            message=message,
        )
        return await self._health_publisher.publish(alert)

    def _get_health(self) -> dict[str, Any]:
        """Return RFC-shaped health body."""
        checks: dict[str, dict[str, Any]] = {}

        # Processor: rolling window of consecutive inference failures.
        if self._consecutive_inference_errors >= 5:
            checks["processor:inference"] = {
                "status": "error",
                "output": f"{self._consecutive_inference_errors} consecutive inference failures",
                "observedValue": self._consecutive_inference_errors,
            }
        else:
            checks["processor:inference"] = {
                "status": "ok",
                "observedValue": self._processor.model_id,
            }

        # Redis publisher: degraded until a publish succeeds again.
        publish_failures = self._score_publisher.consecutive_failures
        checks["redis:publisher"] = {"status": "ok", "observedValue": publish_failures}
        if publish_failures:
            checks["redis:publisher"]["status"] = "degraded"
            checks["redis:publisher"]["output"] = f"{publish_failures} consecutive publish failures"

        # TimescaleDB writer (optional).
        if self._timescale_writer is not None:
            checks["timescale:writer"] = {"status": "ok"}

        # Top-level status = worst of components.
        severities = {"ok": 0, "degraded": 1, "error": 2}
        worst = max((severities[c["status"]] for c in checks.values()), default=0)
        status = ("ok", "degraded", "error")[worst]

        pkg_version = package_version("nexus-sentiment")

        return {
            "status": status,
            "serviceId": "nexus-sentiment",
            "version": pkg_version,
            "checks": checks,
        }

    def _on_consumer_done(self, task: asyncio.Task[None]) -> None:
        """Callback when consumer task completes."""
        if task.cancelled():
            return
        exc = task.exception()
        if exc:
            logger.error("consumer_task_crashed", error=str(exc), exc_info=exc)

    def _on_sweep_done(self, task: asyncio.Task[None]) -> None:
        """Callback when claim sweep task completes."""
        if task.cancelled():
            return
        exc = task.exception()
        if exc:
            logger.error("claim_sweep_task_crashed", error=str(exc), exc_info=exc)
