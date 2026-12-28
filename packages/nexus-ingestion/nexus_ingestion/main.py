"""Entry point for the nexus-ingestion service."""

from __future__ import annotations

import asyncio
import signal
from typing import Any

import structlog
from nexus_common.health_publisher import HealthPublisher
from nexus_common.logging import configure_logging
from nexus_common.monitoring.health_endpoint import HealthEndpoint
from nexus_common.redis_client import create_redis_client

from nexus_ingestion.adapters.exchange_adapter import ExchangeAdapter
from nexus_ingestion.adapters.news_adapter import NewsAdapter
from nexus_ingestion.config import IngestionConfig
from nexus_ingestion.monitoring.gap_detector import GapDetector
from nexus_ingestion.persistence.timescale_writer import TimescaleWriter
from nexus_ingestion.publishers.redis_publisher import RedisPublisher
from nexus_ingestion.service import IngestionService

logger = structlog.get_logger()


def _request_shutdown(stop_event: asyncio.Event) -> None:
    """Signal handler — sets the stop event to trigger graceful shutdown."""
    if stop_event.is_set():
        return  # uvicorn re-raises the signals it captured, so one SIGTERM arrives twice
    logger.info("shutdown_requested")
    stop_event.set()


def _log_loop_error(_loop: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
    """Event loop exception handler that logs the exception type, never its text.

    ccxt leaves failed futures behind, and their error text can quote signed request URLs.
    """
    reason = str(context.get("message", ""))
    if reason.startswith("Exception in callback"):
        reason = "Exception in callback"  # the rest is the repr of the callback's arguments
    error = context.get("exception")
    logger.error(
        "asyncio_unhandled_error",
        reason=reason,
        error_type=type(error).__name__ if error else None,
    )


def _log_event_loop() -> None:
    on_uvloop = type(asyncio.get_running_loop()).__module__.startswith("uvloop")
    logger.info("uvloop_installed" if on_uvloop else "uvloop_unavailable")


async def run() -> None:
    """Main async entry point."""
    config = IngestionConfig()
    configure_logging(env=config.log_env)
    _log_event_loop()
    asyncio.get_running_loop().set_exception_handler(_log_loop_error)
    service = IngestionService(config)

    # Create Redis connection
    redis = await create_redis_client(
        config.redis_url.get_secret_value(), socket_timeout=5.0, max_retries=1
    )

    # Create publishers
    market_publisher = RedisPublisher(
        redis,
        config.market_events_stream,
        maxlen=config.market_events_maxlen,
        buffer_max=config.redis_buffer_max,
        health_callback=service.handle_health_alert,
    )
    news_publisher = RedisPublisher(
        redis,
        config.news_events_stream,
        maxlen=config.news_events_maxlen,
        buffer_max=config.redis_buffer_max,
        health_callback=service.handle_health_alert,
    )
    health_publisher = HealthPublisher(
        redis,
        config.health_events_stream,
        maxlen=config.health_events_maxlen,
    )
    service.set_publishers(redis, market_publisher, health_publisher, news_publisher)

    # Create TimescaleDB writer
    writer = TimescaleWriter(
        config.timescaledb_dsn.get_secret_value(),
        batch_size=config.batch_size,
        flush_interval=config.flush_interval,
        queue_maxsize=config.queue_maxsize,
        health_callback=service.handle_health_alert,
    )
    service.set_timescale_writer(writer)

    # Create gap detector
    gap_detector = GapDetector(
        gap_threshold=config.gap_threshold,
        malformed_rate_threshold=config.malformed_rate_threshold,
        health_callback=service.handle_health_alert,
    )
    service.set_gap_detector(gap_detector)

    # Create health endpoint
    health_endpoint = HealthEndpoint(
        "nexus-ingestion", port=config.health_port, host=config.health_host
    )
    service.set_health_endpoint(health_endpoint)

    # Create and register the exchange adapter. Without assets it has nothing to watch: run()
    # would return at once, which the supervisor treats as a crash.
    if config.subscribed_assets:
        exchange_adapter = ExchangeAdapter(
            config.exchange_id,
            api_key=config.exchange_api_key,
            api_secret=config.exchange_api_secret,
            sandbox=config.exchange_sandbox,
            assets=config.subscribed_assets,
            timestamp_tolerance=config.timestamp_tolerance,
            event_callback=service.handle_event,
            health_callback=service.handle_health_alert,
            malformed_callback=gap_detector.record_malformed,
        )
        service.register_adapter(exchange_adapter)
        gap_detector.add_check_hook(exchange_adapter.flush_drop_logs)
        for asset, event_type in exchange_adapter.expected_streams():
            gap_detector.expect(exchange_adapter.adapter_id, asset, event_type)
    else:
        logger.info("exchange_adapter_disabled", reason="no subscribed assets")

    # Register news adapters
    for news_source in config.news_sources:
        news_adapter = NewsAdapter(
            source_name=news_source.name,
            source_url=news_source.url,
            source_type=news_source.type,
            poll_interval=config.news_poll_interval,
            event_callback=service.handle_event,
            health_callback=service.handle_health_alert,
            malformed_callback=gap_detector.record_malformed,
        )
        service.register_adapter(news_adapter)
        gap_detector.add_check_hook(news_adapter.flush_drop_logs)

    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    # Register signal handlers
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _request_shutdown, stop_event)

    await service.start()
    await stop_event.wait()
    await service.stop()


def main() -> None:
    """Synchronous entry point: runs the async main on uvloop when it is installed."""
    loop_factory = None
    try:
        import uvloop

        loop_factory = uvloop.new_event_loop
    except ImportError:
        pass  # run() logs which loop is in use, once logging is configured

    try:
        asyncio.run(run(), loop_factory=loop_factory)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
