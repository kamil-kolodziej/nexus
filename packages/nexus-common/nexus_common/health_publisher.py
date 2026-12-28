"""Health alert publisher for a Redis health events stream."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import structlog

from nexus_common.redis_client import ensure_stream_key
from nexus_common.schemas.health_alert import HealthAlert

if TYPE_CHECKING:
    from redis.asyncio import Redis

DEFAULT_MAXLEN = 5000


class HealthPublisher:
    """Publishes HealthAlert records to a Redis stream with XADD (approximate MAXLEN).

    Never buffers: when Redis is unavailable the alert is dropped (publish returns None), because
    alerts about Redis must not depend on Redis.
    """

    def __init__(
        self,
        redis: Redis[Any],
        stream: str,
        maxlen: int = DEFAULT_MAXLEN,
    ) -> None:
        self._redis = redis
        self._stream = stream
        self._maxlen = maxlen
        self._logger = structlog.get_logger().bind(stream=stream)

    async def check_stream(self) -> None:
        """Raise RuntimeError if the health key exists and is not a stream."""
        await ensure_stream_key(self._redis, self._stream)

    async def publish(self, alert: HealthAlert) -> str | None:
        """Publish a health alert to the stream."""
        try:
            entry_id = await self._redis.xadd(
                self._stream,
                alert.to_redis_fields(),
                maxlen=self._maxlen,
                approximate=True,
            )
            self._logger.info(
                "health_alert_published",
                alert_type=alert.alert_type,
                severity=alert.severity,
                adapter_id=alert.adapter_id,
            )
            return cast(str, entry_id)
        except Exception:
            self._logger.error(
                "health_alert_publish_failed",
                alert_type=alert.alert_type,
                adapter_id=alert.adapter_id,
                exc_info=True,
            )
            return None
