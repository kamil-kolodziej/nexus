"""Unit tests for HealthPublisher."""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from nexus_common.health_publisher import DEFAULT_MAXLEN, HealthPublisher
from nexus_common.schemas.enums import Severity
from nexus_common.schemas.health_alert import HealthAlert

STREAM = "test:health-events"


def _alert(**overrides) -> HealthAlert:
    fields = {
        "alert_type": "ADAPTER_DOWN",
        "adapter_id": "binance:exchange",
        "severity": Severity.HIGH,
        "timestamp": datetime(2026, 3, 29, 12, 0, 0, tzinfo=UTC),
        "message": "Test alert",
    }
    fields.update(overrides)
    return HealthAlert(**fields)


@pytest.fixture
def redis():
    mock = AsyncMock()
    mock.xadd.return_value = "1-0"
    return mock


class TestHealthPublisher:
    async def test_publish_returns_entry_id(self, redis):
        redis.xadd.return_value = "1711706400000-0"
        publisher = HealthPublisher(redis, STREAM)

        assert await publisher.publish(_alert()) == "1711706400000-0"

    async def test_publish_adds_alert_fields_to_stream_with_default_maxlen(self, redis):
        publisher = HealthPublisher(redis, STREAM)
        alert = _alert(alert_type="DEAD_LETTER_CLAIMED", severity=Severity.MEDIUM)

        await publisher.publish(alert)

        redis.xadd.assert_awaited_once_with(
            STREAM,
            alert.to_redis_fields(),
            maxlen=DEFAULT_MAXLEN,
            approximate=True,
        )
        assert DEFAULT_MAXLEN == 5000
        fields = redis.xadd.await_args.args[1]
        assert fields["alert_type"] == "DEAD_LETTER_CLAIMED"
        assert fields["severity"] == Severity.MEDIUM.value

    async def test_publish_honors_custom_maxlen(self, redis):
        publisher = HealthPublisher(redis, "custom:stream", maxlen=42)

        await publisher.publish(_alert())

        assert redis.xadd.await_args.args[0] == "custom:stream"
        assert redis.xadd.await_args.kwargs["maxlen"] == 42

    @pytest.mark.parametrize("error", [ConnectionError("Redis unavailable"), RuntimeError("x")])
    async def test_publish_drops_alert_and_returns_none_on_error(self, redis, error):
        redis.xadd.side_effect = error
        publisher = HealthPublisher(redis, STREAM)

        assert await publisher.publish(_alert()) is None

        # Never buffers: the dropped alert is not sent again with the next one.
        redis.xadd.side_effect = None
        redis.xadd.reset_mock()
        await publisher.publish(_alert(alert_type="ADAPTER_RECONNECTING"))
        redis.xadd.assert_awaited_once()
