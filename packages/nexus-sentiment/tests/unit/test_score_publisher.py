"""Unit tests for ScorePublisher: one MULTI/EXEC per article, no buffering."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from nexus_sentiment.publishers.score_publisher import ScorePublisher, ScorePublishError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError

ACK = {"ack_stream": "in", "group": "g", "message_id": "7-0"}


class _FakePipeline:
    """Records queued commands; ``execute`` returns or raises the given outcome."""

    def __init__(self, outcome: list[Any] | Exception) -> None:
        self._outcome = outcome
        self.commands: list[tuple[Any, ...]] = []
        self.execute_calls: list[dict[str, Any]] = []

    async def __aenter__(self) -> _FakePipeline:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        return None

    def xadd(self, stream: str, fields: dict[str, str], **kwargs: Any) -> None:
        self.commands.append(("XADD", stream, fields, kwargs))

    def xack(self, stream: str, group: str, *ids: str) -> None:
        self.commands.append(("XACK", stream, group, *ids))

    async def execute(self, **kwargs: Any) -> list[Any]:
        self.execute_calls.append(kwargs)
        if isinstance(self._outcome, Exception):
            raise self._outcome
        return self._outcome


def _redis(*outcomes: list[Any] | Exception) -> tuple[MagicMock, list[_FakePipeline]]:
    """A Redis mock that hands out one pipeline per outcome."""
    pipes = [_FakePipeline(outcome) for outcome in outcomes]
    redis = MagicMock()
    redis.pipeline = MagicMock(side_effect=pipes)
    return redis, pipes


async def test_xadds_then_xack_in_one_transaction():
    redis, [pipe] = _redis(["1-0", "1-1", 1])
    publisher = ScorePublisher(redis, "out", maxlen=123)

    acked = await publisher.publish_and_ack([{"a": "1"}, {"a": "2"}], **ACK)

    assert acked is True
    redis.pipeline.assert_called_once_with(transaction=True)
    trim = {"maxlen": 123, "approximate": True}
    assert pipe.commands == [
        ("XADD", "out", {"a": "1"}, trim),
        ("XADD", "out", {"a": "2"}, trim),
        ("XACK", "in", "g", "7-0"),
    ]
    assert len(pipe.execute_calls) == 1


async def test_returns_false_when_xack_result_is_zero():
    redis, _ = _redis(["1-0", 0])
    publisher = ScorePublisher(redis, "out")

    assert await publisher.publish_and_ack([{"a": "1"}], **ACK) is False


async def test_raises_when_execute_raises_and_does_not_buffer():
    redis, [_failed, working] = _redis(RedisConnectionError("reset"), ["1-0", 1])
    publisher = ScorePublisher(redis, "out")

    with pytest.raises(ScorePublishError) as caught:
        await publisher.publish_and_ack([{"a": "old"}], **ACK)
    assert caught.value.acked is False

    await publisher.publish_and_ack([{"a": "new"}], **ACK)
    assert [c[2] for c in working.commands if c[0] == "XADD"] == [{"a": "new"}]


@pytest.mark.parametrize(("xack_result", "acked"), [(1, True), (0, False)])
async def test_command_error_in_results_raises_with_acked_flag(xack_result, acked):
    redis, _ = _redis([ResponseError("WRONGTYPE"), xack_result])
    publisher = ScorePublisher(redis, "out")

    with pytest.raises(ScorePublishError, match="WRONGTYPE") as caught:
        await publisher.publish_and_ack([{"a": "1"}], **ACK)

    assert caught.value.acked is acked


async def test_consecutive_failures_and_last_success_at():
    redis, _ = _redis(
        RedisConnectionError("reset"), [ResponseError("WRONGTYPE"), 1], ["1-0", 1], ["1-1", 0]
    )
    publisher = ScorePublisher(redis, "out")
    assert publisher.consecutive_failures == 0
    assert publisher.last_success_at is None

    for expected in (1, 2):
        with pytest.raises(ScorePublishError):
            await publisher.publish_and_ack([{"a": "1"}], **ACK)
        assert publisher.consecutive_failures == expected
        assert publisher.last_success_at is None

    before = datetime.now(UTC)
    await publisher.publish_and_ack([{"a": "1"}], **ACK)
    assert publisher.consecutive_failures == 0
    assert publisher.last_success_at is not None
    assert before <= publisher.last_success_at <= datetime.now(UTC)


async def test_check_stream_accepts_none_and_stream_rejects_string():
    redis = MagicMock()
    redis.type = AsyncMock(side_effect=["none", "stream", "string"])
    publisher = ScorePublisher(redis, "out")

    await publisher.check_stream()
    await publisher.check_stream()
    with pytest.raises(RuntimeError, match="out"):
        await publisher.check_stream()
    redis.type.assert_awaited_with("out")
