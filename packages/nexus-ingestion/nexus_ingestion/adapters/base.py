"""Base adapter abstract class for ingestion adapters."""

from __future__ import annotations

import abc
import asyncio
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import structlog
from nexus_common.schemas.enums import AdapterStatus
from nexus_common.schemas.health_alert import AdapterHealth, HealthAlert
from nexus_common.schemas.market_event import MarketEvent
from pydantic import ValidationError

_logger = structlog.get_logger()

_DROP_LOG_INTERVAL_S = 60.0
_MALFORMED_EVENT = "event_dropped_malformed"
_STALE_REASON = "stale_timestamp"


def _first_error(exc: ValueError) -> str:
    """Short reason of a failed validation, without the full payload."""
    if isinstance(exc, ValidationError):
        return str(exc.errors()[0]["msg"])
    return str(exc)


class BaseAdapter(abc.ABC):
    """Abstract base class for all ingestion adapters."""

    def __init__(
        self,
        adapter_id: str,
        adapter_type: str,
        *,
        malformed_callback: Callable[[str, str], None] | None = None,
    ) -> None:
        self._adapter_id = adapter_id
        self._adapter_type = adapter_type
        self._status = AdapterStatus.CONNECTED
        self._last_event_at: datetime | None = None
        self._event_count = 0
        self._error_count = 0
        self._malformed_count = 0
        self._stale_count = 0
        self._malformed_reasons: dict[str, int] = {}
        self._event_callback: Callable[[MarketEvent], Any] | None = None
        self._health_callback: Callable[[HealthAlert], Any] | None = None
        self._malformed_callback = malformed_callback  # (adapter_id, reason)
        self._logger = structlog.get_logger().bind(adapter_id=adapter_id)
        # reason -> (monotonic time of the last warning, drops since then)
        self._drop_log_state: dict[str, tuple[float, int]] = {}

    @property
    def adapter_id(self) -> str:
        return self._adapter_id

    @property
    def adapter_type(self) -> str:
        return self._adapter_type

    @property
    def status(self) -> AdapterStatus:
        return self._status

    @status.setter
    def status(self, value: AdapterStatus) -> None:
        self._status = value

    @property
    def health(self) -> AdapterHealth:
        """Current health snapshot for this adapter."""
        return AdapterHealth(
            adapter_id=self._adapter_id,
            adapter_type=self._adapter_type,
            status=self._status,
            last_event_at=self._last_event_at,
            event_count=self._event_count,
            error_count=self._error_count,
            malformed_count=self._malformed_count,
            stale_count=self._stale_count,
            malformed_by_reason=dict(self._malformed_reasons),
        )

    def record_event(self) -> None:
        """Mark that a valid event was published."""
        self._event_count += 1
        self._last_event_at = datetime.now(UTC)

    def record_error(self) -> None:
        """Mark that an error occurred."""
        self._error_count += 1

    def record_malformed(self, reason: str = "invalid") -> None:
        """Mark that a malformed event was dropped."""
        self._malformed_count += 1
        self._malformed_reasons[reason] = self._malformed_reasons.get(reason, 0) + 1
        self._log_drop(_MALFORMED_EVENT, reason)
        if self._malformed_callback is not None:
            try:
                self._malformed_callback(self._adapter_id, reason)
            except Exception:
                self._logger.error("malformed_callback_failed", exc_info=True)

    def record_stale(self, age_s: float | None = None) -> None:
        """Mark that an event was dropped for its timestamp; it is not counted as malformed."""
        self._stale_count += 1
        fields = {} if age_s is None else {"age_s": age_s}
        self._log_drop("event_dropped_stale", _STALE_REASON, **fields)

    def flush_drop_logs(self) -> None:
        """Warn about held-back drops whose interval has ended; to be called periodically."""
        now = time.monotonic()
        for reason, (logged_at, unreported) in list(self._drop_log_state.items()):
            if unreported and now - logged_at >= _DROP_LOG_INTERVAL_S:
                self._drop_log_state[reason] = (now, 0)
                event = "event_dropped_stale" if reason == _STALE_REASON else _MALFORMED_EVENT
                self._logger.warning(event, reason=reason, dropped=unreported)

    def _log_drop(self, event: str, reason: str, **fields: Any) -> None:
        """Warn about the first drop of a reason, then at most once per interval with a count."""
        now = time.monotonic()
        state = self._drop_log_state.get(reason)
        dropped = 1
        if state is not None:
            logged_at, unreported = state
            dropped += unreported
            if now - logged_at < _DROP_LOG_INTERVAL_S:
                self._drop_log_state[reason] = (logged_at, dropped)
                return
        self._drop_log_state[reason] = (now, 0)
        self._logger.warning(event, reason=reason, dropped=dropped, **fields)

    async def _emit_event(self, event: MarketEvent, *, count_malformed: bool = True) -> bool:
        """Validate, count and forward an event. Returns False if it was dropped as malformed.

        A dropped event is not counted when `count_malformed` is false (it was counted before).
        """
        try:
            event.validated_payload()
        except ValueError as exc:  # pydantic.ValidationError is a ValueError
            if count_malformed:
                self.record_malformed("invalid_payload")
            _logger.debug(
                "payload_validation_failed",
                adapter_id=self._adapter_id,
                event_type=event.event_type,
                error=_first_error(exc),
            )
            return False
        self.record_event()
        if self._event_callback:
            result = self._event_callback(event)
            if asyncio.iscoroutine(result):
                await result
        return True

    @abc.abstractmethod
    async def connect(self) -> None:
        """Establish connection to the data source."""

    @abc.abstractmethod
    async def subscribe(self) -> None:
        """Subscribe to configured data channels."""

    @abc.abstractmethod
    async def run(self) -> None:
        """Main event loop — fetch, normalize, and yield events."""

    @abc.abstractmethod
    async def stop(self) -> None:
        """Gracefully shut down the adapter."""
