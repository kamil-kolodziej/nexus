"""Data gap detector with per-stream last-event timers."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, ClassVar, NamedTuple

import structlog
from nexus_common.schemas.enums import EventType, Severity
from nexus_common.schemas.health_alert import HealthAlert

logger = structlog.get_logger()


class GapKey(NamedTuple):
    """One monitored stream."""

    adapter_id: str
    asset: str
    event_type: EventType


class GapDetector:
    """Monitors data freshness per stream and emits health alerts on gaps."""

    # Multipliers of gap_threshold. Only these event types are monitored: news and
    # sentiment scores are legitimately quiet for hours.
    _THRESHOLD_FACTORS: ClassVar[dict[EventType, float]] = {
        EventType.TICK: 1.0,
        EventType.ORDER_BOOK_UPDATE: 1.0,
        EventType.CANDLE: 3.0,  # 1m candle updates can pause in quiet markets
        EventType.TRADE: 5.0,  # illiquid pairs may have no trade for minutes
    }

    def __init__(
        self,
        *,
        gap_threshold: int = 60,
        malformed_rate_threshold: int = 2,
        check_interval: float = 10.0,
        health_callback: Callable[[HealthAlert], Any] | None = None,
    ) -> None:
        self._gap_threshold = gap_threshold
        self._malformed_rate_threshold = malformed_rate_threshold
        self._check_interval = check_interval
        self._health_callback = health_callback
        self._last_event_times: dict[GapKey, datetime] = {}
        self._open_gaps: dict[GapKey, datetime] = {}  # stream -> when the gap was detected
        self._malformed_counts: dict[str, list[datetime]] = {}
        self._running = False
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Start the gap detection background loop."""
        self._running = True
        self._task = asyncio.create_task(self._check_loop(), name="gap-detector")
        logger.info("gap_detector_started", threshold_s=self._gap_threshold)

    async def stop(self) -> None:
        """Stop the gap detection loop."""
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    def expect(self, adapter_id: str, asset: str, event_type: EventType) -> None:
        """Start watching a stream.

        Its clock starts now, so a stream that never delivers alerts after the threshold.
        """
        self._last_event_times.setdefault(GapKey(adapter_id, asset, event_type), datetime.now(UTC))

    def record_event(self, adapter_id: str, asset: str, event_type: EventType) -> None:
        """Update the last-event timestamp of a stream."""
        if event_type not in self._THRESHOLD_FACTORS:
            return
        self._last_event_times[GapKey(adapter_id, asset, event_type)] = datetime.now(UTC)

    def record_malformed(self, adapter_id: str) -> None:
        """Track a malformed event for rate monitoring."""
        now = datetime.now(UTC)
        if adapter_id not in self._malformed_counts:
            self._malformed_counts[adapter_id] = []
        self._malformed_counts[adapter_id].append(now)

    async def _check_loop(self) -> None:
        """Periodically check for gaps and malformed spikes."""
        while self._running:
            try:
                await asyncio.sleep(self._check_interval)
                await self._check_gaps()
                await self._check_malformed_rates()
            except asyncio.CancelledError:
                break
            except Exception:
                logger.error("gap_detector_check_error", exc_info=True)

    async def _check_gaps(self) -> None:
        """Alert once when a stream goes quiet, and once when its events resume."""
        now = datetime.now(UTC)
        for key, last_time in list(self._last_event_times.items()):
            age = (now - last_time).total_seconds()
            threshold = self._gap_threshold * self._THRESHOLD_FACTORS[key.event_type]
            if age > threshold and key not in self._open_gaps:
                self._open_gaps[key] = now
                await self._emit_alert(
                    HealthAlert(
                        alert_type="DATA_GAP",
                        adapter_id=key.adapter_id,
                        asset=key.asset,
                        severity=Severity.HIGH,
                        timestamp=now,
                        message=(
                            f"No {key.event_type.value} events for {key.asset} "
                            f"from {key.adapter_id} for {age:.0f}s (threshold {threshold:.0f}s)"
                        ),
                    )
                )
            elif age <= threshold and key in self._open_gaps:
                open_seconds = (now - self._open_gaps.pop(key)).total_seconds()
                await self._emit_alert(
                    HealthAlert(
                        alert_type="DATA_GAP_RESOLVED",
                        adapter_id=key.adapter_id,
                        asset=key.asset,
                        severity=Severity.LOW,
                        timestamp=now,
                        message=(
                            f"{key.event_type.value} events resumed for {key.asset} "
                            f"from {key.adapter_id} after {open_seconds:.0f}s"
                        ),
                    )
                )

    async def _check_malformed_rates(self) -> None:
        """Check malformed event rates per adapter."""
        now = datetime.now(UTC)
        for adapter_id, timestamps in list(self._malformed_counts.items()):
            # Keep only last 60 seconds
            cutoff = now.timestamp() - 60
            recent = [t for t in timestamps if t.timestamp() > cutoff]
            self._malformed_counts[adapter_id] = recent

            rate_per_min = len(recent)
            if rate_per_min > self._malformed_rate_threshold:
                alert = HealthAlert(
                    alert_type="MALFORMED_SPIKE",
                    adapter_id=adapter_id,
                    severity=Severity.LOW,
                    timestamp=now,
                    message=(
                        f"{adapter_id} malformed event rate {rate_per_min}/min "
                        f"exceeds threshold {self._malformed_rate_threshold}/min"
                    ),
                )
                await self._emit_alert(alert)

    async def _emit_alert(self, alert: HealthAlert) -> None:
        """Send alert to the health callback."""
        if self._health_callback:
            result = self._health_callback(alert)
            if asyncio.iscoroutine(result):
                await result
