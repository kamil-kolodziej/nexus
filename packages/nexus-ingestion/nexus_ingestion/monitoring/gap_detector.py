"""Data gap detector with per-stream last-event timers."""

from __future__ import annotations

import asyncio
from collections import Counter, OrderedDict
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar, NamedTuple

import structlog
from nexus_common.schemas.enums import EventType, Severity
from nexus_common.schemas.health_alert import HealthAlert

logger = structlog.get_logger()

_MALFORMED_WINDOW = timedelta(seconds=60)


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
        self._open_gaps: dict[GapKey, datetime] = {}  # stream -> last event before the gap
        # Per adapter: (second, reason) -> number of malformed events, for the seconds inside the
        # window, oldest first. Its size does not depend on the event rate.
        self._malformed_counts: dict[str, OrderedDict[tuple[datetime, str], int]] = {}
        self._malformed_alerted: set[str] = set()  # adapters with an ongoing spike
        self._malformed_above_until: dict[str, datetime] = {}  # when the rate last exceeded it
        self._check_hooks: list[Callable[[], None]] = []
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

    def add_check_hook(self, hook: Callable[[], None]) -> None:
        """Run `hook` on every periodic check."""
        self._check_hooks.append(hook)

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

    def record_malformed(self, adapter_id: str, reason: str = "invalid") -> None:
        """Track a malformed event for rate monitoring."""
        now = datetime.now(UTC)
        counts = self._malformed_counts.setdefault(adapter_id, OrderedDict())
        key = (now.replace(microsecond=0), reason)
        counts[key] = counts.get(key, 0) + 1
        self._trim_malformed(counts, now)
        newer = 0
        for (second, _), count in reversed(counts.items()):
            newer += count
            if newer > self._malformed_rate_threshold:
                # The rate stays above the threshold until this second leaves the window.
                self._malformed_above_until[adapter_id] = second + _MALFORMED_WINDOW
                break

    @staticmethod
    def _trim_malformed(counts: OrderedDict[tuple[datetime, str], int], now: datetime) -> None:
        """Drop the seconds that are older than the rate window."""
        cutoff = now - _MALFORMED_WINDOW
        while counts and next(iter(counts))[0] <= cutoff:
            counts.popitem(last=False)

    async def _check_loop(self) -> None:
        """Periodically check for gaps and malformed spikes."""
        while self._running:
            try:
                await asyncio.sleep(self._check_interval)
                for hook in self._check_hooks:
                    hook()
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
                self._open_gaps[key] = last_time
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
                gap_seconds = (now - self._open_gaps.pop(key)).total_seconds()
                await self._emit_alert(
                    HealthAlert(
                        alert_type="DATA_GAP_RESOLVED",
                        adapter_id=key.adapter_id,
                        asset=key.asset,
                        severity=Severity.LOW,
                        timestamp=now,
                        message=(
                            f"{key.event_type.value} events resumed for {key.asset} "
                            f"from {key.adapter_id} after {gap_seconds:.0f}s"
                        ),
                    )
                )

    async def _check_malformed_rates(self) -> None:
        """Alert once when an adapter's malformed rate rises above the threshold.

        The spike ends only after the rate has stayed at or below the threshold for a full window,
        so a rate that hovers around it does not alert again and again.
        """
        for adapter_id, counts in list(self._malformed_counts.items()):
            now = datetime.now(UTC)
            self._trim_malformed(counts, now)
            rate_per_min = sum(counts.values())
            if rate_per_min <= self._malformed_rate_threshold:
                above_until = self._malformed_above_until.get(adapter_id)
                if above_until is not None and now - above_until >= _MALFORMED_WINDOW:
                    self._malformed_alerted.discard(adapter_id)
                continue
            if adapter_id in self._malformed_alerted:
                continue
            self._malformed_alerted.add(adapter_id)
            by_reason: Counter[str] = Counter()
            for (_, reason), count in counts.items():
                by_reason[reason] += count
            await self._emit_alert(
                HealthAlert(
                    alert_type="MALFORMED_SPIKE",
                    adapter_id=adapter_id,
                    severity=Severity.LOW,
                    timestamp=now,
                    message=(
                        f"{adapter_id} malformed event rate {rate_per_min}/min "
                        f"exceeds threshold {self._malformed_rate_threshold}/min "
                        f"({', '.join(f'{reason}={n}' for reason, n in by_reason.most_common())})"
                    ),
                )
            )

    async def _emit_alert(self, alert: HealthAlert) -> None:
        """Send alert to the health callback."""
        if self._health_callback:
            result = self._health_callback(alert)
            if asyncio.iscoroutine(result):
                await result
