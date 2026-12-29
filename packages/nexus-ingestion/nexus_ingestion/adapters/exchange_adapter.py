"""Exchange adapter using ccxt.pro WebSocket streams."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

import structlog
from nexus_common.schemas.enums import AdapterStatus, EventType, Severity
from nexus_common.schemas.health_alert import HealthAlert
from nexus_common.schemas.market_event import MarketEvent
from pydantic import SecretStr

from nexus_ingestion.adapters.base import BaseAdapter

_CANDLE_TIMEFRAME = "1m"
_CANDLE_PERIOD_S = 60


class ExchangeAdapter(BaseAdapter):
    """Adapter for exchange market data via ccxt.pro WebSocket streams."""

    def __init__(
        self,
        exchange_id: str,
        *,
        api_key: SecretStr = SecretStr(""),
        api_secret: SecretStr = SecretStr(""),
        sandbox: bool = True,
        assets: list[str] | None = None,
        timestamp_tolerance: int = 60,
        max_reconnect_attempts: int = 10,
        event_callback: Callable[[MarketEvent], Any] | None = None,
        health_callback: Callable[[HealthAlert], Any] | None = None,
        malformed_callback: Callable[[str, str], None] | None = None,
    ) -> None:
        super().__init__(
            adapter_id=f"{exchange_id}:exchange",
            adapter_type="exchange",
            malformed_callback=malformed_callback,
        )
        self._exchange_id = exchange_id
        self._api_key: SecretStr = api_key
        self._api_secret: SecretStr = api_secret
        self._sandbox = sandbox
        self._assets = ["BTC/USDT"] if assets is None else assets
        self._timestamp_tolerance = timestamp_tolerance
        self._max_reconnect_attempts = max_reconnect_attempts
        self._event_callback = event_callback
        self._health_callback = health_callback
        self._exchange: Any = None
        self._running = False
        self._stopping = False  # set by stop(): errors after it are part of the shutdown
        # Streams are keyed "<method>:<asset>". The adapter status is derived from these two.
        self._stream_reconnect_attempts: dict[str, int] = {}  # consecutive failures, absent when 0
        self._streams_ok: set[str] = set()  # returned data since their last failure
        self._first_update_pending = False  # set by connect(): the first CONNECTED sends no alert
        self._unhealthy_alerted = False  # RECONNECTING or DOWN was sent, RECOVERED is still owed
        self._status = AdapterStatus.RECONNECTING  # nothing has been received yet
        self._logger = structlog.get_logger().bind(adapter_id=self.adapter_id)

    async def connect(self) -> None:
        """Create and configure the ccxt.pro exchange instance.

        No network is involved, so the status stays RECONNECTING until a stream returns data.
        """
        import ccxt.pro as ccxtpro

        exchange_class = getattr(ccxtpro, self._exchange_id, None)
        if exchange_class is None:
            self._logger.error("unsupported_exchange", exchange_id=self._exchange_id)
            msg = f"Unsupported exchange: {self._exchange_id}"
            raise ValueError(msg)

        api_key = self._api_key.get_secret_value()
        api_secret = self._api_secret.get_secret_value()
        config: dict[str, Any] = {"enableRateLimit": True}
        if api_key:
            config["apiKey"] = api_key
        if api_secret:
            config["secret"] = api_secret

        self._exchange = exchange_class(config)

        if self._sandbox:
            self._exchange.set_sandbox_mode(True)

        self._stream_reconnect_attempts.clear()
        self._streams_ok.clear()
        self._first_update_pending = True
        self.status = AdapterStatus.RECONNECTING
        self._logger.info(
            "exchange_adapter_connected",
            exchange_id=self._exchange_id,
            sandbox=self._sandbox,
            assets=self._assets,
        )

    async def subscribe(self) -> None:
        """No explicit subscription needed — ccxt.pro subscribes on first watch call."""

    def expected_streams(self) -> list[tuple[str, EventType]]:
        """(asset, event_type) pairs watched by run(): four streams per asset."""
        event_types = (
            EventType.TICK,
            EventType.ORDER_BOOK_UPDATE,
            EventType.TRADE,
            EventType.CANDLE,
        )
        return [(asset, event_type) for asset in self._assets for event_type in event_types]

    async def run(self) -> None:
        """Main event loop — watch all configured streams concurrently.

        A watch task that crashes does not stop the others; its exception is raised once all
        have ended, so that the supervisor restarts the adapter.
        """
        self._running = True
        self._stopping = False
        self._stream_reconnect_attempts.clear()
        tasks = []
        for asset in self._assets:
            tasks.append(
                asyncio.create_task(self._watch_ticker(asset), name=f"watch_ticker:{asset}")
            )
            tasks.append(
                asyncio.create_task(self._watch_order_book(asset), name=f"watch_order_book:{asset}")
            )
            tasks.append(
                asyncio.create_task(self._watch_trades(asset), name=f"watch_trades:{asset}")
            )
            tasks.append(asyncio.create_task(self._watch_ohlcv(asset), name=f"watch_ohlcv:{asset}"))

        for task in tasks:
            task.add_done_callback(self._log_failed_task)

        try:
            if tasks:
                await asyncio.wait(tasks, return_when=asyncio.ALL_COMPLETED)
            for task in tasks:
                if not task.cancelled() and (exc := task.exception()) is not None:
                    raise exc
        finally:
            # Cancelling run() does not cancel the tasks it created.
            await self._cancel_tasks(tasks)

    async def _cancel_tasks(self, tasks: list[asyncio.Task[None]]) -> None:
        """Cancel the unfinished tasks and wait until all have ended."""
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def _log_failed_task(self, task: asyncio.Task[None]) -> None:
        """Done callback: report a watch task that crashed, while the other streams keep running."""
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            # Only the type: the text of an exchange error can quote a signed request URL.
            self._logger.error(
                "watch_task_failed", task=task.get_name(), error_type=type(exc).__name__
            )

    async def stop(self) -> None:
        """Gracefully close the exchange connection."""
        self._running = False
        self._stopping = True
        if self._exchange:
            try:
                await self._exchange.close()
            except Exception as exc:
                self._logger.warning("exchange_close_error", error_type=type(exc).__name__)

    async def _watch_stream(
        self,
        method: str,
        asset: str,
        fetch: Callable[[], Awaitable[Any]],
        handle: Callable[[Any], Awaitable[None]],
    ) -> None:
        """Watch one stream until the adapter stops; only errors of `fetch` count against it.

        A CancelledError ends the loop only when this service cancelled the task or is stopping.
        """
        while self._running:
            # A failure is handled after leaving the `except` block: an error raised while sending
            # the alert would otherwise be chained to this one, and its traceback would quote it.
            failure: BaseException | None = None
            try:
                data = await fetch()
            except asyncio.CancelledError as exc:
                if self._is_ending():
                    break
                # ccxt cancels its pending futures when it closes a connection itself.
                failure = exc
            except Exception as exc:
                failure = exc
            if failure is not None:
                await self._handle_watch_error(method, asset, failure)
                continue
            try:
                await self._mark_stream_ok(f"{method}:{asset}")
                await handle(data)
            except (Exception, asyncio.CancelledError) as exc:
                if isinstance(exc, asyncio.CancelledError) and self._is_ending():
                    break
                # Our own or a downstream failure: the exchange stream itself works.
                if self._stopping:
                    continue
                self.record_error()
                self._logger.error(
                    "watch_event_processing_failed", method=method, asset=asset, exc_info=True
                )

    def _is_ending(self) -> bool:
        """Whether a CancelledError in the current watch task comes from this service."""
        task = asyncio.current_task()
        return self._stopping or (task is not None and task.cancelling() > 0)

    async def _watch_ticker(self, asset: str) -> None:
        """Watch ticker (best bid/ask) for an asset."""

        async def handle(ticker: dict[str, Any]) -> None:
            event = self._normalize_tick(asset, ticker)
            if event:
                await self._emit_event(event)

        await self._watch_stream(
            "watch_ticker", asset, lambda: self._exchange.watch_ticker(asset), handle
        )

    async def _watch_order_book(self, asset: str) -> None:
        """Watch order book updates for an asset."""

        async def handle(ob: dict[str, Any]) -> None:
            event = self._normalize_order_book(asset, ob)
            if event:
                await self._emit_event(event)

        await self._watch_stream(
            "watch_order_book", asset, lambda: self._exchange.watch_order_book(asset), handle
        )

    async def _watch_trades(self, asset: str) -> None:
        """Watch trade executions for an asset."""

        async def handle(trades: list[dict[str, Any]]) -> None:
            for trade in trades:
                event = self._normalize_trade(asset, trade)
                if event:
                    await self._emit_event(event)

        await self._watch_stream(
            "watch_trades", asset, lambda: self._exchange.watch_trades(asset), handle
        )

    async def _watch_ohlcv(self, asset: str) -> None:
        """Watch OHLCV candles for an asset."""

        async def handle(ohlcv_list: list[list[Any]]) -> None:
            for ohlcv in ohlcv_list:
                event = self._normalize_candle(asset, ohlcv)
                if event:
                    await self._emit_event(event)

        await self._watch_stream(
            "watch_ohlcv",
            asset,
            lambda: self._exchange.watch_ohlcv(asset, _CANDLE_TIMEFRAME),
            handle,
        )

    def _normalize_tick(self, asset: str, ticker: dict[str, Any]) -> MarketEvent | None:
        """Normalize ccxt ticker to MarketEvent with Tick payload."""
        try:
            bid = ticker.get("bid")
            ask = ticker.get("ask")
            last = ticker.get("last")

            if not all(v is not None and v > 0 for v in (bid, ask, last)):
                self.record_malformed("invalid_price")
                return None

            ts, problem = self._check_timestamp(ticker.get("timestamp"))
            if ts is None:
                self._drop_for_timestamp(str(problem), ticker.get("timestamp"))
                return None

            volume = ticker.get("quoteVolume")
            if not volume:  # in the quote currency too: price the base volume
                vwap = ticker.get("vwap")
                price = vwap if vwap is not None and vwap > 0 else last
                base_volume = ticker.get("baseVolume")
                volume = base_volume * price if base_volume else 0

            return MarketEvent(
                source=self.adapter_id,
                asset=asset,
                timestamp=ts,
                event_type=EventType.TICK,
                payload={"bid": bid, "ask": ask, "last": last, "volume_24h": volume},
            )
        except Exception:
            self.record_malformed("normalize_error")
            self._logger.debug("normalize_tick_failed", asset=asset, exc_info=True)
            return None

    def _normalize_order_book(self, asset: str, ob: dict[str, Any]) -> MarketEvent | None:
        """Normalize ccxt order book to MarketEvent."""
        try:
            # Copy into plain [price, size] lists: ccxt updates its levels in place, and the
            # event is serialised later than it is created.
            bids = [[float(price), float(size)] for price, size, *_ in ob.get("bids", [])[:10]]
            asks = [[float(price), float(size)] for price, size, *_ in ob.get("asks", [])[:10]]
            depth = max(len(bids), len(asks))

            if not bids and not asks:
                self.record_malformed("empty_book")
                return None

            # A book built from the REST snapshot alone (binance spot) has no exchange time:
            # the receive time stands for it.
            ts_ms = ob.get("timestamp")
            if ts_ms is None:
                ts_ms = time.time() * 1000
            ts, problem = self._check_timestamp(ts_ms)
            if ts is None:
                self._drop_for_timestamp(str(problem), ts_ms)
                return None

            return MarketEvent(
                source=self.adapter_id,
                asset=asset,
                timestamp=ts,
                event_type=EventType.ORDER_BOOK_UPDATE,
                payload={"bids": bids, "asks": asks, "depth": depth},
            )
        except Exception:
            self.record_malformed("normalize_error")
            self._logger.debug("normalize_order_book_failed", asset=asset, exc_info=True)
            return None

    def _normalize_trade(self, asset: str, trade: dict[str, Any]) -> MarketEvent | None:
        """Normalize ccxt trade to MarketEvent."""
        try:
            price = trade.get("price")
            amount = trade.get("amount")
            side = trade.get("side")

            if price is None or amount is None or side is None:
                self.record_malformed("missing_field")
                return None

            if price <= 0 or amount <= 0:
                self.record_malformed("non_positive_value")
                return None

            ts, problem = self._check_timestamp(trade.get("timestamp"))
            if ts is None:
                self._drop_for_timestamp(str(problem), trade.get("timestamp"))
                return None

            # A missing id stays empty and fails validation; str(None) would look like a real id.
            raw_id = trade.get("id")
            trade_id = "" if raw_id is None else str(raw_id)

            return MarketEvent(
                source=self.adapter_id,
                asset=asset,
                timestamp=ts,
                event_type=EventType.TRADE,
                payload={
                    "trade_id": trade_id,
                    "price": price,
                    "amount": amount,
                    "side": side,
                    "taker_or_maker": trade.get("takerOrMaker"),
                },
            )
        except Exception:
            self.record_malformed("normalize_error")
            self._logger.debug("normalize_trade_failed", asset=asset, exc_info=True)
            return None

    def _normalize_candle(self, asset: str, ohlcv: list[Any]) -> MarketEvent | None:
        """Normalize ccxt OHLCV array [ts, o, h, l, c, v] to MarketEvent."""
        try:
            if len(ohlcv) < 6:
                self.record_malformed("short_row")
                return None

            ts_ms, o, h, l_, c, v = ohlcv[:6]

            if any(x is None or x <= 0 for x in (o, h, l_, c)):
                self.record_malformed("non_positive_value")
                return None

            # A candle's timestamp is the start of its interval, so its final update is
            # up to one period older than the event time of a tick or trade.
            ts, problem = self._check_timestamp(ts_ms, max_age_extra=_CANDLE_PERIOD_S)
            if ts is None:
                self._drop_for_timestamp(str(problem), ts_ms)
                return None

            return MarketEvent(
                source=self.adapter_id,
                asset=asset,
                timestamp=ts,
                event_type=EventType.CANDLE,
                payload={
                    "open": o,
                    "high": h,
                    "low": l_,
                    "close": c,
                    "volume": v or 0,
                    "timeframe": _CANDLE_TIMEFRAME,
                },
            )
        except Exception:
            self.record_malformed("normalize_error")
            self._logger.debug("normalize_candle_failed", asset=asset, exc_info=True)
            return None

    def _check_timestamp(
        self, ts: int | float | None, *, max_age_extra: float = 0.0
    ) -> tuple[datetime | None, str | None]:
        """Parse millisecond timestamp, validate against tolerance window.

        Timestamps may be at most `timestamp_tolerance` s in the future and at most
        `timestamp_tolerance + max_age_extra` s in the past. Returns `(dt, None)`, or
        `(None, problem)` with problem `missing_timestamp`, `invalid_timestamp` or
        `stale_timestamp`.
        """
        if ts is None:
            return None, "missing_timestamp"

        try:
            dt = datetime.fromtimestamp(ts / 1000, tz=UTC)
        except (ValueError, OSError, OverflowError):
            return None, "invalid_timestamp"
        age = (datetime.now(UTC) - dt).total_seconds()
        if age > self._timestamp_tolerance + max_age_extra or age < -self._timestamp_tolerance:
            return None, "stale_timestamp"
        return dt, None

    def _drop_for_timestamp(self, problem: str, ts: int | float | None) -> None:
        """Count an event whose timestamp is unusable; a stale one is not malformed."""
        if problem == "stale_timestamp" and ts is not None:
            self.record_stale(round(time.time() - ts / 1000, 1))
        else:
            self.record_malformed(problem)

    async def _handle_watch_error(self, method: str, asset: str, error: BaseException) -> None:
        """Handle errors from watch methods with health alert emission."""
        if self._stopping:
            return
        self.record_error()
        # Only the type: the text of an exchange error can quote a signed request URL.
        self._logger.warning(
            "watch_error", method=method, asset=asset, error_type=type(error).__name__
        )

        # Every exception counts: a wrong symbol or a rejected key must escalate too.
        key = f"{method}:{asset}"
        await self._mark_stream_failed(key)
        await asyncio.sleep(self._get_reconnect_delay(self._stream_reconnect_attempts[key]))

    def _derive_status(self) -> AdapterStatus:
        """Adapter status that follows from the state of its streams."""
        attempts = self._stream_reconnect_attempts
        if any(count >= self._max_reconnect_attempts for count in attempts.values()):
            return AdapterStatus.DOWN
        if attempts:
            return AdapterStatus.RECONNECTING
        if self._streams_ok:
            return AdapterStatus.CONNECTED
        return AdapterStatus.RECONNECTING  # connecting: nothing received yet

    async def _mark_stream_ok(self, key: str) -> None:
        """Record that a stream returned data."""
        if key in self._streams_ok and key not in self._stream_reconnect_attempts:
            return  # called for every message: nothing changed
        self._stream_reconnect_attempts.pop(key, None)
        self._streams_ok.add(key)
        await self._apply_status(key)

    async def _mark_stream_failed(self, key: str) -> None:
        """Record one more consecutive failure of a stream."""
        self._stream_reconnect_attempts[key] = self._stream_reconnect_attempts.get(key, 0) + 1
        self._streams_ok.discard(key)
        await self._apply_status(key)

    async def _apply_status(self, key: str) -> None:
        """Move the adapter to its derived status; alerts are sent only when it changes."""
        new = self._derive_status()
        if new == AdapterStatus.DOWN:
            await self._check_and_transition_to_down(max(self._stream_reconnect_attempts.values()))
        elif new == AdapterStatus.RECONNECTING:
            if self._stream_reconnect_attempts and not self._unhealthy_alerted:
                await self._transition_to_reconnecting()
            elif self.status == AdapterStatus.DOWN:
                # The stream at the limit works again, others still fail: same incident, no alert.
                self.status = AdapterStatus.RECONNECTING
                self._logger.info("adapter_down_to_reconnecting", stream=key)
        elif self.status != AdapterStatus.CONNECTED:
            await self._transition_to_connected(key)

    async def _transition_to_reconnecting(self) -> None:
        """Transition to RECONNECTING state and emit alert."""
        self.status = AdapterStatus.RECONNECTING
        self._unhealthy_alerted = True
        if self._health_callback:
            alert = HealthAlert(
                alert_type="ADAPTER_RECONNECTING",
                adapter_id=self.adapter_id,
                severity=Severity.MEDIUM,
                timestamp=datetime.now(UTC),
                message=f"{self.adapter_id} WebSocket disconnected, starting reconnection",
            )
            result = self._health_callback(alert)
            if asyncio.iscoroutine(result):
                await result

    async def _check_and_transition_to_down(self, attempts: int) -> None:
        """Transition to DOWN if max reconnect attempts exhausted."""
        if self.status == AdapterStatus.DOWN:
            return
        if attempts >= self._max_reconnect_attempts:
            self.status = AdapterStatus.DOWN
            self._unhealthy_alerted = True
            if self._health_callback:
                alert = HealthAlert(
                    alert_type="ADAPTER_DOWN",
                    adapter_id=self.adapter_id,
                    severity=Severity.HIGH,
                    timestamp=datetime.now(UTC),
                    message=(
                        f"{self.adapter_id} entered DOWN state after "
                        f"{attempts} reconnection attempts"
                    ),
                )
                result = self._health_callback(alert)
                if asyncio.iscoroutine(result):
                    await result

    async def _transition_to_connected(self, stream_key: str) -> None:
        """Transition back to CONNECTED after successful reconnection."""
        was_reconnecting = self.status in (AdapterStatus.RECONNECTING, AdapterStatus.DOWN)
        recovered = self._unhealthy_alerted or (was_reconnecting and not self._first_update_pending)
        # Cleared before the alert is awaited: a stream can fail meanwhile and start a new incident.
        self._unhealthy_alerted = False
        self._first_update_pending = False
        self.status = AdapterStatus.CONNECTED
        self._stream_reconnect_attempts.pop(stream_key, None)
        if recovered and self._health_callback:
            alert = HealthAlert(
                alert_type="ADAPTER_RECOVERED",
                adapter_id=self.adapter_id,
                severity=Severity.LOW,
                timestamp=datetime.now(UTC),
                message=f"{self.adapter_id} reconnected successfully",
            )
            result = self._health_callback(alert)
            if asyncio.iscoroutine(result):
                await result

    def _get_reconnect_delay(self, attempt: int) -> float:
        """Calculate exponential backoff delay for reconnection."""
        # The exponent is capped: the attempt count is unbounded and 2.0**1024 overflows.
        return float(min(2.0 ** min(attempt, 6), 60.0))
