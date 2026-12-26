"""Exchange adapter using ccxt.pro WebSocket streams."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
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
    ) -> None:
        super().__init__(
            adapter_id=f"{exchange_id}:exchange",
            adapter_type="exchange",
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
        self._stream_reconnect_attempts: dict[str, int] = {}
        self._logger = structlog.get_logger().bind(adapter_id=self.adapter_id)

    async def connect(self) -> None:
        """Create and configure the ccxt.pro exchange instance."""
        import ccxt.pro as ccxtpro

        exchange_class = getattr(ccxtpro, self._exchange_id, None)
        if exchange_class is None:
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

        self.status = AdapterStatus.CONNECTED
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
        """Main event loop — watch all configured streams concurrently."""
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

        try:
            if tasks:
                await asyncio.wait(tasks, return_when=asyncio.ALL_COMPLETED)
        finally:
            # Cancelling run() does not cancel the tasks it created.
            await self._cancel_tasks(tasks)

    async def _cancel_tasks(self, tasks: list[asyncio.Task[None]]) -> None:
        """Cancel the unfinished tasks, wait until all have ended and report the failed ones."""
        for task in tasks:
            if not task.done():
                task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for task, result in zip(tasks, results, strict=True):
            if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
                # Only the type: the text of an exchange error can quote a signed request URL.
                self._logger.error(
                    "watch_task_failed", task=task.get_name(), error_type=type(result).__name__
                )

    async def stop(self) -> None:
        """Gracefully close the exchange connection."""
        self._running = False
        self._stopping = True
        if self._exchange:
            try:
                await self._exchange.close()
            except Exception:
                self._logger.warning("exchange_close_error", exc_info=True)

    async def _watch_ticker(self, asset: str) -> None:
        """Watch ticker (best bid/ask) for an asset."""
        while self._running:
            try:
                ticker = await self._exchange.watch_ticker(asset)
                if self.status != AdapterStatus.CONNECTED:
                    await self._transition_to_connected(f"watch_ticker:{asset}")
                event = self._normalize_tick(asset, ticker)
                if event:
                    await self._emit_event(event)
            except asyncio.CancelledError:
                break
            except Exception as e:
                await self._handle_watch_error("watch_ticker", asset, e)

    async def _watch_order_book(self, asset: str) -> None:
        """Watch order book updates for an asset."""
        while self._running:
            try:
                ob = await self._exchange.watch_order_book(asset)
                if self.status != AdapterStatus.CONNECTED:
                    await self._transition_to_connected(f"watch_order_book:{asset}")
                event = self._normalize_order_book(asset, ob)
                if event:
                    await self._emit_event(event)
            except asyncio.CancelledError:
                break
            except Exception as e:
                await self._handle_watch_error("watch_order_book", asset, e)

    async def _watch_trades(self, asset: str) -> None:
        """Watch trade executions for an asset."""
        while self._running:
            try:
                trades = await self._exchange.watch_trades(asset)
                if self.status != AdapterStatus.CONNECTED:
                    await self._transition_to_connected(f"watch_trades:{asset}")
                for trade in trades:
                    event = self._normalize_trade(asset, trade)
                    if event:
                        await self._emit_event(event)
            except asyncio.CancelledError:
                break
            except Exception as e:
                await self._handle_watch_error("watch_trades", asset, e)

    async def _watch_ohlcv(self, asset: str) -> None:
        """Watch OHLCV candles for an asset."""
        while self._running:
            try:
                ohlcv_list = await self._exchange.watch_ohlcv(asset, _CANDLE_TIMEFRAME)
                if self.status != AdapterStatus.CONNECTED:
                    await self._transition_to_connected(f"watch_ohlcv:{asset}")
                for ohlcv in ohlcv_list:
                    event = self._normalize_candle(asset, ohlcv)
                    if event:
                        await self._emit_event(event)
            except asyncio.CancelledError:
                break
            except Exception as e:
                await self._handle_watch_error("watch_ohlcv", asset, e)

    def _normalize_tick(self, asset: str, ticker: dict[str, Any]) -> MarketEvent | None:
        """Normalize ccxt ticker to MarketEvent with Tick payload."""
        try:
            bid = ticker.get("bid")
            ask = ticker.get("ask")
            last = ticker.get("last")
            volume = ticker.get("quoteVolume") or ticker.get("baseVolume") or 0

            if not all(v is not None and v > 0 for v in (bid, ask, last)):
                self.record_malformed()
                return None

            ts = self._parse_timestamp(ticker.get("timestamp"))
            if ts is None:
                self.record_malformed()
                return None

            return MarketEvent(
                source=self.adapter_id,
                asset=asset,
                timestamp=ts,
                event_type=EventType.TICK,
                payload={"bid": bid, "ask": ask, "last": last, "volume_24h": volume},
            )
        except Exception:
            self.record_malformed()
            self._logger.debug("normalize_tick_failed", asset=asset, exc_info=True)
            return None

    def _normalize_order_book(self, asset: str, ob: dict[str, Any]) -> MarketEvent | None:
        """Normalize ccxt order book to MarketEvent."""
        try:
            # Copy into plain [price, size] lists: ccxt updates its levels in place, and the
            # event is serialised later than it is created.
            bids = [[float(price), float(size)] for price, size, *_ in ob.get("bids", [])[:10]]
            asks = [[float(price), float(size)] for price, size, *_ in ob.get("asks", [])[:10]]
            depth = len(bids)

            if not bids and not asks:
                self.record_malformed()
                return None

            ts = self._parse_timestamp(ob.get("timestamp"))
            if ts is None:
                self.record_malformed()
                return None

            return MarketEvent(
                source=self.adapter_id,
                asset=asset,
                timestamp=ts,
                event_type=EventType.ORDER_BOOK_UPDATE,
                payload={"bids": bids, "asks": asks, "depth": depth},
            )
        except Exception:
            self.record_malformed()
            self._logger.debug("normalize_order_book_failed", asset=asset, exc_info=True)
            return None

    def _normalize_trade(self, asset: str, trade: dict[str, Any]) -> MarketEvent | None:
        """Normalize ccxt trade to MarketEvent."""
        try:
            price = trade.get("price")
            amount = trade.get("amount")
            side = trade.get("side")

            if price is None or amount is None or side is None:
                self.record_malformed()
                return None

            if price <= 0 or amount <= 0:
                self.record_malformed()
                return None

            ts = self._parse_timestamp(trade.get("timestamp"))
            if ts is None:
                self.record_malformed()
                return None

            return MarketEvent(
                source=self.adapter_id,
                asset=asset,
                timestamp=ts,
                event_type=EventType.TRADE,
                payload={
                    "trade_id": str(trade.get("id", "")),
                    "price": price,
                    "amount": amount,
                    "side": side,
                    "taker_or_maker": trade.get("takerOrMaker"),
                },
            )
        except Exception:
            self.record_malformed()
            self._logger.debug("normalize_trade_failed", asset=asset, exc_info=True)
            return None

    def _normalize_candle(self, asset: str, ohlcv: list[Any]) -> MarketEvent | None:
        """Normalize ccxt OHLCV array [ts, o, h, l, c, v] to MarketEvent."""
        try:
            if len(ohlcv) < 6:
                self.record_malformed()
                return None

            ts_ms, o, h, l_, c, v = ohlcv[:6]

            if any(x is None or x <= 0 for x in (o, h, l_, c)):
                self.record_malformed()
                return None

            # A candle's timestamp is the start of its interval, so its final update is
            # up to one period older than the event time of a tick or trade.
            ts = self._parse_timestamp(ts_ms, max_age_extra=_CANDLE_PERIOD_S)
            if ts is None:
                self.record_malformed()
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
            self.record_malformed()
            self._logger.debug("normalize_candle_failed", asset=asset, exc_info=True)
            return None

    def _parse_timestamp(
        self, ts: int | float | None, *, max_age_extra: float = 0.0
    ) -> datetime | None:
        """Parse millisecond timestamp, validate against tolerance window.

        Timestamps may be at most `timestamp_tolerance` s in the future and at most
        `timestamp_tolerance + max_age_extra` s in the past.
        """
        if ts is None:
            return None

        try:
            dt = datetime.fromtimestamp(ts / 1000, tz=UTC)
            now = datetime.now(UTC)
            age = (now - dt).total_seconds()
            if age > self._timestamp_tolerance + max_age_extra or age < -self._timestamp_tolerance:
                log_fields: dict[str, Any] = {}
                if max_age_extra:
                    log_fields["max_age_extra_s"] = max_age_extra
                self._logger.debug(
                    "timestamp_tolerance_exceeded",
                    ts=dt.isoformat(),
                    diff_s=round(abs(age), 1),
                    tolerance_s=self._timestamp_tolerance,
                    **log_fields,
                )
                return None
            return dt
        except (ValueError, OSError, OverflowError):
            return None

    async def _handle_watch_error(self, method: str, asset: str, error: Exception) -> None:
        """Handle errors from watch methods with health alert emission."""
        if self._stopping:
            return
        self.record_error()
        self._logger.warning("watch_error", method=method, asset=asset, error=str(error))

        stream_key = f"{method}:{asset}"
        try:
            from ccxt.base.errors import ExchangeNotAvailable, NetworkError

            if isinstance(error, NetworkError | ExchangeNotAvailable):
                if self.status == AdapterStatus.CONNECTED:
                    self._stream_reconnect_attempts[stream_key] = 1
                    await self._transition_to_reconnecting()
                else:
                    attempts = self._stream_reconnect_attempts.get(stream_key, 0) + 1
                    self._stream_reconnect_attempts[stream_key] = attempts
                    await self._check_and_transition_to_down(attempts)
        except ImportError:
            pass

        attempt = self._stream_reconnect_attempts.get(stream_key, 0)
        delay = self._get_reconnect_delay(attempt)
        await asyncio.sleep(delay)

    async def _transition_to_reconnecting(self) -> None:
        """Transition to RECONNECTING state and emit alert."""
        self.status = AdapterStatus.RECONNECTING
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
        self.status = AdapterStatus.CONNECTED
        self._stream_reconnect_attempts.pop(stream_key, None)
        if was_reconnecting and self._health_callback:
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
