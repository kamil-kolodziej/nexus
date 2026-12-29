"""MarketEvent envelope and payload models."""

from __future__ import annotations

import json
import re
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from nexus_common.schemas.enums import EventType
from nexus_common.schemas.timestamps import to_utc

_URL_RE = re.compile(r"https?://[^\s\x00-\x1f\x7f]+", re.IGNORECASE)
MAX_ARTICLE_URL_CHARS = 2048
# Bounded so that int() of a part cannot fail on a huge number
_SEMVER_RE = re.compile(r"^\d{1,9}\.\d{1,9}\.\d{1,9}$")


# --- Payload models ---
# NaN and Infinity are not valid JSON, so every payload model with float fields rejects them.
_FINITE = ConfigDict(allow_inf_nan=False)


class Tick(BaseModel):
    """Best bid/ask snapshot from an exchange."""

    model_config = _FINITE

    bid: float = Field(gt=0)
    ask: float = Field(gt=0)
    last: float = Field(gt=0)
    volume_24h: float = Field(ge=0)

    @model_validator(mode="after")
    def ask_gte_bid(self) -> Tick:
        if self.ask < self.bid:
            msg = f"ask ({self.ask}) must be >= bid ({self.bid})"
            raise ValueError(msg)
        return self


class OrderBookUpdate(BaseModel):
    """Order book depth snapshot or delta."""

    model_config = _FINITE

    bids: list[list[float]] = Field(min_length=0)
    asks: list[list[float]] = Field(min_length=0)
    depth: int = Field(gt=0)

    @field_validator("bids")
    @classmethod
    def bids_descending(cls, v: list[list[float]]) -> list[list[float]]:
        for entry in v:
            if len(entry) != 2 or entry[0] <= 0 or entry[1] < 0:
                msg = "Each bid must be [price > 0, quantity >= 0]"
                raise ValueError(msg)
        prices = [entry[0] for entry in v]
        if prices != sorted(prices, reverse=True):
            msg = "Bids must be sorted descending by price"
            raise ValueError(msg)
        return v

    @field_validator("asks")
    @classmethod
    def asks_ascending(cls, v: list[list[float]]) -> list[list[float]]:
        for entry in v:
            if len(entry) != 2 or entry[0] <= 0 or entry[1] < 0:
                msg = "Each ask must be [price > 0, quantity >= 0]"
                raise ValueError(msg)
        prices = [entry[0] for entry in v]
        if prices != sorted(prices):
            msg = "Asks must be sorted ascending by price"
            raise ValueError(msg)
        return v


class Trade(BaseModel):
    """Individual trade execution on the exchange."""

    model_config = _FINITE

    trade_id: str = Field(min_length=1)
    price: float = Field(gt=0)
    amount: float = Field(gt=0)
    side: Literal["buy", "sell"]
    taker_or_maker: Literal["taker", "maker"] | None = None


class Candle(BaseModel):
    """OHLCV candlestick data."""

    model_config = _FINITE

    open: float = Field(gt=0)
    high: float = Field(gt=0)
    low: float = Field(gt=0)
    close: float = Field(gt=0)
    volume: float = Field(ge=0)
    timeframe: str = Field(min_length=1)

    @model_validator(mode="after")
    def high_low_bounds(self) -> Candle:
        if self.high < self.open or self.high < self.close:
            msg = "high must be >= open and >= close"
            raise ValueError(msg)
        if self.low > self.open or self.low > self.close:
            msg = "low must be <= open and <= close"
            raise ValueError(msg)
        return self


class NewsArticle(BaseModel):
    """A news article fetched from an RSS feed or news API."""

    model_config = _FINITE

    headline: str = Field(min_length=1)
    body_summary: str = Field(max_length=1000)
    url: str = Field(min_length=1, max_length=MAX_ARTICLE_URL_CHARS)
    source_name: str = Field(min_length=1)
    published_at: datetime
    related_assets: list[str] = Field(default_factory=list)

    @field_validator("url")
    @classmethod
    def valid_url(cls, v: str) -> str:
        if not _URL_RE.fullmatch(v):
            msg = (
                "url must be http:// or https:// without whitespace or control characters, "
                f"got {v[:200]!r}"
            )
            raise ValueError(msg)
        return v

    @field_validator("published_at")
    @classmethod
    def published_at_utc(cls, v: datetime) -> datetime:
        return to_utc(v)


class SentimentScore(BaseModel):
    """Sentiment score produced by NLP inference on a news article."""

    model_config = _FINITE

    article_url: str = Field(min_length=1)
    asset: str | None = None
    score: float = Field(ge=-1.0, le=1.0)
    confidence: float = Field(ge=0.0, le=1.0)
    sentiment_label: Literal["positive", "negative", "neutral"]
    model_id: str = Field(min_length=1)

    @field_validator("asset")
    @classmethod
    def asset_not_empty_string(cls, v: str | None) -> str | None:
        if v is not None and v == "":
            msg = "asset must be None or non-empty string, not empty string"
            raise ValueError(msg)
        return v

    @field_validator("model_id")
    @classmethod
    def model_id_no_paths_or_credentials(cls, v: str) -> str:
        if "/" in v:
            msg = "model_id must not contain file paths"
            raise ValueError(msg)
        return v


# Map from EventType to payload class
PAYLOAD_TYPE_MAP: dict[EventType, type[BaseModel]] = {
    EventType.TICK: Tick,
    EventType.ORDER_BOOK_UPDATE: OrderBookUpdate,
    EventType.TRADE: Trade,
    EventType.CANDLE: Candle,
    EventType.NEWS_ARTICLE: NewsArticle,
    EventType.SENTIMENT_SCORE: SentimentScore,
}


# --- Envelope ---


class MarketEvent(BaseModel):
    """Normalized envelope for all ingested data."""

    source: str = Field(min_length=1)
    asset: str | None = None
    timestamp: datetime
    event_type: EventType
    schema_version: str = "1.0.0"
    payload: dict[str, object]

    @field_validator("schema_version")
    @classmethod
    def valid_semver(cls, v: str) -> str:
        if not _SEMVER_RE.match(v):
            msg = f"schema_version must be semver (e.g. '1.0.0'), got '{v[:50]}'"
            raise ValueError(msg)
        return v

    @field_validator("timestamp")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        return to_utc(v)

    def validated_payload(self) -> BaseModel:
        """Parse and validate the payload dict against the expected type."""
        payload_cls = PAYLOAD_TYPE_MAP.get(self.event_type)
        if payload_cls is None:
            msg = f"Unknown event_type: {self.event_type}"
            raise ValueError(msg)
        return payload_cls.model_validate(self.payload)

    def to_redis_fields(self) -> dict[str, str]:
        """Serialize to flat key-value map for Redis Stream XADD."""
        return {
            "source": self.source,
            "asset": self.asset or "",
            "timestamp": self.timestamp.isoformat(),
            "event_type": self.event_type.value,
            "schema_version": self.schema_version,
            "payload": json.dumps(self.payload, default=str),
        }

    @classmethod
    def from_redis_fields(cls, fields: dict[str, str]) -> MarketEvent:
        """Deserialize from Redis Stream entry fields."""
        return cls(
            source=fields["source"],
            asset=fields["asset"] or None,
            timestamp=datetime.fromisoformat(fields["timestamp"]),
            event_type=EventType(fields["event_type"]),
            schema_version=fields["schema_version"],
            payload=json.loads(fields["payload"]),
        )
