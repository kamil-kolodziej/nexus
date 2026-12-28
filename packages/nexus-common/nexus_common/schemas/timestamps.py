"""Timestamp normalisation shared by the schemas."""

from __future__ import annotations

from datetime import UTC, datetime


def to_utc(value: datetime) -> datetime:
    """Convert to UTC; a naive value is taken as UTC.

    Raises ``ValueError`` (a validation error inside a validator) when the UTC value would be
    outside the range of ``datetime``.
    """
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    try:
        return value.astimezone(UTC)
    except OverflowError:
        raise ValueError(f"timestamp {value.isoformat()} is out of range in UTC") from None
