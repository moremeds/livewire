"""Shared calendar conversion for Massive aggregate timestamps."""

from __future__ import annotations

from datetime import UTC, date, datetime


def massive_timestamp_to_trade_date(timestamp: datetime) -> date:
    """Read a Massive daily session label, not an intraday event time.

    Both the 02:00 UTC windows and the older New York midnight/close
    windows carry the session in the UTC date.
    """
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise ValueError("Massive timestamp must be timezone-aware")
    return timestamp.astimezone(UTC).date()
