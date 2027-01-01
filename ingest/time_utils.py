from __future__ import annotations

from datetime import datetime, timezone
from typing import Union


class TimestampParseError(ValueError):
    """Raised when an incoming event timestamp is missing, naive, or invalid ISO-8601."""


def parse_to_utc(value: Union[str, datetime]) -> datetime:
    """
    Parse an ISO-8601 timestamp with mixed timezone offsets (e.g. -05:00, +05:30, Z)
    and normalize strictly to a timezone-aware UTC datetime.

    Naive timestamps (without timezone offset) are rejected so ordering bugs
    cannot slip silently into event-time merge comparisons.
    """
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, str):
        raw = value.strip()
        if not raw:
            raise TimestampParseError("Timestamp string is empty.")
        if raw.endswith("Z") or raw.endswith("z"):
            raw = raw[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(raw)
        except ValueError as exc:
            raise TimestampParseError("Invalid ISO-8601 timestamp format.") from exc
    else:
        raise TimestampParseError("Timestamp must be an ISO-8601 string or datetime.")

    if dt.tzinfo is None or dt.utcoffset() is None:
        raise TimestampParseError("Timestamp must include an explicit timezone offset.")

    return dt.astimezone(timezone.utc)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)
