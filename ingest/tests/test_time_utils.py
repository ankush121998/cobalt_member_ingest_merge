from __future__ import annotations

from datetime import datetime, timezone

import pytest

from ingest.time_utils import TimestampParseError, parse_to_utc


def test_parse_to_utc_normalizes_mixed_offsets() -> None:
    est = parse_to_utc("2026-12-20T09:00:00-05:00")
    ist = parse_to_utc("2026-12-20T19:30:00+05:30")
    zulu = parse_to_utc("2026-12-20T14:00:00Z")

    expected = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    assert est == expected
    assert ist == expected
    assert zulu == expected


def test_parse_to_utc_rejects_naive_timestamp() -> None:
    with pytest.raises(TimestampParseError):
        parse_to_utc("2026-12-20T14:00:00")


def test_parse_to_utc_rejects_invalid_and_empty() -> None:
    with pytest.raises(TimestampParseError):
        parse_to_utc("")
    with pytest.raises(TimestampParseError):
        parse_to_utc("not-a-timestamp")
