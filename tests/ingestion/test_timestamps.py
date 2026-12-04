"""Tests for ingestion/timestamps.py: exchanges' RFC 3339 times to aware UTC."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from timestamps import parse_rfc3339


@pytest.mark.parametrize(
    "text, micro",
    [
        # Coinbase drops trailing zeros: every length from none to six digits.
        ("2026-12-03T16:34:13Z", 0),
        ("2026-12-03T16:34:13.9Z", 900_000),
        ("2026-12-03T16:34:13.89Z", 890_000),
        ("2026-12-03T16:34:13.8915Z", 891_500),
        ("2026-12-03T16:34:13.89152Z", 891_520),
        ("2026-12-03T16:34:13.891520Z", 891_520),
        # Coinbase's message timestamps carry nanoseconds: cut, never rounded up.
        ("2026-12-03T16:34:13.999999999Z", 999_999),
    ],
)
def test_every_fraction_length_reads_to_the_microsecond(text, micro):
    assert parse_rfc3339(text) == datetime(2026, 12, 3, 16, 34, 13, micro, tzinfo=timezone.utc)


def test_an_offset_is_converted_to_utc():
    assert parse_rfc3339("2026-12-03T22:04:13.5+05:30") == datetime(2026, 12, 3, 16, 34, 13, 500_000, tzinfo=timezone.utc)
    assert parse_rfc3339("2026-12-03T11:34:13-05:00") == datetime(2026, 12, 3, 16, 34, 13, tzinfo=timezone.utc)


@pytest.mark.parametrize("text", ["2026-12-03T16:34:13", "2026-12-03 16:34", "1796315760", ""])
def test_anything_without_a_zone_is_refused(text):
    with pytest.raises(ValueError):
        parse_rfc3339(text)
