"""
timestamps.py

RFC 3339 timestamps as exchanges write them, to aware UTC datetimes.

Python 3.10's datetime.fromisoformat() (CI's Python) takes neither a `Z`
suffix nor a fraction of other than 3 or 6 digits, and Coinbase drops a
time's trailing zeros ("...13.89152Z", "...13.9Z"), so its trades carry
anything from no fraction to six digits; Kraken writes six. A fraction
longer than six digits is cut to microseconds, Python's (and Spark's)
precision, never rounded, so a trade can't move into the next
microsecond, or the next minute.

Author: @DS
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone

_RFC3339 = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(?:([Zz])|([+-])(\d{2}):(\d{2}))$"
)


def parse_rfc3339(text: str) -> datetime:
    """`text` as an aware datetime in UTC; ValueError if it isn't RFC 3339 with a zone."""
    match = _RFC3339.match(text.strip())
    if match is None:
        raise ValueError(f"not an RFC 3339 timestamp with a time zone: {text!r}")
    year, month, day, hour, minute, second, fraction, zulu, sign, offset_h, offset_m = match.groups()
    micro = int((fraction or "")[:6].ljust(6, "0"))
    moment = datetime(int(year), int(month), int(day), int(hour), int(minute), int(second), micro, tzinfo=timezone.utc)
    if not zulu:
        offset = timedelta(hours=int(offset_h), minutes=int(offset_m))
        moment -= offset if sign == "+" else -offset
    return moment
