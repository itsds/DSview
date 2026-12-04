"""
exchange_rest.py

What coinbase_rest.py and kraken_rest.py share (Phase 5b): a polite GET
against an exchange's public REST API, and the errors that end a run.
Binance's client keeps its own (binance_rest.py): its limit is request
weight per minute, reported back on every response, which neither of
these exchanges has.

**Pace.** Coinbase and Kraken limit public requests per IP by rate, not
weight: Coinbase 10 a second (15 in bursts), Kraken about one a second.
So every request first waits its turn at a `Pacer`, shared by all of a
client's concurrent requests: at most one request starts per `interval`.
A rate-limit answer (HTTP 429, or Kraken's "Too many requests" in an HTTP
200) pauses every request for its Retry-After, or a minute, and isn't a
failed attempt.

**Failures.** A network error, a timeout or a 5xx is retried with backoff,
1 s doubling to 30 s, MAX_ATTEMPTS times in all, then ExchangeUnavailable
ends the run. Any other 4xx is ExchangeRequestError at once, with the
exchange's own message: retrying can't fix the request (an unknown
market, say). The backfill keeps every finished day either way and is
safe to rerun.

`parse_rfc3339()` is ingestion/timestamps.py's, copied rather than shared:
backfill/ doesn't import from ingestion/, and it's ten lines.

Author: @DS
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Callable, Mapping, Optional

import httpx

logger = logging.getLogger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)  # httpx logs every request at INFO

MAX_ATTEMPTS = 8
BACKOFF_INITIAL_SECONDS = 1.0
BACKOFF_MAX_SECONDS = 30.0
REQUEST_TIMEOUT_SECONDS = 30.0
DEFAULT_RETRY_AFTER_SECONDS = 60.0  # if a rate-limit answer doesn't say


class ExchangeError(RuntimeError):
    """A request an exchange didn't answer with data."""


class ExchangeRequestError(ExchangeError):
    """A 4xx other than 429: the request itself is wrong (an unknown market, say)."""


class ExchangeUnavailable(ExchangeError):
    """No good answer after MAX_ATTEMPTS: the exchange (or the network) is down."""


class RateLimited(Exception):
    """Raised by a client's `check` for a rate-limit answer that came as data (Kraken's)."""


class TryAgain(Exception):
    """Raised by a client's `check` for an outage answer that came as data: retried with backoff, as a 5xx."""


class Pacer:
    """At most one request start per `interval` seconds, across every caller; pause() holds them all back."""

    def __init__(self, interval: float, clock: Callable[[], float] = time.time, sleep: Callable[[float], Any] = asyncio.sleep) -> None:
        self.interval = interval
        self._clock = clock
        self._sleep = sleep
        self._lock = asyncio.Lock()
        self._next = 0.0

    async def acquire(self) -> None:
        async with self._lock:  # one waiter at a time, first come first served
            wait = self._next - self._clock()
            if wait > 0:
                await self._sleep(wait)
            self._next = max(self._next, self._clock()) + self.interval

    def pause(self, seconds: float) -> None:
        self._next = max(self._next, self._clock() + seconds)


class PoliteClient:
    """GETs JSON from one exchange's public REST API, paced and retried. Use as an async context manager."""

    def __init__(
        self,
        name: str,
        base_url: str,
        interval: float,
        max_attempts: int = MAX_ATTEMPTS,
        backoff_initial: float = BACKOFF_INITIAL_SECONDS,
        backoff_max: float = BACKOFF_MAX_SECONDS,
        request_timeout: float = REQUEST_TIMEOUT_SECONDS,
        sleep: Callable[[float], Any] = asyncio.sleep,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.name = name
        self.pacer = Pacer(interval, clock=clock, sleep=sleep)
        self._http = httpx.AsyncClient(base_url=base_url.rstrip("/"), timeout=request_timeout)
        self._max_attempts = max_attempts
        self._backoff_initial = backoff_initial
        self._backoff_max = backoff_max
        self._sleep = sleep
        self._clock = clock
        self.requests = 0  # made so far, for the run's summary

    async def __aenter__(self) -> "PoliteClient":
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self.close()

    async def close(self) -> None:
        await self._http.aclose()

    def now_ms(self) -> int:
        return int(self._clock() * 1000)

    async def get_json(self, path: str, params: Mapping[str, Any], check: Optional[Callable[[Any], None]] = None) -> Any:
        """
        The JSON body of a 200 for GET `path`, every number in it a Decimal
        or an int. For an answer that came in a 200 but isn't data,
        `check(body)` raises RateLimited (paused and retried, as a 429),
        TryAgain (retried with backoff, as a 5xx) or ExchangeRequestError.
        """
        delay = self._backoff_initial
        attempt = 0
        while True:
            await self.pacer.acquire()
            self.requests += 1
            try:
                response = await self._http.get(path, params=params)
            except httpx.TransportError as exc:  # connection errors and timeouts alike
                problem = type(exc).__name__
            else:
                status = response.status_code
                if status == 200:
                    # Decimal for every JSON number: Kraken's trade times carry
                    # more digits than a float holds.
                    body = json.loads(response.content, parse_float=Decimal)
                    try:
                        if check is not None:
                            check(body)
                        return body
                    except RateLimited as exc:
                        self._rate_limited(None, str(exc))
                        continue
                    except TryAgain as exc:
                        problem = str(exc)
                elif status == 429:
                    self._rate_limited(_retry_after(response), "HTTP 429")
                    continue  # the exchange named the wait; not a failed attempt
                elif 400 <= status < 500:
                    raise ExchangeRequestError(f"{self.name} refused {path} (HTTP {status}): {_error_message(response)}")
                else:
                    problem = f"HTTP {status}"
            attempt += 1
            if attempt >= self._max_attempts:
                raise ExchangeUnavailable(f"{self.name}: {path}: {problem}, {attempt} attempts in a row")
            logger.warning("%s: %s on %s; retrying in %.0f s", self.name, problem, path, delay)
            await self._sleep(delay)
            delay = min(delay * 2, self._backoff_max)

    def _rate_limited(self, retry_after: Optional[float], what: str) -> None:
        wait = retry_after or DEFAULT_RETRY_AFTER_SECONDS
        logger.warning("%s: rate limited (%s); pausing every request for %.0f s", self.name, what, wait)
        self.pacer.pause(wait)


def _retry_after(response: httpx.Response) -> Optional[float]:
    try:
        return float(response.headers["Retry-After"])
    except (KeyError, ValueError):
        return None


def _error_message(response: httpx.Response) -> str:
    try:
        body = response.json()
    except ValueError:
        return response.text[:200]
    if isinstance(body, dict):
        for key in ("message", "error_details", "error"):
            if body.get(key):
                return str(body[key])[:200]
    return str(body)[:200]


_RFC3339 = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})[Tt ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(?:([Zz])|([+-])(\d{2}):(\d{2}))$"
)


def parse_rfc3339(text: str) -> datetime:
    """`text` as an aware UTC datetime, its fraction cut (never rounded) to microseconds."""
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


def epoch_us(moment: datetime) -> int:
    """An aware datetime as Unix microseconds, exactly (no float on the way)."""
    delta = moment - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
