"""
kraken_rest.py

The one place backfill/ talks to Kraken (Phase 5b): pages a market's
trades from its public REST API (no key), in the same normalized columns
as binance_rest.py (AGG_TRADE_COLUMNS), times in Unix microseconds
(`time_factor_us` 1).

- `agg_trades(pair, start, end)`: every trade from GET /0/public/Trades,
  oldest first, 1000 a request. Each trade is its own row (an aggregate of
  one fill). Kraken's `side` is the taker's, DSView's own (checked on its
  history at Phase 5b's kickoff: every sweep marked "b" rose, every "s"
  fell). Pages follow on by time: `since` is a time in nanoseconds,
  inclusive, and each answer's `last` the time of its last trade, so the
  next page starts with that trade again; ids, which rise one by one per
  market, drop the repeat. Times come as numbers with more digits than a
  float holds ("1796056580.5116198"), read as Decimal and cut to
  microseconds.
- **No `klines()`.** Kraken's OHLC endpoint keeps only the last 720
  entries (12 hours of 1-minute candles), so a Kraken market's candles are
  built from its trades (`candles_from_trades`: trade_klines.py), for the
  days whose trades the backfill fetches (Phase 5b's kickoff decision 3).

Errors come in an HTTP 200, as `{"error": [...]}`: "Too many requests" and
"Rate limit exceeded" pause every request (as a 429), "EService:" ones
(unavailable, busy) are retried with backoff (as a 5xx), and anything else,
an unknown pair say, ends the run.

Kraken asks for about a second between public requests (its guide on
historical data); REQUEST_INTERVAL_SECONDS. BTC/USD traded about 180,000
times a day over November 2026, ETH/USD about 55,000 and SOL/USD about
40,000, so 30 days of the three is about 8,000 requests, two and a bit
hours (measured at Phase 5b's build), alongside Coinbase's, which take
longer.

Author: @DS
"""

from __future__ import annotations

import logging
from decimal import Decimal
from typing import Any, AsyncIterator, List, Optional, Sequence

from config.settings import KRAKEN_REST_URL

from binance_rest import Page
from exchange_rest import ExchangeRequestError, PoliteClient, RateLimited, TryAgain

logger = logging.getLogger(__name__)

REQUEST_INTERVAL_SECONDS = 1.0
TRADES_PER_PAGE = 1000
_SIDES = {"b": "buy", "s": "sell"}


def _check(body: Any) -> None:
    errors: List[str] = [str(e) for e in body.get("error", [])] if isinstance(body, dict) else []
    if not errors:
        return
    text = "; ".join(errors)
    if any("Too many requests" in e or "Rate limit" in e for e in errors):
        raise RateLimited(text)
    if any(e.startswith("EService:") or e.startswith("EGeneral:Temporary") for e in errors):
        raise TryAgain(text)
    raise ExchangeRequestError(f"Kraken refused the request: {text}")


def _time_us(value: Any) -> int:
    """Kraken's trade time (seconds, as a Decimal or a number) as Unix µs, cut, never rounded."""
    return int(Decimal(str(value)) * 1_000_000)


class KrakenHistoryClient:
    """Pages Kraken trades. Use as an async context manager, or call close()."""

    exchange = "kraken"
    time_factor_us = 1  # page times are Unix microseconds
    has_klines = False
    candles_from_trades = True
    sources = {"agg_trades": "kraken-rest-trades", "trade_klines": "kraken-rest-trades-1m"}

    def __init__(
        self,
        base_url: str = KRAKEN_REST_URL,
        interval: Optional[float] = None,  # REQUEST_INTERVAL_SECONDS
        **retry: Any,
    ) -> None:
        self._http = PoliteClient("Kraken", base_url, REQUEST_INTERVAL_SECONDS if interval is None else interval, **retry)

    @property
    def requests(self) -> int:
        return self._http.requests

    async def __aenter__(self) -> "KrakenHistoryClient":
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self.close()

    async def close(self) -> None:
        await self._http.close()

    async def klines(self, pair: str, start_ms: int, end_ms: int) -> AsyncIterator[Page]:
        raise NotImplementedError("Kraken keeps only 12 hours of 1-minute candles: they're built from trades (trade_klines.py)")
        yield  # pragma: no cover (makes this an async generator)

    async def agg_trades(self, pair: str, start_ms: int, end_ms: int) -> AsyncIterator[Page]:
        """Trades with start_ms <= time < end_ms, oldest first, a page at a time; AGG_TRADE_COLUMNS."""
        since = start_ms * 1_000_000  # ns
        last_id: Optional[int] = None
        while True:
            body = await self._http.get_json("/0/public/Trades", {"pair": pair, "since": since, "count": TRADES_PER_PAGE}, check=_check)
            result = body["result"]
            rows: Sequence[Sequence[Any]] = next(value for key, value in result.items() if key != "last")
            fresh = [row for row in rows if last_id is None or int(row[6]) > last_id]
            if not fresh:
                if len(rows) < TRADES_PER_PAGE:
                    return  # only the trade `since` repeats: caught up with the present
                # A whole page of trades already seen, all at `since`: can't page past them by time.
                logger.warning("Kraken %s: over %d trades at one instant; some may be missing", pair, TRADES_PER_PAGE)
                since += 1
                continue
            page = [row for row in fresh if start_ms * 1000 <= _time_us(row[2]) < end_ms * 1000]
            if page:
                yield self._trade_page(page)
            last_id = int(fresh[-1][6])
            if _time_us(fresh[-1][2]) >= end_ms * 1000:
                return  # past the span
            since = max(int(result["last"]), since)

    def _trade_page(self, rows: Sequence[Sequence[Any]]) -> Page:
        # [price, volume, time, "b"/"s", "m"/"l", misc, trade id]
        fetched = self._http.now_ms() * 1000
        ids = [int(row[6]) for row in rows]
        return {
            "agg_trade_id": ids,
            "event_time": [_time_us(row[2]) for row in rows],
            "price": [str(row[0]) for row in rows],
            "quantity": [str(row[1]) for row in rows],
            "side": [_SIDES[str(row[3])] for row in rows],
            "first_trade_id": ids,
            "last_trade_id": ids,
            "is_best_match": [None] * len(rows),  # Binance's notion; Kraken has none
            "ingested_at": [fetched] * len(rows),
        }
