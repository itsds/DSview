"""
coinbase_rest.py

The one place backfill/ talks to Coinbase (Phase 5b): pages a market's
history from two public REST APIs (no key), yielding pages in the same
normalized columns as binance_rest.py (KLINE_COLUMNS, AGG_TRADE_COLUMNS),
so history_backfill.py and Bronze treat every exchange alike. Times in the
pages are Unix microseconds (`time_factor_us` 1): Coinbase's trades carry
them, and Bronze keeps them.

- `klines(product, start, end)`: 1-minute candles from Advanced Trade's
  public GET /api/v3/brokerage/market/products/{id}/candles, oldest first.
  Coinbase answers at most 349 candles a request, both ends included, and
  newest first; this asks for 300 at a time, five requests a day. A
  candle carries open, high, low, close and volume only: no trade count,
  quote volume or taker volume, so those columns are null (Bronze keeps
  them unknown, candles_1m's trade_count is NULL). Minutes without trades
  have no candle, as live makes none. **Used only beyond the trade
  days**: Coinbase's candles don't match its public trades. On Phase 5b's
  end-to-end run, BTC-USD's candles for 2026-12-03 had the open of the
  trades of the same minute on 59% of minutes, the high on 60%, the low
  on 48% and the close on 72% (volume nearly always equal; no clock
  offset explains it), while the live candles, from the WebSocket's
  trades, equalled those built from the REST trades on every whole
  minute. The same candles come from Coinbase Exchange's
  /products/{id}/candles. So within the days whose trades the backfill
  fetches, a Coinbase market's candles are built from them
  (`candles_from_trades`, trade_klines.py), as Kraken's are, and the chart,
  footprint and replay agree.
- `agg_trades(product, start, end)`: every trade from Coinbase Exchange's
  public GET /products/{id}/trades, oldest first. Each trade is its own
  row (an aggregate of one fill: first and last trade id are its own).
  Its `side` is the maker's (Coinbase's docs: "A buy side indicates a
  down-tick because the maker was a buy order"), flipped here to the
  taker's, DSView's everywhere. That API pages by trade id only, `after`
  an id giving the trades below it, newest first; a market's ids rise one
  by one. So a span's trades are found by id: its first trade at or after
  `start` and its first at or after `end` are searched for (interpolating
  on time, then halving; every probe is a one-trade request, remembered
  for the next search), and the ids between them read 1000 at a time.

Both APIs take 10 public requests a second per IP (15 in bursts); each
gets REQUEST_INTERVAL_SECONDS between requests, half that. Coinbase is
busy: BTC-USD traded about 1.5 million times a day over November 2026
(4.7 million on 2026-12-03, a volatile one: 17 minutes to fetch),
ETH-USD about 270,000 and SOL-USD about 160,000, so 30 days of the three
is about 57,000 trade pages, roughly three hours at that pace (measured
at Phase 5b's build). A rerun fetches only the days Bronze doesn't have;
`--trade-days` asks for fewer.

Author: @DS
"""

from __future__ import annotations

import bisect
import logging
from typing import Any, AsyncIterator, Dict, List, Mapping, Optional, Tuple

from config.settings import COINBASE_EXCHANGE_REST_URL, COINBASE_REST_URL

from binance_rest import Page
from exchange_rest import PoliteClient, epoch_us, parse_rfc3339

logger = logging.getLogger(__name__)

REQUEST_INTERVAL_SECONDS = 0.2  # 5 a second: half Coinbase's public limit
CANDLES_PER_REQUEST = 300  # Coinbase refuses a span of 350 candles or more
TRADES_PER_PAGE = 1000  # the most /trades returns
MINUTE_MS = 60_000

# Coinbase's maker side -> DSView's taker side.
_TAKER_SIDE = {"buy": "sell", "sell": "buy"}


class CoinbaseHistoryClient:
    """Pages Coinbase candles and trades. Use as an async context manager, or call close()."""

    exchange = "coinbase"
    time_factor_us = 1  # page times are Unix microseconds
    has_klines = True
    candles_from_trades = True  # within the trade days: see the module docstring
    sources = {
        "klines_1m": "coinbase-rest-candles-1m",
        "agg_trades": "coinbase-exchange-rest-trades",
        "trade_klines": "coinbase-exchange-rest-trades-1m",
    }

    def __init__(
        self,
        base_url: str = COINBASE_REST_URL,
        exchange_url: str = COINBASE_EXCHANGE_REST_URL,
        interval: Optional[float] = None,  # REQUEST_INTERVAL_SECONDS
        **retry: Any,
    ) -> None:
        interval = REQUEST_INTERVAL_SECONDS if interval is None else interval
        self._candles = PoliteClient("Coinbase", base_url, interval, **retry)
        self._trades = PoliteClient("Coinbase Exchange", exchange_url, interval, **retry)
        # Per product, every (trade id, time in µs) a search has seen, by id: the
        # next search starts from the tightest pair around its time.
        self._known: Dict[str, List[Tuple[int, int]]] = {}

    @property
    def requests(self) -> int:
        return self._candles.requests + self._trades.requests

    async def __aenter__(self) -> "CoinbaseHistoryClient":
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self.close()

    async def close(self) -> None:
        await self._candles.close()
        await self._trades.close()

    # ------------------------------------------------------------------ #
    # Candles
    # ------------------------------------------------------------------ #

    async def klines(self, product: str, start_ms: int, end_ms: int) -> AsyncIterator[Page]:
        """1m candles opening in [start_ms, end_ms), oldest first, a page at a time; KLINE_COLUMNS."""
        cursor = -(-start_ms // MINUTE_MS) * MINUTE_MS
        final = (end_ms - 1) // MINUTE_MS * MINUTE_MS  # the last minute that opens before end_ms
        while cursor <= final:
            last = min(cursor + (CANDLES_PER_REQUEST - 1) * MINUTE_MS, final)
            body = await self._candles.get_json(
                f"/api/v3/brokerage/market/products/{product}/candles",
                {"start": cursor // 1000, "end": last // 1000, "granularity": "ONE_MINUTE"},
            )
            rows = sorted(
                (c for c in body.get("candles", []) if cursor <= int(c["start"]) * 1000 <= last),
                key=lambda c: int(c["start"]),
            )
            if rows:
                yield self._kline_page(rows)
            cursor = last + MINUTE_MS

    def _kline_page(self, rows: List[Mapping[str, Any]]) -> Page:
        fetched = self._candles.now_ms() * 1000
        unknown = [None] * len(rows)
        return {
            "window_start": [int(row["start"]) * 1_000_000 for row in rows],
            "open": [str(row["open"]) for row in rows],
            "high": [str(row["high"]) for row in rows],
            "low": [str(row["low"]) for row in rows],
            "close": [str(row["close"]) for row in rows],
            "volume": [str(row["volume"]) for row in rows],
            "quote_volume": unknown,
            "trade_count": unknown,
            "taker_buy_volume": unknown,
            "taker_buy_quote_volume": unknown,
            "ingested_at": [fetched] * len(rows),
        }

    # ------------------------------------------------------------------ #
    # Trades
    # ------------------------------------------------------------------ #

    async def agg_trades(self, product: str, start_ms: int, end_ms: int) -> AsyncIterator[Page]:
        """Trades with start_ms <= time < end_ms, oldest first, a page at a time; AGG_TRADE_COLUMNS."""
        first = await self.first_id_at(product, start_ms * 1000)
        stop = await self.first_id_at(product, end_ms * 1000)
        cursor = first
        while cursor < stop:
            top = min(cursor + TRADES_PER_PAGE, stop)
            rows = await self._page_below(product, top, TRADES_PER_PAGE)
            page = sorted((t for t in rows if cursor <= int(t["trade_id"]) < top), key=lambda t: int(t["trade_id"]))
            if page:
                yield self._trade_page(page)
            cursor = top

    async def first_id_at(self, product: str, at_us: int) -> int:
        """The id of `product`'s first trade at or after `at_us` (Unix µs); the next id to come if there's none yet."""
        known = self._known.setdefault(product, [])
        newest_id, newest_us = await self._newest(product)
        if newest_us < at_us:
            return newest_id + 1
        # lo: a trade before at_us (id 0 standing for "before every trade");
        # hi: a trade at or after it. The answer is in (lo, hi].
        lo, lo_us = 0, None
        hi, hi_us = newest_id, newest_us
        for trade_id, time_us in known:  # by id, so by time
            if time_us < at_us:
                lo, lo_us = trade_id, time_us
                continue
            if trade_id < hi:
                hi, hi_us = trade_id, time_us
            break
        if lo_us is None:
            # Nothing seen before at_us yet: step back from hi, further each time.
            step = TRADES_PER_PAGE
            while True:
                probe = hi - step
                if probe < 1:
                    lo = 0
                    break
                probe_id, probe_us = await self._trade_at(product, probe)
                if probe_us < at_us:
                    lo, lo_us = probe_id, probe_us
                    break
                hi, hi_us = probe_id, probe_us
                step *= 8
        halve = False
        while hi - lo > 1:
            if lo_us is None or halve or hi_us == lo_us:
                guess = (lo + hi) // 2
            else:
                guess = lo + (at_us - lo_us) * (hi - lo) // (hi_us - lo_us)
            guess = min(max(guess, lo + 1), hi - 1)
            width = hi - lo
            probe_id, probe_us = await self._trade_at(product, guess)
            if probe_id <= lo:
                # Ids between lo and guess are missing: nothing to find there.
                lo = guess
            elif probe_us < at_us:
                lo, lo_us = probe_id, probe_us
            else:
                hi, hi_us = probe_id, probe_us
            # An interpolation that didn't halve the span is followed by a halving.
            halve = not halve and hi - lo > width // 2
        return hi

    async def _newest(self, product: str) -> Tuple[int, int]:
        [trade] = await self._trades.get_json(f"/products/{product}/trades", {"limit": 1})
        return self._remember(product, trade)

    async def _trade_at(self, product: str, trade_id: int) -> Tuple[int, int]:
        """The trade with id `trade_id` (or the newest one below it, if it's missing): (id, time in µs)."""
        rows = await self._page_below(product, trade_id + 1, 1)
        if not rows:
            return 0, -1  # nothing at or below the id: before every trade
        return self._remember(product, rows[0])

    async def _page_below(self, product: str, top: int, limit: int) -> List[Mapping[str, Any]]:
        return await self._trades.get_json(f"/products/{product}/trades", {"after": top, "limit": limit})

    def _remember(self, product: str, trade: Mapping[str, Any]) -> Tuple[int, int]:
        point = (int(trade["trade_id"]), epoch_us(parse_rfc3339(trade["time"])))
        known = self._known.setdefault(product, [])
        index = bisect.bisect_left(known, point)
        if index == len(known) or known[index] != point:
            known.insert(index, point)
        return point

    def _trade_page(self, rows: List[Mapping[str, Any]]) -> Page:
        fetched = self._trades.now_ms() * 1000
        ids = [int(row["trade_id"]) for row in rows]
        return {
            "agg_trade_id": ids,
            "event_time": [epoch_us(parse_rfc3339(row["time"])) for row in rows],
            "price": [str(row["price"]) for row in rows],
            "quantity": [str(row["size"]) for row in rows],
            "side": [_TAKER_SIDE[str(row["side"]).lower()] for row in rows],
            "first_trade_id": ids,
            "last_trade_id": ids,
            "is_best_match": [None] * len(rows),  # Binance's notion; Coinbase has none
            "ingested_at": [fetched] * len(rows),
        }
