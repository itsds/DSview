"""
history_backfill.py

The backfill job (Phase 3a in docs/ROADMAP.md): the history the live
pipeline never saw, fetched from Binance's REST API (binance_rest.py), so
the chart has something to show on 4h and 1D, Spark's EMA 200 can seed on
every timeframe, and the footprint (Phase 3b) and replay (Phase 4) have
trades to work from. Two lanes per symbol, as decided at kickoff:

- **Candles**: 1m klines from `--days` back (365 by default) into
  Postgres's candles_1m (candle_store.py: the exchange's candle wins over
  a live one for the same minute) and Bronze's `klines_1m`
  (bronze_files.py). About 530 requests a year, so a few minutes.
- **Trades**: aggTrades from `--trade-days` back (30 by default) into
  Bronze's `agg_trades`. Roughly a million a day for BTCUSDT, so this is
  the slow lane: ~1000 requests a day, several days fetched at once
  (`--concurrency`) under one request-weight budget. Each day then goes
  into footprint_1m as the volume footprint's history (Phase 3b,
  footprint_rows.py): buy and sell volume per $1 level per minute,
  replacing whatever the live footprint wrote for those minutes, as a
  candle does. Replay (Phase 4) will read them too.

**Every exchange** (Phase 5b): a symbol's history comes from its own
exchange (config/settings.py's catalogue), through a client that yields
the same normalized pages as Binance's: coinbase_rest.py (a year of 1m
candles, without trade counts, and 30 days of trades) and kraken_rest.py
(30 days of trades; its API keeps only 12 hours of candles). For the days
whose trades it fetches, a Coinbase or Kraken market's candles are built
from those trades (`candles_from_trades`, trade_klines.py), as the live
pipeline builds them: Coinbase's own candles don't match its public
trades (Phase 5b's end-to-end run found a minute's open, high, low or
close off on about half its BTC-USD minutes, while its live candles and
the ones built from its REST trades agreed), so they're used only beyond
the trade days, and a Kraken market has candles only where it has trades.
Exchanges run at once, each at its own pace, their symbols one after
another; one exchange failing doesn't stop the others, and the run fails
once they're all done.

Both work a UTC day at a time, newest day first, so an interrupted run has
already landed the days that matter most. They stop at the minute that
closed SETTLE_MINUTES ago, by when the live pipeline has finished that
minute too (its watermark is 10 s), so the two never race over it.

**Safe to rerun.** Every Bronze day file records the span it covers and is
replaced whole (bronze_files.py), so a rerun skips the trade days it
already has and refetches only today's. A day already in Bronze isn't
refetched either: its candles are reloaded from its file into candles_1m
and its trades' footprint into footprint_1m, which costs no writes when
the rows are already there (unchanged rows are not rewritten), and
restores them if a table was emptied. No run adds a duplicate row.

**Indicators.** If any candle was inserted or changed, the symbol's
revision in candle_revisions is bumped as the run ends (even an
interrupted one), and the live indicator job rebuilds that symbol from
candles_1m on its next micro-batch, with no restart: no checkpoint to
delete. `--rebuild-indicators-only` asks for that rebuild without fetching
anything. Gold is untouched: Gold's candles and indicators are what the
live stream finalized; filling Gold from Bronze's history belongs with
replay (Phase 4).

Run from backfill/, with the repo root on PYTHONPATH, while the dev stack
is up (it needs Postgres; the Spark jobs can be running or not):

    cd backfill && python history_backfill.py                  # SYMBOLS: a year of candles, 30 days of trades
    python history_backfill.py --days 30 --trade-days 2        # less
    python history_backfill.py --symbol ETHUSDT --trade-days 0 # candles only, another symbol
    python history_backfill.py --symbol KRAKEN_BTCUSD          # one market of another exchange
    python history_backfill.py --rebuild-indicators-only

Author: @DS
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from contextlib import AsyncExitStack
from typing import Any, Awaitable, Callable, Dict, List, Mapping, Optional, Sequence

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from config.settings import (
    BINANCE_REST_URL,
    COINBASE_EXCHANGE_REST_URL,
    COINBASE_REST_URL,
    DATA_ROOT,
    KRAKEN_REST_URL,
    PIPELINE,
    SYMBOLS,
    footprint_step,
    instrument,
)

from binance_rest import WEIGHT_BUDGET_PER_MINUTE, BinanceError, BinanceHistoryClient, WeightBudget
from bronze_files import AGG_TRADES, KLINES, Dataset, covers, day_path, day_writer, page_table
from bronze_files import source as bronze_source
from candle_store import CandleStore, StoreError
from coinbase_rest import CoinbaseHistoryClient
from exchange_rest import ExchangeError
from footprint_rows import footprint_table
from kraken_rest import KrakenHistoryClient
from trade_klines import klines_from_trades

logger = logging.getLogger(__name__)

DEFAULT_CANDLE_DAYS = 365  # EMA 200 on 1D needs 200 days; a year leaves it seeded with room to scroll
DEFAULT_TRADE_DAYS = 30
DEFAULT_CONCURRENCY = 4  # trade days fetched at once; the weight budget, not this, sets the pace
SETTLE_MINUTES = 2
# aggTrades rows per Parquet row group: bounds memory to a few tens of MB
# per day in flight, however busy the day.
FLUSH_ROWS = 200_000

MINUTE_MS = 60_000
DAY_MS = 24 * 60 * MINUTE_MS

# A history client (binance_rest.py's, coinbase_rest.py's, kraken_rest.py's):
# `exchange`, `time_factor_us` (what its pages' times are in), whether it
# `has_klines` (and klines()), whether a trade day's candles are
# `candles_from_trades`, its Bronze `sources` names ("klines_1m",
# "agg_trades", "trade_klines": the candles built from its trades), and
# agg_trades(), each taking the exchange's own market id.
HistoryClient = Any


@dataclass(frozen=True)
class DaySpan:
    """One UTC day's share of a lane: [start_ms, end_ms), the whole day except for today's."""

    day: date
    start_ms: int
    end_ms: int


def settled_end(now: float) -> int:
    """Where a run stops (Unix ms, exclusive): the end of the last minute that closed SETTLE_MINUTES or more ago."""
    return (int(now) // 60 - SETTLE_MINUTES) * MINUTE_MS


def plan_days(days: int, end_ms: int) -> List[DaySpan]:
    """The UTC days covering `days` days back from end_ms, whole days from midnight, newest first."""
    if days <= 0:
        return []
    start = (end_ms - days * DAY_MS) // DAY_MS * DAY_MS
    spans = []
    while start < end_ms:
        spans.append(DaySpan(datetime.fromtimestamp(start / 1000, timezone.utc).date(), start, min(start + DAY_MS, end_ms)))
        start += DAY_MS
    return spans[::-1]


@dataclass
class SymbolResult:
    candle_days_fetched: int = 0
    candle_days_built: int = 0  # from the day's trades (candles_from_trades)
    candle_days_reloaded: int = 0
    candles_changed: int = 0
    oldest_change: Optional[datetime] = None
    trade_days_fetched: int = 0
    trade_days_skipped: int = 0
    trades: int = 0
    footprint_changed: int = 0
    revision: Optional[int] = None
    exchange: str = "binance"
    candles_from_trades: bool = False

    def add_changes(self, count: int, oldest: Optional[datetime]) -> None:
        self.candles_changed += count
        if oldest is not None and (self.oldest_change is None or oldest < self.oldest_change):
            self.oldest_change = oldest

    def summary(self, symbol: str) -> str:
        days = [f"{self.candle_days_fetched} fetched"]
        if self.candles_from_trades:
            days.append(f"{self.candle_days_built} built from its trades")
        days.append(f"{self.candle_days_reloaded} reloaded from Bronze")
        total = self.candle_days_fetched + self.candle_days_built + self.candle_days_reloaded
        candles = f"candles: {total} days ({', '.join(days)}), {self.candles_changed:,} rows inserted or changed"
        if self.oldest_change is not None:
            candles += f" (oldest {self.oldest_change:%Y-%m-%d %H:%M} UTC)"
        trades = (
            f"{'aggTrades' if self.exchange == 'binance' else 'trades'}: "
            f"{self.trade_days_fetched + self.trade_days_skipped} days "
            f"({self.trade_days_fetched} fetched, {self.trade_days_skipped} already in Bronze), "
            f"{self.trades:,} trades fetched, {self.footprint_changed:,} footprint rows inserted, changed or removed"
        )
        rebuild = (
            f"indicator rebuild requested (revision {self.revision})"
            if self.revision is not None
            else "indicators unchanged"
        )
        return f"{symbol} — {candles}; {trades}; {rebuild}"


async def _all_or_nothing(*coros: Awaitable[None]) -> None:
    """Run coros concurrently; the first failure (or our own cancellation) cancels the rest, then is raised."""
    tasks = [asyncio.ensure_future(coro) for coro in coros]
    if not tasks:
        return
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    for task in done:
        if not task.cancelled() and task.exception() is not None:
            raise task.exception()


async def _each(spans: Sequence[DaySpan], concurrency: int, work: Callable[[DaySpan], Awaitable[None]]) -> None:
    """Run `work` over the spans in order, at most `concurrency` at once; the first failure cancels the rest."""
    queue = list(spans)

    async def worker() -> None:
        while queue:
            await work(queue.pop(0))

    await _all_or_nothing(*(worker() for _ in range(min(concurrency, len(queue)))))


class HistoryBackfill:
    """One run: both lanes for each symbol, then the revision bump. history_backfill.main() wires it up."""

    def __init__(
        self,
        client: "HistoryClient | Mapping[str, HistoryClient]",  # one for every symbol, or one per exchange
        store: CandleStore,
        data_root: str = DATA_ROOT,
        concurrency: int = DEFAULT_CONCURRENCY,
        candle_concurrency: int = 2,  # a candle day is two requests: two days at once is plenty
    ) -> None:
        self._clients: Optional[Mapping[str, HistoryClient]] = client if isinstance(client, Mapping) else None
        self._client = None if isinstance(client, Mapping) else client
        self._store = store
        self._data_root = data_root
        self._concurrency = max(1, concurrency)
        self._candle_concurrency = max(1, candle_concurrency)
        self._store_lock = asyncio.Lock()  # one connection: one statement at a time

    def client_for(self, symbol: str) -> HistoryClient:
        if self._clients is None:
            return self._client
        exchange = instrument(symbol).exchange
        if exchange not in self._clients:
            raise ValueError(f"no history client for {exchange} ({symbol})")
        return self._clients[exchange]

    async def run(
        self, symbols: Sequence[str], candle_days: int, trade_days: int, end_ms: int, rebuild: bool = False
    ) -> Dict[str, SymbolResult]:
        """
        Backfill every symbol. Each exchange's symbols run one after
        another, the exchanges at once; one failing doesn't stop the
        others, and the first failure is raised once they're all done
        (the rest logged).
        """
        by_client: Dict[int, List[str]] = {}  # one client per exchange
        for symbol in symbols:
            by_client.setdefault(id(self.client_for(symbol)), []).append(symbol)
        results: Dict[str, SymbolResult] = {symbol: SymbolResult() for symbol in symbols}
        outcomes = await asyncio.gather(
            *(self._run_symbols(group, candle_days, trade_days, end_ms, rebuild, results) for group in by_client.values()),
            return_exceptions=True,
        )
        failures = [outcome for outcome in outcomes if isinstance(outcome, BaseException)]
        for failure in failures[1:]:
            logger.error("%s", failure)
        if failures:
            raise failures[0]
        return results

    async def _run_symbols(
        self,
        symbols: Sequence[str],
        candle_days: int,
        trade_days: int,
        end_ms: int,
        rebuild: bool,
        results: Dict[str, SymbolResult],
    ) -> None:
        for symbol in symbols:
            client = self.client_for(symbol)
            result = results[symbol]
            result.exchange = client.exchange
            result.candles_from_trades = client.candles_from_trades
            if not client.has_klines and candle_days > trade_days:
                logger.info(
                    "%s: candles come from %s's trades, so they cover the %d days of trades, not %d",
                    symbol, client.exchange.capitalize(), trade_days, candle_days,
                )
            trade_spans = plan_days(trade_days, end_ms)
            candle_spans = plan_days(candle_days, end_ms) if client.has_klines else []
            if client.candles_from_trades:  # a trade day's candles are built in _trade_day()
                trade_dates = {span.day for span in trade_spans}
                candle_spans = [span for span in candle_spans if span.day not in trade_dates]
            try:
                await _all_or_nothing(
                    _each(candle_spans, self._candle_concurrency, lambda span: self._candle_day(client, symbol, span, result)),
                    _each(trade_spans, self._concurrency, lambda span: self._trade_day(client, symbol, span, result)),
                )
            finally:
                # Changed rows are committed even if the run stopped halfway:
                # the indicators must hear about them either way.
                if result.candles_changed or rebuild:
                    async with self._store_lock:
                        result.revision = await asyncio.to_thread(
                            self._store.bump_revision, symbol, result.oldest_change
                        )
            logger.info("%s", result.summary(symbol))
        return results

    async def _upsert(self, symbol: str, table: pa.Table):
        async with self._store_lock:
            return await asyncio.to_thread(self._store.upsert_candles, symbol, table)

    async def _candle_day(self, client: HistoryClient, symbol: str, span: DaySpan, result: SymbolResult) -> None:
        path = day_path(self._data_root, KLINES, symbol, span.day)
        if covers(path, span.start_ms, span.end_ms):
            table = await asyncio.to_thread(pq.read_table, path)
            changed, oldest = await self._upsert(symbol, table)
            result.candle_days_reloaded += 1
            if changed:
                logger.info("%s candles %s: reloaded from Bronze, %d rows inserted or changed", symbol, span.day, changed)
        else:
            native = instrument(symbol).native_symbol
            tables = [
                page_table(KLINES, page, client.exchange, client.time_factor_us)
                async for page in client.klines(native, span.start_ms, span.end_ms)
            ]
            table = pa.concat_tables(tables) if tables else KLINES.schema.empty_table()
            # Postgres first: a day's Bronze file then also means its candles are in.
            changed, oldest = await self._upsert(symbol, table)
            await asyncio.to_thread(self._write_klines, symbol, span, table, _source(client, KLINES))
            result.candle_days_fetched += 1
            logger.info("%s candles %s: %d minutes, %d rows inserted or changed", symbol, span.day, table.num_rows, changed)
        result.add_changes(changed, oldest)

    def _write_klines(self, symbol: str, span: DaySpan, table: pa.Table, source: str) -> None:
        with day_writer(self._data_root, KLINES, symbol, span.day, span.start_ms, span.end_ms, source) as writer:
            writer.write(table)

    async def _trade_day(self, client: HistoryClient, symbol: str, span: DaySpan, result: SymbolResult) -> None:
        path = day_path(self._data_root, AGG_TRADES, symbol, span.day)
        if covers(path, span.start_ms, span.end_ms):
            result.trade_days_skipped += 1
        else:
            await self._fetch_trade_day(client, symbol, span, result)
        if client.candles_from_trades:
            await self._candles_from_trades(client, symbol, span, path, result)
        # From the day's file either way: a fetched day and one already in Bronze load alike.
        changed = await self._load_footprint(symbol, span, path)
        result.footprint_changed += changed
        if changed:
            logger.info("%s footprint %s: %d rows inserted, changed or removed", symbol, span.day, changed)

    async def _candles_from_trades(
        self, client: HistoryClient, symbol: str, span: DaySpan, trades_path, result: SymbolResult
    ) -> None:
        """
        A trade day's 1m candles built from its trades file (Coinbase's,
        Kraken's), as _candle_day() fetches Binance's. A klines file of the
        exchange's own candles for the day (an earlier run's, with fewer
        trade days) is replaced.
        """
        path = day_path(self._data_root, KLINES, symbol, span.day)
        made_from_trades = _trade_klines_source(client)
        if covers(path, span.start_ms, span.end_ms) and bronze_source(path) == made_from_trades:
            table = await asyncio.to_thread(pq.read_table, path)
            changed, oldest = await self._upsert(symbol, table)
            result.candle_days_reloaded += 1
        else:
            def build() -> pa.Table:
                trades = _in_span(pq.read_table(trades_path), span)
                return klines_from_trades(trades, client.exchange)

            table = await asyncio.to_thread(build)
            changed, oldest = await self._upsert(symbol, table)
            await asyncio.to_thread(self._write_klines, symbol, span, table, made_from_trades)
            result.candle_days_built += 1
        if changed:
            logger.info("%s candles %s: %d minutes from trades, %d rows inserted or changed", symbol, span.day, table.num_rows, changed)
        result.add_changes(changed, oldest)

    async def _load_footprint(self, symbol: str, span: DaySpan, path) -> int:
        def rows() -> pa.Table:
            trades = pq.read_table(path, columns=["event_time", "price", "quantity", "side"])
            return footprint_table(_in_span(trades, span), footprint_step(symbol))

        table = await asyncio.to_thread(rows)
        async with self._store_lock:
            return await asyncio.to_thread(self._store.replace_footprint, symbol, span.start_ms, span.end_ms, table)

    async def _fetch_trade_day(self, client: HistoryClient, symbol: str, span: DaySpan, result: SymbolResult) -> None:
        started = time.monotonic()
        native = instrument(symbol).native_symbol
        with day_writer(
            self._data_root, AGG_TRADES, symbol, span.day, span.start_ms, span.end_ms, _source(client, AGG_TRADES)
        ) as writer:
            pending: List[pa.Table] = []
            buffered = 0
            async for page in client.agg_trades(native, span.start_ms, span.end_ms):
                pending.append(page_table(AGG_TRADES, page, client.exchange, client.time_factor_us))
                buffered += pending[-1].num_rows
                if buffered >= FLUSH_ROWS:
                    await asyncio.to_thread(writer.write, pa.concat_tables(pending))
                    pending, buffered = [], 0
            if pending:
                await asyncio.to_thread(writer.write, pa.concat_tables(pending))
        result.trade_days_fetched += 1
        result.trades += writer.rows
        logger.info("%s %s %s: %s trades in %.0f s", symbol, _trades_name(client), span.day, f"{writer.rows:,}", time.monotonic() - started)


def _source(client: HistoryClient, dataset: Dataset) -> str:
    return client.sources.get(dataset.name) or dataset.source


def _trade_klines_source(client: HistoryClient) -> str:
    """The `dsview.source` of a klines_1m file built from the client's trades."""
    return client.sources.get("trade_klines") or f"{_source(client, AGG_TRADES)}-1m"


def _trades_name(client: HistoryClient) -> str:
    return "aggTrades" if client.exchange == "binance" else "trades"


def _in_span(trades: pa.Table, span: DaySpan) -> pa.Table:
    """A day file's trades within `span`: a file can cover more than a run's span (an earlier run went further, --until)."""
    in_span = pc.and_(
        pc.greater_equal(trades["event_time"], pa.scalar(span.start_ms * 1000, pa.timestamp("us", tz="UTC"))),
        pc.less(trades["event_time"], pa.scalar(span.end_ms * 1000, pa.timestamp("us", tz="UTC"))),
    )
    return trades.filter(in_span)


def _parse_until(text: str) -> float:
    moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.timestamp()


# Each exchange's history client, from the command line's arguments.
_CLIENTS: Dict[str, Callable[[argparse.Namespace], HistoryClient]] = {
    "binance": lambda args: BinanceHistoryClient(BINANCE_REST_URL, budget=WeightBudget(args.weight_budget)),
    "coinbase": lambda args: CoinbaseHistoryClient(COINBASE_REST_URL, COINBASE_EXCHANGE_REST_URL),
    "kraken": lambda args: KrakenHistoryClient(KRAKEN_REST_URL),
}


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Backfill history from each symbol's exchange (Binance, Coinbase, Kraken): candles_1m + Bronze klines, "
        "Bronze trades + footprint_1m"
    )
    parser.add_argument("--symbol", action="append", dest="symbols", help=f"repeatable; default: SYMBOLS ({', '.join(SYMBOLS)})")
    parser.add_argument("--days", type=int, default=DEFAULT_CANDLE_DAYS, help="days of 1m candles (default %(default)s)")
    parser.add_argument("--trade-days", type=int, default=DEFAULT_TRADE_DAYS, help="days of aggTrades (default %(default)s)")
    parser.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY, help="trade days fetched at once (default %(default)s)")
    parser.add_argument(
        "--weight-budget", type=int, default=WEIGHT_BUDGET_PER_MINUTE,
        help="Binance request weight per minute to stay under (default %(default)s; Binance allows 6000)",
    )
    parser.add_argument("--until", help="stop here instead of now (ISO 8601, UTC unless it says otherwise)")
    parser.add_argument(
        "--rebuild-indicators-only", action="store_true",
        help="fetch nothing; make the live indicator job rebuild each symbol from candles_1m",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if not PIPELINE.is_live:
        # The exchange's history is live's; a replay seeds its own from it (replay/).
        parser.error(f"the backfill fills the live pipeline only (DSVIEW_PIPELINE is {PIPELINE.name!r})")

    symbols = [s.upper() for s in (args.symbols or SYMBOLS)]
    if args.rebuild_indicators_only:
        args.days = args.trade_days = 0
    end_ms = settled_end(_parse_until(args.until) if args.until else time.time())

    exchanges = {instrument(symbol).exchange for symbol in symbols}
    unknown = exchanges - set(_CLIENTS)
    if unknown:
        parser.error(f"no history client for {', '.join(sorted(unknown))}")

    async def run() -> None:
        store = CandleStore()
        try:
            async with AsyncExitStack() as stack:
                clients = {}
                for exchange in sorted(exchanges):
                    clients[exchange] = await stack.enter_async_context(_CLIENTS[exchange](args))
                backfill = HistoryBackfill(clients, store, data_root=DATA_ROOT, concurrency=args.concurrency)
                started = time.monotonic()
                try:
                    await backfill.run(symbols, args.days, args.trade_days, end_ms, rebuild=args.rebuild_indicators_only)
                finally:
                    for exchange, client in clients.items():
                        if client.requests:
                            logger.info(
                                "%s: %s requests in %.0f s",
                                exchange.capitalize(), f"{client.requests:,}", time.monotonic() - started,
                            )
        finally:
            store.close()

    end_text = datetime.fromtimestamp(end_ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    logger.info(
        "Backfilling %s up to %s: %d days of candles, %d days of aggTrades", ", ".join(symbols), end_text, args.days, args.trade_days
    )
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        logger.warning("Interrupted. Every finished day is kept; rerun to fetch the rest.")
        return 130
    except (BinanceError, ExchangeError) as exc:
        logger.error("%s. Every finished day is kept; rerun to fetch the rest.", exc)
        return 1
    except StoreError as exc:
        logger.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
