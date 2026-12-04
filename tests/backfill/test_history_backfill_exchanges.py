"""
Tests for backfill/history_backfill.py with more exchanges (Phase 5b): a
Coinbase market's candles (its own beyond the trade days, built from its
trades within them) and trades, a Kraken market's trades and the candles
built from them, each from its own client against the fake (which answers
all three exchanges), and exchanges running side by side without one's
failure stopping another's.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pyarrow.parquet as pq
import pytest

import coinbase_rest
import history_backfill
import kraken_rest
from binance_rest import BinanceHistoryClient, WeightBudget
from bronze_files import AGG_TRADES, KLINES, coverage, day_path
from candle_store import CandleStore
from coinbase_rest import CoinbaseHistoryClient
from config import settings
from config.settings import Instrument
from exchange_rest import ExchangeUnavailable
from fake_binance import KRAKEN_TRADES_PATH, MINUTE_MS, coinbase_time_us, kraken_time_ns
from history_backfill import DAY_MS, HistoryBackfill, plan_days
from kraken_rest import KrakenHistoryClient

DAY = int(datetime(2026, 3, 2, tzinfo=timezone.utc).timestamp() * 1000)
END = DAY + 2 * DAY_MS + 90 * MINUTE_MS


def utc(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, timezone.utc)


@pytest.fixture
def store(postgres_schema):
    store = CandleStore()
    try:
        yield store
    finally:
        store.close()


@pytest.fixture
def coinbase_market(symbol, monkeypatch):
    """A Coinbase market of the test's own: (DSView symbol, Coinbase product id)."""
    market, product = f"CB_{symbol[:-4]}USD", f"{symbol[:-4]}-USD"
    monkeypatch.setitem(
        settings.INSTRUMENTS, market, Instrument(market, "coinbase", symbol[:-4], "USD", 2, Decimal("1"), product, "BTCUSDT")
    )
    return market, product


@pytest.fixture
def kraken_market(symbol, monkeypatch):
    """A Kraken market of the test's own: (DSView symbol, Kraken pair)."""
    market, pair = f"KR_{symbol[:-4]}USD", f"{symbol[:-4]}/USD"
    monkeypatch.setitem(
        settings.INSTRUMENTS, market, Instrument(market, "kraken", symbol[:-4], "USD", 2, Decimal("1"), pair, "BTCUSDT")
    )
    return market, pair


@pytest.fixture
def clients(fake_binance, fake_time):
    """Every exchange's history client against the fake, on the fake clock."""
    return {
        "binance": BinanceHistoryClient(
            fake_binance.url,
            budget=WeightBudget(wall_clock=fake_time.clock, sleep=fake_time.sleep),
            sleep=fake_time.sleep,
            clock=fake_time.clock,
            max_attempts=2,
        ),
        "coinbase": CoinbaseHistoryClient(fake_binance.url, fake_binance.url, sleep=fake_time.sleep, clock=fake_time.clock),
        "kraken": KrakenHistoryClient(fake_binance.url, sleep=fake_time.sleep, clock=fake_time.clock, max_attempts=2),
    }


@pytest.fixture
async def run(clients, store, tmp_path):
    async def run_backfill(symbols, candle_days=2, trade_days=1, end_ms=END):
        backfill = HistoryBackfill(clients, store, data_root=str(tmp_path))
        return await backfill.run(symbols, candle_days, trade_days, end_ms)

    try:
        yield run_backfill
    finally:
        for client in clients.values():
            await client.close()


def at_us(micros: int) -> datetime:
    return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=micros)


def stored_candles(pg, symbol):
    return pg.execute("SELECT * FROM candles_1m WHERE symbol = %s ORDER BY window_start", (symbol,)).fetchall()


def stored_footprint(pg, symbol):
    rows = pg.execute(
        "SELECT window_start, price, buy_volume, sell_volume FROM footprint_1m WHERE symbol = %s", (symbol,)
    ).fetchall()
    return {(row["window_start"], row["price"]): (row["buy_volume"], row["sell_volume"]) for row in rows}


def expected_footprint(trades, step=Decimal(1)):
    levels = {}
    for trade in trades:
        price = Decimal(trade["p"])
        key = (utc(trade["T"] // MINUTE_MS * MINUTE_MS), price // step * step)
        buy, sell = levels.get(key, (Decimal(0), Decimal(0)))
        quantity = Decimal(trade["q"])
        levels[key] = (buy, sell + quantity) if trade["m"] else (buy + quantity, sell)
    return levels


def source_of(path):
    return pq.read_schema(path).metadata[b"dsview.source"].decode()


async def test_a_coinbase_market_gets_its_candles_and_trades_from_coinbase(run, fake_binance, pg, coinbase_market, tmp_path):
    market, product = coinbase_market
    result = (await run([market]))[market]

    # Coinbase's own candles for the first day; the two trade days' built from their trades.
    klines = [k for k in fake_binance.market.klines_between(product, DAY, END) if k[8]]
    rows = stored_candles(pg, market)
    assert len(rows) == len(klines) == 2 * 1440 + 90
    for row, kline in zip(rows, klines):
        assert row["window_start"] == utc(kline[0])
        assert [row["open"], row["high"], row["low"], row["close"], row["volume"]] == [Decimal(v) for v in kline[1:6]]
        from_trades = kline[0] >= DAY + DAY_MS
        # Coinbase's candles don't say; a count of the day's trades does.
        assert row["trade_count"] == (fake_binance.market.trades_per_minute if from_trades else None)
    assert result.exchange == "coinbase" and result.revision == 1
    assert (result.candle_days_fetched, result.candle_days_built) == (1, 2)
    assert "1 fetched, 2 built from its trades, 0 reloaded from Bronze" in result.summary(market)

    for span in plan_days(2, END):
        path = day_path(str(tmp_path), KLINES, market, span.day)
        assert coverage(path) == (span.start_ms, span.end_ms)
        table = pq.read_table(path).to_pylist()
        assert {r["exchange"] for r in table} == {"coinbase"}
        if span.start_ms == DAY:
            assert source_of(path) == "coinbase-rest-candles-1m"
            assert {r["trade_count"] for r in table} == {None}
        else:
            assert source_of(path) == "coinbase-exchange-rest-trades-1m"

    trades = []
    for span in plan_days(1, END):
        path = day_path(str(tmp_path), AGG_TRADES, market, span.day)
        assert source_of(path) == "coinbase-exchange-rest-trades"
        trades += pq.read_table(path).to_pylist()
    expected = list(fake_binance.market.trades_between(product, DAY + DAY_MS, END))
    assert [t["agg_trade_id"] for t in sorted(trades, key=lambda t: t["agg_trade_id"])] == [t["a"] for t in expected]
    by_id = {t["agg_trade_id"]: t for t in trades}
    for trade in expected[:20]:
        stored = by_id[trade["a"]]
        assert stored["exchange"] == "coinbase"
        assert stored["event_time"] == at_us(coinbase_time_us(trade))
        assert stored["side"] == ("sell" if trade["m"] else "buy")
    assert stored_footprint(pg, market) == expected_footprint(expected)

    # A rerun asks Coinbase for nothing: every day is in Bronze.
    fake_binance.requests.clear()
    again = (await run([market]))[market]
    assert fake_binance.requests == []
    assert (again.candle_days_reloaded, again.trade_days_skipped, again.candles_changed) == (3, 2, 0)


async def test_a_trade_days_coinbase_candles_from_an_earlier_run_are_rebuilt_from_its_trades(
    run, fake_binance, pg, coinbase_market, tmp_path
):
    market, product = coinbase_market
    await run([market], candle_days=2, trade_days=0)  # Coinbase's candles for every day
    result = (await run([market], candle_days=2, trade_days=1))[market]

    # The trade days' files and rows are replaced; the day before is reloaded as it was.
    assert (result.candle_days_built, result.candle_days_reloaded, result.candle_days_fetched) == (2, 1, 0)
    assert result.candles_changed == 1440 + 90 and result.revision == 2
    for span in plan_days(1, END):
        assert source_of(day_path(str(tmp_path), KLINES, market, span.day)) == "coinbase-exchange-rest-trades-1m"
    counts = {row["trade_count"] for row in stored_candles(pg, market) if row["window_start"] >= utc(DAY + DAY_MS)}
    assert counts == {fake_binance.market.trades_per_minute}

    # Built once: the next run reloads them.
    again = (await run([market], candle_days=2, trade_days=1))[market]
    assert (again.candle_days_built, again.candle_days_reloaded, again.candles_changed) == (0, 3, 0)


async def test_a_coinbase_candle_keeps_the_trade_count_a_live_candle_has(run, fake_binance, pg, coinbase_market):
    market, product = coinbase_market
    minute = END - 10 * MINUTE_MS
    pg.execute(
        "INSERT INTO candles_1m VALUES (%s, %s, %s, 1, 1, 1, 1, 1, 3)",
        (market, utc(minute), utc(minute + MINUTE_MS)),
    )
    await run([market], candle_days=1, trade_days=0)

    [row] = [r for r in stored_candles(pg, market) if r["window_start"] == utc(minute)]
    kline = fake_binance.market.kline(product, minute)
    assert row["close"] == Decimal(kline[4]) and row["volume"] == Decimal(kline[5])  # the exchange's candle
    assert row["trade_count"] == 3  # but the live count, not an unknown


async def test_a_kraken_market_builds_its_candles_from_its_trades(run, fake_binance, pg, kraken_market, tmp_path, caplog):
    market, pair = kraken_market
    with caplog.at_level(logging.INFO, logger="history_backfill"):
        result = (await run([market], candle_days=365, trade_days=1))[market]

    # Candles only where trades were fetched: Kraken keeps 12 hours of its own.
    expected = list(fake_binance.market.trades_between(pair, DAY + DAY_MS, END))
    klines = [k for k in fake_binance.market.klines_between(pair, DAY + DAY_MS, END) if k[8]]
    rows = stored_candles(pg, market)
    assert len(rows) == len(klines) == 1440 + 90
    for row, kline in zip(rows, klines):
        assert row["window_start"] == utc(kline[0])
        assert [row["open"], row["high"], row["low"], row["close"], row["volume"]] == [Decimal(v) for v in kline[1:6]]
        assert row["trade_count"] == fake_binance.market.trades_per_minute
    assert "candles come from Kraken's trades, so they cover the 1 days of trades, not 365" in caplog.text
    assert (result.candle_days_built, result.candle_days_fetched, result.revision) == (2, 0, 1)
    assert "0 fetched, 2 built from its trades, 0 reloaded from Bronze" in result.summary(market)

    for span in plan_days(1, END):
        klines_path = day_path(str(tmp_path), KLINES, market, span.day)
        assert coverage(klines_path) == (span.start_ms, span.end_ms)
        assert source_of(klines_path) == "kraken-rest-trades-1m"
        trades_path = day_path(str(tmp_path), AGG_TRADES, market, span.day)
        assert source_of(trades_path) == "kraken-rest-trades"
        stored = pq.read_table(trades_path).to_pylist()
        assert {t["exchange"] for t in stored} == {"kraken"}
    first = pq.read_table(day_path(str(tmp_path), AGG_TRADES, market, date(2026, 3, 3))).to_pylist()[0]
    assert first["event_time"] == at_us(kraken_time_ns(expected[0]) // 1000)  # Kraken's nanoseconds, cut
    assert stored_footprint(pg, market) == expected_footprint(expected)

    # A rerun asks Kraken for nothing and rewrites nothing.
    fake_binance.requests.clear()
    again = (await run([market], candle_days=365, trade_days=1))[market]
    assert fake_binance.requests == []
    assert (again.candle_days_reloaded, again.trade_days_skipped, again.candles_changed) == (2, 2, 0)


async def test_exchanges_run_side_by_side_and_one_failing_stops_only_itself(
    run, fake_binance, pg, symbol, coinbase_market, kraken_market, caplog
):
    fake_binance.fail_matching(lambda path, params: path == KRAKEN_TRADES_PATH, 503)
    with pytest.raises(ExchangeUnavailable, match="Kraken"):
        await run([symbol, coinbase_market[0], kraken_market[0]], candle_days=1, trade_days=1)

    # Binance's and Coinbase's markets finished; Kraken's has nothing.
    for market in (symbol, coinbase_market[0]):
        assert len(stored_candles(pg, market)) == 1440 + 90
        assert stored_footprint(pg, market)
    assert stored_candles(pg, kraken_market[0]) == [] and stored_footprint(pg, kraken_market[0]) == {}


async def test_a_symbol_on_an_exchange_without_a_client_is_refused(store, tmp_path, symbol, kraken_market):
    backfill = HistoryBackfill({"binance": object()}, store, data_root=str(tmp_path))
    with pytest.raises(ValueError, match="no history client for kraken"):
        await backfill.run([symbol, kraken_market[0]], 1, 1, END)


def test_main_backfills_markets_of_every_exchange(fake_binance, pg, symbol, coinbase_market, kraken_market, tmp_path, monkeypatch, caplog):
    for name in ("BINANCE_REST_URL", "COINBASE_REST_URL", "COINBASE_EXCHANGE_REST_URL", "KRAKEN_REST_URL"):
        monkeypatch.setattr(history_backfill, name, fake_binance.url)
    monkeypatch.setattr(history_backfill, "DATA_ROOT", str(tmp_path))
    monkeypatch.setattr(coinbase_rest, "REQUEST_INTERVAL_SECONDS", 0)
    monkeypatch.setattr(kraken_rest, "REQUEST_INTERVAL_SECONDS", 0)
    until = utc(DAY + 2 * MINUTE_MS + 2 * MINUTE_MS + 30_000).isoformat()  # stops at 00:02

    markets = [symbol, coinbase_market[0], kraken_market[0]]
    args = ["--days", "1", "--trade-days", "1", "--until", until]
    with caplog.at_level(logging.INFO):
        assert history_backfill.main([arg for market in markets for arg in ("--symbol", market)] + args) == 0
    assert len(stored_candles(pg, symbol)) == len(stored_candles(pg, coinbase_market[0])) == 1440 + 2
    assert len(stored_candles(pg, kraken_market[0])) == 1440 + 2  # built from the same day's trades
    for market in markets:
        assert day_path(str(tmp_path), AGG_TRADES, market, date(2026, 3, 2)).exists()
    assert "Coinbase: " in caplog.text and "Kraken: " in caplog.text and "Binance: " in caplog.text
