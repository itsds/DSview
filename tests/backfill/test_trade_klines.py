"""
Tests for backfill/trade_klines.py (Phase 5b): 1m klines built from a
day of trades equal the klines the fake exchange computes from the same
trades (as Binance computes its own), and ties and empty days behave.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pyarrow as pa

from bronze_files import AGG_TRADES, KLINES_SCHEMA, page_table
from fake_binance import MINUTE_MS, SyntheticMarket
from trade_klines import klines_from_trades

DAY = int(datetime(2026, 3, 2, tzinfo=timezone.utc).timestamp() * 1000)
PAIR = "BTC/USD"


def trades_table(trades, exchange="kraken") -> pa.Table:
    """Synthetic trades as Bronze agg_trades rows, one trade each (as Kraken's are)."""
    page = {
        "agg_trade_id": [t["a"] for t in trades],
        "event_time": [t["T"] for t in trades],
        "price": [t["p"] for t in trades],
        "quantity": [t["q"] for t in trades],
        "side": ["sell" if t["m"] else "buy" for t in trades],
        "first_trade_id": [t["a"] for t in trades],
        "last_trade_id": [t["a"] for t in trades],
        "is_best_match": [None] * len(trades),
        "ingested_at": [DAY + 9 * MINUTE_MS] * len(trades),
    }
    return page_table(AGG_TRADES, page, exchange)


def test_klines_from_trades_equal_the_exchanges_own():
    market = SyntheticMarket(quiet=[(DAY + 5 * MINUTE_MS, DAY + 7 * MINUTE_MS)])
    trades = list(market.trades_between(PAIR, DAY, DAY + 60 * MINUTE_MS))
    klines = klines_from_trades(trades_table(trades[::-1]), "kraken")  # any order in

    assert klines.schema == KLINES_SCHEMA
    expected = [k for k in market.klines_between(PAIR, DAY, DAY + 60 * MINUTE_MS) if k[8]]  # no candle without trades
    rows = klines.to_pylist()
    assert len(rows) == len(expected) == 58
    for row, kline in zip(rows, expected):
        assert row["exchange"] == "kraken"
        assert row["window_start"] == datetime.fromtimestamp(kline[0] / 1000, timezone.utc)
        assert (row["window_end"] - row["window_start"]).total_seconds() == 60
        assert [row["open"], row["high"], row["low"], row["close"], row["volume"]] == [Decimal(v) for v in kline[1:6]]
        assert row["quote_volume"] == Decimal(kline[7])
        assert row["taker_buy_volume"] == Decimal(kline[9]) and row["taker_buy_quote_volume"] == Decimal(kline[10])
        assert row["trade_count"] == market.trades_per_minute  # one per row: Kraken's rows are single trades
        assert row["ingested_at"] == datetime.fromtimestamp((DAY + 9 * MINUTE_MS) / 1000, timezone.utc)


def test_trades_at_the_same_instant_open_and_close_by_id():
    trades = [
        {"a": 12, "T": DAY + 1000, "p": "101.0", "q": "1", "m": False},
        {"a": 11, "T": DAY + 1000, "p": "100.0", "q": "1", "m": True},
        {"a": 14, "T": DAY + 9000, "p": "103.0", "q": "1", "m": False},
        {"a": 13, "T": DAY + 9000, "p": "102.0", "q": "1", "m": False},
    ]
    [row] = klines_from_trades(trades_table(trades), "kraken").to_pylist()
    assert (row["open"], row["close"]) == (Decimal(100), Decimal(103))
    assert (row["high"], row["low"], row["volume"], row["taker_buy_volume"]) == (Decimal(103), Decimal(100), Decimal(4), Decimal(3))


def test_quote_volumes_round_to_bronzes_eighteen_decimals():
    trades = [{"a": 1, "T": DAY, "p": "0.123456789012345678", "q": "0.000000000000000003", "m": False}]
    [row] = klines_from_trades(trades_table(trades), "kraken").to_pylist()
    # 0.370370367037037034e-18: past the 18th decimal, so 0.000000000000000000 to 18 places.
    assert row["quote_volume"] == Decimal(0)
    assert row["volume"] == Decimal("0.000000000000000003")


def test_no_trades_no_klines():
    assert klines_from_trades(trades_table([]), "kraken").num_rows == 0
