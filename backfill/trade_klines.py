"""
trade_klines.py

1-minute klines built from trades (Phase 5b), for an exchange whose own
candles don't reach back far enough: Kraken's API keeps only the last 12
hours of them (kickoff decision 3). `klines_from_trades()` turns a day of
Bronze's agg_trades rows into rows of Bronze's klines_1m, the same
columns Binance's klines fill, so candles_1m, Bronze and backtests take
them like any other.

Each minute's candle is what the live pipeline makes of the same trades
(streaming/candle_windowing.py): open and close are the first and last
trade by time (ties by trade id, the order the exchange sent them in),
high and low the extremes, volume the sum of quantities, and the trade
count the rows (each of Kraken's rows is one trade). The taker buy volume
is what takers on the buy side bought, as Binance reports it. Sums are
exact: Python's Decimal with room to spare, rounded only where a quote
volume (price × quantity) has more than the 18 decimals Bronze keeps.

Author: @DS
"""

from __future__ import annotations

from decimal import ROUND_HALF_EVEN, Context, Decimal
from typing import Dict, List

import pyarrow as pa
import pyarrow.compute as pc

from bronze_files import KLINES_SCHEMA

MINUTE_US = 60_000_000
_CONTEXT = Context(prec=80, rounding=ROUND_HALF_EVEN)  # far more digits than (38, 18) sums need
_SCALE = Decimal(1).scaleb(-18)  # Bronze's decimals keep 18 places
_TIMESTAMP = pa.timestamp("us", tz="UTC")


def klines_from_trades(trades: pa.Table, exchange: str) -> pa.Table:
    """
    1m klines for every minute `trades` has a trade in, oldest first, in
    KLINES_SCHEMA. `trades` is Bronze agg_trades rows (event_time, price,
    quantity, side and agg_trade_id are read), in any order.
    """
    if trades.num_rows == 0:
        return KLINES_SCHEMA.empty_table()
    order = pc.sort_indices(trades, sort_keys=[("event_time", "ascending"), ("agg_trade_id", "ascending")])
    trades = trades.take(order)
    times = trades["event_time"].cast(pa.int64()).to_pylist()
    prices = trades["price"].to_pylist()
    quantities = trades["quantity"].to_pylist()
    sides = trades["side"].to_pylist()

    minutes: Dict[int, List] = {}
    for time_us, price, quantity, side in zip(times, prices, quantities, sides):
        minute = time_us - time_us % MINUTE_US
        quote = _CONTEXT.multiply(price, quantity)
        row = minutes.get(minute)
        if row is None:
            # open, high, low, close, volume, quote volume, count, taker buy volume, taker buy quote volume
            row = minutes[minute] = [price, price, price, price, Decimal(0), Decimal(0), 0, Decimal(0), Decimal(0)]
        if price > row[1]:
            row[1] = price
        if price < row[2]:
            row[2] = price
        row[3] = price
        row[4] = _CONTEXT.add(row[4], quantity)
        row[5] = _CONTEXT.add(row[5], quote)
        row[6] += 1
        if side == "buy":
            row[7] = _CONTEXT.add(row[7], quantity)
            row[8] = _CONTEXT.add(row[8], quote)

    starts = sorted(minutes)
    rows = [minutes[start] for start in starts]
    ingested = pc.max(trades["ingested_at"]).as_py() if "ingested_at" in trades.column_names else None

    def decimals(index: int) -> pa.Array:
        return pa.array([row[index].quantize(_SCALE, context=_CONTEXT) for row in rows], pa.decimal128(38, 18))

    return pa.Table.from_arrays(
        [
            pa.array([exchange] * len(rows), pa.string()),
            pa.array(starts, pa.int64()).cast(_TIMESTAMP),
            pa.array([start + MINUTE_US for start in starts], pa.int64()).cast(_TIMESTAMP),
            decimals(0),
            decimals(1),
            decimals(2),
            decimals(3),
            decimals(4),
            decimals(5),
            pa.array([row[6] for row in rows], pa.int64()),
            decimals(7),
            decimals(8),
            pa.array([ingested] * len(rows), _TIMESTAMP),
        ],
        schema=KLINES_SCHEMA,
    )
