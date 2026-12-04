"""
candle_windowing.py

Shared tumbling-window OHLCV aggregation, used by both
jobs/candle_aggregator.py (live serving, outputMode "update") and
jobs/storage_writer.py's Gold writer (durable Parquet, outputMode
"append") — same aggregation logic, different output modes for different
purposes; see storage_writer.py's module docstring for why those can't
share one query.

min_by/max_by (not first()/last()) compute open/close: Spark Structured
Streaming gives no ordering guarantee for rows within a group, so open
and close have to be picked out explicitly rather than assumed from row
order. They're picked by event_time, then by trade id: every fill of
one sweep can carry the same time (Kraken stamps them to the same
100 ns, Binance to the same millisecond), and on a tie min_by and max_by
keep whichever row they met last. Ordered by time alone, a minute that
opened on a sweep took the sweep's last fill as its open (found on Phase
5b's end-to-end run: 3 of 20 Kraken minutes replayed differed from the
klines built from the same trades). Each exchange numbers a market's
trades in sequence (Binance, Coinbase and Kraken alike), so the id puts
a sweep's fills in the exchange's own order, the order its klines use.
An id that isn't a whole number (only tests make those) ties as before.

The ordering is part of the aggregation's state, so a change to it
changes the state's schema: the storage writer's Gold candle query, the
one with a checkpoint, then fails at start until that checkpoint is
started afresh (see storage_writer.py).

Author: @DS
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CANDLE_WINDOW_DURATION = "1 minute"
# Bounds how long a job waits for late trades before finalizing a window.
# Trade events arrive over a live WebSocket with sub-second lag, so this
# is generous on purpose while verifying correctness, not tuned for
# latency yet.
WATERMARK_DELAY = "10 seconds"


def build_candles(trades: DataFrame) -> DataFrame:
    """Tumbling-window OHLCV aggregation per symbol from a parsed trades DataFrame (event_time, trade_id, price, quantity)."""
    # Time, then the exchange's trade sequence: see the module docstring.
    order = F.struct(F.col("event_time"), F.col("trade_id").cast("long"))
    return (
        trades.withWatermark("event_time", WATERMARK_DELAY)
        .groupBy(
            F.col("symbol"),
            F.window(F.col("event_time"), CANDLE_WINDOW_DURATION).alias("candle_window"),
        )
        .agg(
            F.min_by("price", order).alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", order).alias("close"),
            F.sum("quantity").alias("volume"),
            F.count(F.lit(1)).alias("trade_count"),
        )
        .select(
            "symbol",
            F.col("candle_window.start").alias("window_start"),
            F.col("candle_window.end").alias("window_end"),
            "open",
            "high",
            "low",
            "close",
            "volume",
            "trade_count",
        )
    )
