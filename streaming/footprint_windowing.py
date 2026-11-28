"""
footprint_windowing.py

The volume footprint's aggregation (Phase 3b): per symbol, 1-minute
window and price level, how much volume traded at that level by buyers
and by sellers. A level is its symbol's footprint step wide
(config/settings.py's INSTRUMENTS: BTCUSDT $1, SOLUSDT $0.01, ...) and
named by its lower bound (floor(price / step) * step: with BTCUSDT's $1
step, a trade at 97,000.40 is on the 97,000 row); buy and sell are the
taker's side, as ingestion normalizes every trade. One query buckets
every symbol, each by its own step.

Shared, like candle_windowing.build_candles(), by the live query in
jobs/candle_aggregator.py (outputMode "update": every level a batch
changed, to Postgres and Redis) and the Gold writer in
jobs/storage_writer.py (outputMode "append": each finalized minute's
levels exactly once). It uses candle_windowing's window length and
watermark, not copies of them, so a minute's footprint and its candle are
cut from the same trades: the footprint's buy + sell over a minute's
levels is that minute's candle volume.

backfill/footprint_rows.py does the same bucketing for history in
pyarrow, from the exchange's aggTrades; tests check the two agree.

Author: @DS
"""

from __future__ import annotations

from decimal import Decimal
from typing import Mapping, Optional, Union

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from config.settings import DEFAULT_FOOTPRINT_PRICE_STEP, INSTRUMENTS

from candle_windowing import CANDLE_WINDOW_DURATION, WATERMARK_DELAY
from trades_source import DECIMAL_TYPE

# A step's type in the division. Narrower than trades' (38, 18) on purpose:
# Spark sizes a decimal quotient from both operands and, past 38 digits,
# rounds it to as few as 6 decimals, which could round a price a hair below
# a level up onto it. (38, 18) / (18, 8) keeps 10, exact for any price at
# Binance's 8 decimals over any step of at least 1e-8.
_STEP_TYPE = DecimalType(18, 8)


def _step_literal(step: Decimal) -> Column:
    if step <= 0 or step.as_tuple().exponent < -_STEP_TYPE.scale:
        raise ValueError(f"a footprint step must be positive with at most {_STEP_TYPE.scale} decimals, got {step}")
    return F.lit(step).cast(_STEP_TYPE)


def footprint_steps(symbol: Column, steps: Optional[Mapping[str, Decimal]] = None) -> Column:
    """
    Each row's footprint step, by its symbol: `steps` (INSTRUMENTS' by
    default), DEFAULT_FOOTPRINT_PRICE_STEP for a symbol it doesn't list.
    """
    if steps is None:
        steps = {name: listed.footprint_step for name, listed in INSTRUMENTS.items()}
    column = None
    for name, step in steps.items():
        condition = symbol == F.lit(name)
        column = F.when(condition, _step_literal(step)) if column is None else column.when(condition, _step_literal(step))
    default = _step_literal(DEFAULT_FOOTPRINT_PRICE_STEP)
    return default if column is None else column.otherwise(default)


def price_level(price: Column, step: Union[Column, Decimal] = DEFAULT_FOOTPRINT_PRICE_STEP) -> Column:
    """
    The level a price falls on: floor(price / step) * step, at trades' own
    decimal type. `step` is one for every row, or a column of each row's
    (footprint_steps()).
    """
    step_col = (step if isinstance(step, Column) else _step_literal(step)).cast(_STEP_TYPE)
    return (F.floor(price / step_col) * step_col).cast(DECIMAL_TYPE)


def build_footprint(trades: DataFrame, steps: Optional[Mapping[str, Decimal]] = None) -> DataFrame:
    """
    Footprint rows from a parsed trades DataFrame (trades_source.py):
    symbol, window_start, window_end, price (the level), buy_volume,
    sell_volume. One row per level that traded in a window; a level only
    one side traded at has 0 for the other. Each symbol's levels are its
    own step wide (footprint_steps(); `steps` replaces the catalogue's,
    for tests).
    """
    zero = F.lit(0).cast(DECIMAL_TYPE)
    is_buy = F.col("side") == "buy"
    return (
        trades.withWatermark("event_time", WATERMARK_DELAY)
        .groupBy(
            F.col("symbol"),
            F.window(F.col("event_time"), CANDLE_WINDOW_DURATION).alias("candle_window"),
            price_level(F.col("price"), footprint_steps(F.col("symbol"), steps)).alias("price"),
        )
        .agg(
            F.sum(F.when(is_buy, F.col("quantity")).otherwise(zero)).cast(DECIMAL_TYPE).alias("buy_volume"),
            F.sum(F.when(is_buy, zero).otherwise(F.col("quantity"))).cast(DECIMAL_TYPE).alias("sell_volume"),
        )
        .select(
            "symbol",
            F.col("candle_window.start").alias("window_start"),
            F.col("candle_window.end").alias("window_end"),
            "price",
            "buy_volume",
            "sell_volume",
        )
    )
