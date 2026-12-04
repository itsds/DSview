"""
symbols.py

The symbols DSView ingests, for the chart (Phase 5a): `GET /symbols`
lists config/settings.py's SYMBOLS, in that order, each with what its
catalogue entry (INSTRUMENTS) says about it:

    [{"symbol": "SOLUSDT", "exchange": "binance", "base": "SOL", "quote": "USDT",
      "display_name": "SOLUSDT", "exchange_symbol": "SOLUSDT", "ratio_symbol": "SOLUSDT",
      "price_decimals": 2, "footprint_step": "0.01", "whale_threshold_usd": "25000"},
     {"symbol": "KRAKEN_BTCUSD", "exchange": "kraken", "base": "BTC", "quote": "USD",
      "display_name": "BTCUSD", "exchange_symbol": "BTC/USD", "ratio_symbol": "BTCUSDT",
      "price_decimals": 1, ...}, ...]

The watchlist lists them and switches the chart between them; the chart
shows prices with `price_decimals` and draws the footprint in rows that
are multiples of `footprint_step`; the whale panel says what makes a
whale for each. Since Phase 5b markets of three exchanges sit side by side:
`display_name` is the pair as a trader reads it (BTCUSD, shown beside its
exchange), `exchange_symbol` the market's name on its exchange, and
`ratio_symbol` the Binance perpetual whose long/short ratios its chart
shows. Numbers that are decimals in the settings arrive as plain
decimal strings, like everywhere else in the API. The frontend keeps no
copy of any of it, so adding a symbol is a settings change alone.

A symbol INSTRUMENTS doesn't list is served with the defaults every
symbol had before Phase 5a (instrument()), as the pipeline treats it.

Author: @DS
"""

from __future__ import annotations

from decimal import Decimal

from fastapi import APIRouter

from config.settings import SYMBOLS, instrument, whale_threshold_usd

router = APIRouter()


def _plain(value: Decimal) -> str:
    return format(value.normalize(), "f")


def describe(symbol: str) -> dict:
    """One symbol as GET /symbols lists it."""
    listed = instrument(symbol)
    return {
        "symbol": listed.symbol,
        "exchange": listed.exchange,
        "base": listed.base,
        "quote": listed.quote,
        "display_name": listed.display_name,
        "exchange_symbol": listed.native_symbol,
        "ratio_symbol": listed.ratios_from,
        "price_decimals": listed.price_decimals,
        "footprint_step": _plain(listed.footprint_step),
        "whale_threshold_usd": _plain(whale_threshold_usd(symbol)),
    }


@router.get("/symbols")
def get_symbols() -> list[dict]:
    """Every symbol DSView ingests, in SYMBOLS' order."""
    return [describe(symbol) for symbol in SYMBOLS]
