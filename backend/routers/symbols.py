"""
symbols.py

The symbols DSView ingests, for the chart (Phase 5a): `GET /symbols`
lists config/settings.py's SYMBOLS, in that order, each with what its
catalogue entry (INSTRUMENTS) says about it:

    [{"symbol": "SOLUSDT", "exchange": "binance", "base": "SOL", "quote": "USDT",
      "price_decimals": 2, "footprint_step": "0.01", "whale_threshold_usd": "25000"}, ...]

The watchlist lists them and switches the chart between them; the chart
shows prices with `price_decimals` and draws the footprint in rows that
are multiples of `footprint_step`; the whale panel says what makes a
whale for each. Numbers that are decimals in the settings arrive as plain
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
        "price_decimals": listed.price_decimals,
        "footprint_step": _plain(listed.footprint_step),
        "whale_threshold_usd": _plain(whale_threshold_usd(symbol)),
    }


@router.get("/symbols")
def get_symbols() -> list[dict]:
    """Every symbol DSView ingests, in SYMBOLS' order."""
    return [describe(symbol) for symbol in SYMBOLS]
