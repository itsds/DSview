"""Tests for GET /symbols (backend/routers/symbols.py, Phase 5a): config/settings.py's catalogue, for the chart."""

from __future__ import annotations

from config import settings


def test_every_ingested_symbol_in_order_with_its_catalogue_entry(client):
    response = client.get("/symbols")
    assert response.status_code == 200
    symbols = response.json()

    assert [entry["symbol"] for entry in symbols] == settings.SYMBOLS
    by_symbol = {entry["symbol"]: entry for entry in symbols}
    assert by_symbol["BTCUSDT"] == {
        "symbol": "BTCUSDT", "exchange": "binance", "base": "BTC", "quote": "USDT",
        "display_name": "BTCUSDT", "exchange_symbol": "BTCUSDT", "ratio_symbol": "BTCUSDT",
        "price_decimals": 2, "footprint_step": "1", "whale_threshold_usd": "100000",
    }
    assert by_symbol["ETHUSDT"]["footprint_step"] == "0.1"
    assert by_symbol["SOLUSDT"]["footprint_step"] == "0.01"
    assert by_symbol["SOLUSDT"]["whale_threshold_usd"] == "25000"
    # Phase 5b: other exchanges' markets, named as traders read them, with the perpetual their ratios come from.
    assert by_symbol["KRAKEN_BTCUSD"] == {
        "symbol": "KRAKEN_BTCUSD", "exchange": "kraken", "base": "BTC", "quote": "USD",
        "display_name": "BTCUSD", "exchange_symbol": "BTC/USD", "ratio_symbol": "BTCUSDT",
        "price_decimals": 1, "footprint_step": "1", "whale_threshold_usd": "100000",
    }
    assert by_symbol["COINBASE_ETHUSD"]["exchange_symbol"] == "ETH-USD"
    assert by_symbol["COINBASE_ETHUSD"]["ratio_symbol"] == "ETHUSDT"
    assert by_symbol["COINBASE_ETHUSD"]["footprint_step"] == "0.1"


def test_an_uncatalogued_symbol_is_served_with_the_defaults(client, monkeypatch, symbol):
    monkeypatch.setattr("routers.symbols.SYMBOLS", ["BTCUSDT", symbol])
    [_, unlisted] = client.get("/symbols").json()
    assert unlisted == {
        "symbol": symbol, "exchange": "binance", "base": symbol, "quote": "",
        "display_name": symbol, "exchange_symbol": symbol, "ratio_symbol": symbol,
        "price_decimals": 2, "footprint_step": "1", "whale_threshold_usd": "100000",
    }
