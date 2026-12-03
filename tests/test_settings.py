"""Tests for config/settings.py: the pipelines (live keeps its names, replay gets its own: Phase 4a) and the instrument catalogue (Phase 5a)."""

from __future__ import annotations

import json
import os
import subprocess
import sys

import pytest

from config import settings
from config.settings import LIVE_PIPELINE, REPLAY_PIPELINE, REPO_ROOT, Pipeline, _with_search_path


def test_live_keeps_every_name_dsview_had_before_replay():
    live = LIVE_PIPELINE
    assert (live.trades_topic, live.depth_topic, live.whale_alerts_topic, live.candles_topic) == (
        "market.trades.raw",
        "market.depth.raw",
        "alerts.whales",
        "market.candles.1m",
    )
    assert live.futures_ratios_topic == "market.futures.ratios"
    assert live.consumer_group("dsview-whale-detector") == "dsview-whale-detector"
    assert live.redis_prefix == ""
    assert live.postgres_schema == "public"
    assert live.postgres_dsn == settings._DATABASE_DSN
    assert live.data_root == settings._LAKE_ROOT
    assert live.starting_offsets == "latest"


def test_replay_prefixes_every_name_and_starts_from_the_beginning():
    replay = REPLAY_PIPELINE
    assert (replay.trades_topic, replay.whale_alerts_topic, replay.candles_topic) == (
        "replay.market.trades.raw",
        "replay.alerts.whales",
        "replay.market.candles.1m",
    )
    assert replay.consumer_group("dsview-whale-detector") == "replay.dsview-whale-detector"
    assert replay.redis_prefix == "replay:"
    assert replay.postgres_schema == "replay"
    assert replay.data_root == os.path.join(settings._LAKE_ROOT, "replay")
    assert replay.starting_offsets == "earliest"


def test_an_unknown_pipeline_is_refused():
    with pytest.raises(ValueError, match="DSVIEW_PIPELINE must be one of"):
        Pipeline("staging")


@pytest.mark.parametrize(
    ("dsn", "expected"),
    [
        ("postgresql://u:p@h:5432/db", "postgresql://u:p@h:5432/db?options=-c%20search_path%3Dreplay"),
        ("postgresql://u:p@h/db?sslmode=disable", "postgresql://u:p@h/db?sslmode=disable&options=-c%20search_path%3Dreplay"),
        ("host=h dbname=db", "host=h dbname=db options='-c search_path=replay'"),
    ],
)
def test_a_pipeline_dsn_sets_only_its_schema_on_the_search_path(dsn, expected):
    assert _with_search_path(dsn, "replay") == expected


def test_a_dsn_with_options_of_its_own_is_refused():
    with pytest.raises(ValueError, match="already sets `options`"):
        _with_search_path("postgresql://h/db?options=-c%20x%3D1", "replay")


def test_the_module_names_follow_dsview_pipeline():
    script = (
        "import json; from config import settings as s; "
        "print(json.dumps([s.TRADES_TOPIC, s.WHALE_ALERTS_TOPIC, s.CANDLES_TOPIC, s.REDIS_PREFIX, s.DATA_ROOT, s.POSTGRES_DSN]))"
    )
    env = {**os.environ, "DSVIEW_PIPELINE": "replay", "PYTHONPATH": str(REPO_ROOT)}
    output = subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, text=True, check=True).stdout
    assert json.loads(output) == [
        REPLAY_PIPELINE.trades_topic,
        REPLAY_PIPELINE.whale_alerts_topic,
        REPLAY_PIPELINE.candles_topic,
        "replay:",
        REPLAY_PIPELINE.data_root,
        REPLAY_PIPELINE.postgres_dsn,
    ]


def test_a_misspelt_dsview_pipeline_stops_every_service_at_import():
    env = {**os.environ, "DSVIEW_PIPELINE": "replya", "PYTHONPATH": str(REPO_ROOT)}
    result = subprocess.run([sys.executable, "-c", "import config.settings"], env=env, capture_output=True, text=True)
    assert result.returncode != 0
    assert "unknown pipeline 'replya'" in result.stderr


# --- the instrument catalogue (Phase 5a) --------------------------------------


def _settings_in_subprocess(script: str, **env_vars: str) -> subprocess.CompletedProcess:
    env = {**{k: v for k, v in os.environ.items() if not k.startswith("DSVIEW_")}, **env_vars, "PYTHONPATH": str(REPO_ROOT)}
    return subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, text=True)


def test_every_default_symbol_is_catalogued_with_a_step_and_a_threshold():
    from decimal import Decimal

    assert settings.uncatalogued(settings.SYMBOLS) == []
    for symbol in settings.SYMBOLS:
        listed = settings.INSTRUMENTS[symbol]
        assert listed.symbol == symbol
        assert listed.footprint_step > 0
        assert symbol in settings.WHALE_THRESHOLDS_USD
    # BTCUSDT's step is the $1 its stored footprint was written at.
    assert settings.footprint_step("BTCUSDT") == Decimal("1")


def test_market_ids_cannot_collide_across_exchanges():
    # Phase 5b's kickoff decision 1: Binance's bare names, everyone else's
    # EXCHANGE_BASEQUOTE, so a Kraken BTCUSDT could never take Binance's id.
    for symbol, listed in settings.INSTRUMENTS.items():
        if listed.exchange == "binance":
            assert "_" not in symbol and listed.native_symbol == symbol
        else:
            assert symbol == f"{listed.exchange.upper()}_{listed.base}{listed.quote}"
            assert listed.native_symbol != symbol
        assert len(symbol) <= 20  # every table's symbol column is VARCHAR(20)
    assert {listed.exchange for listed in settings.INSTRUMENTS.values()} == {"binance", "coinbase", "kraken"}


def test_each_coin_keeps_binances_step_and_threshold_on_every_exchange():
    from decimal import Decimal

    for exchange in ("COINBASE", "KRAKEN"):
        for coin, step in (("BTC", Decimal("1")), ("ETH", Decimal("0.1")), ("SOL", Decimal("0.01"))):
            listed = settings.INSTRUMENTS[f"{exchange}_{coin}USD"]
            assert listed.footprint_step == step == settings.footprint_step(f"{coin}USDT")
            assert settings.whale_threshold_usd(listed.symbol) == settings.whale_threshold_usd(f"{coin}USDT")
            assert listed.ratios_from == f"{coin}USDT"
            assert listed.display_name == f"{coin}USD"
    assert settings.INSTRUMENTS["KRAKEN_BTCUSD"].price_decimals == 1  # Kraken's BTC/USD tick is $0.10
    assert settings.INSTRUMENTS["COINBASE_BTCUSD"].native_symbol == "BTC-USD"
    assert settings.INSTRUMENTS["KRAKEN_BTCUSD"].native_symbol == "BTC/USD"


def test_markets_are_grouped_by_exchange_and_perpetuals_polled_once():
    symbols = ["BTCUSDT", "COINBASE_BTCUSD", "KRAKEN_ETHUSD", "T0NOTLISTEDUSDT", "KRAKEN_BTCUSD"]
    assert settings.symbols_on("binance", symbols) == ["BTCUSDT", "T0NOTLISTEDUSDT"]
    assert settings.symbols_on("coinbase", symbols) == ["COINBASE_BTCUSD"]
    assert settings.symbols_on("kraken", symbols) == ["KRAKEN_ETHUSD", "KRAKEN_BTCUSD"]
    assert settings.ratio_symbols(symbols) == ["BTCUSDT", "ETHUSDT", "T0NOTLISTEDUSDT"]


def test_an_unlisted_symbol_gets_the_defaults_btcusdt_always_had():
    unlisted = settings.instrument("T0NOTLISTEDUSDT")
    assert unlisted.footprint_step == settings.DEFAULT_FOOTPRINT_PRICE_STEP == settings.footprint_step("BTCUSDT")
    assert unlisted.price_decimals == 2
    assert unlisted.exchange == "binance" and unlisted.native_symbol == unlisted.ratios_from == "T0NOTLISTEDUSDT"
    assert settings.whale_threshold_usd("T0NOTLISTEDUSDT") == settings.WHALE_THRESHOLD_USD
    assert settings.uncatalogued(["BTCUSDT", "T0NOTLISTEDUSDT"]) == ["T0NOTLISTEDUSDT"]


def test_whale_thresholds_are_overridden_per_symbol_and_the_fallback_on_its_own():
    script = (
        "import json; from config import settings as s; "
        "print(json.dumps([str(s.whale_threshold_usd(x)) for x in ('BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'OTHERUSDT')]))"
    )
    result = _settings_in_subprocess(script, DSVIEW_WHALE_THRESHOLDS_USD="ETHUSDT=75000, SOLUSDT=20000.5", DSVIEW_WHALE_THRESHOLD_USD="1234")
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) == ["100000", "75000", "20000.5", "1234"]


def test_a_malformed_threshold_override_stops_every_service_at_import():
    result = _settings_in_subprocess("import config.settings", DSVIEW_WHALE_THRESHOLDS_USD="ETHUSDT:75000")
    assert result.returncode != 0
    assert "DSVIEW_WHALE_THRESHOLDS_USD: expected SYMBOL=number pairs" in result.stderr
