"""
Tests for backfill/kraken_rest.py (Phase 5b): Kraken's trades paged from
the fake (tests/fake_binance.py answers Kraken's endpoint too), times and
prices kept exact, and the errors Kraken sends inside an HTTP 200. Waits
run on a fake clock.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from binance_rest import AGG_TRADE_COLUMNS
from exchange_rest import ExchangeRequestError, ExchangeUnavailable
from fake_binance import KRAKEN_TRADES_PATH, MINUTE_MS, kraken_time_ns
from kraken_rest import KrakenHistoryClient

HOUR_MS = 60 * MINUTE_MS
PAIR = "BTC/USD"
DAY = int(datetime(2026, 3, 2, tzinfo=timezone.utc).timestamp() * 1000)


def client_for(fake, fake_time, **kwargs) -> KrakenHistoryClient:
    return KrakenHistoryClient(fake.url, sleep=fake_time.sleep, clock=fake_time.clock, **kwargs)


async def collect(pages):
    rows, count = {}, 0
    async for page in pages:
        count += 1
        for column, values in page.items():
            rows.setdefault(column, []).extend(values)
    return count, rows


async def test_trades_page_forward_by_time_without_repeats(fake_binance, fake_time):
    start, end = DAY + HOUR_MS, DAY + 10 * HOUR_MS + 17 * MINUTE_MS
    async with client_for(fake_binance, fake_time) as client:
        pages, rows = await collect(client.agg_trades(PAIR, start, end))

    expected = list(fake_binance.market.trades_between(PAIR, start, end))
    assert len(expected) > 2000  # several pages
    assert set(rows) == set(AGG_TRADE_COLUMNS)
    assert rows["agg_trade_id"] == [t["a"] for t in expected]  # each once, though every page repeats the last
    assert rows["first_trade_id"] == rows["last_trade_id"] == rows["agg_trade_id"]
    assert set(rows["is_best_match"]) == {None}
    assert rows["side"] == ["sell" if t["m"] else "buy" for t in expected]  # Kraken's is the taker's already
    # Prices as Kraken wrote them (five decimals), quantities exact.
    assert rows["price"][0] == f"{Decimal(expected[0]['p']):.5f}"
    assert [Decimal(p) for p in rows["price"]] == [Decimal(t["p"]) for t in expected]
    assert [Decimal(q) for q in rows["quantity"]] == [Decimal(t["q"]) for t in expected]
    # Times cut to microseconds from Kraken's seven decimals, never rounded or passed through a float.
    assert rows["event_time"] == [kraken_time_ns(t) // 1000 for t in expected]
    assert any(kraken_time_ns(t) % 1000 >= 500 for t in expected)  # (so rounding would show)
    requests = fake_binance.requests_to(KRAKEN_TRADES_PATH)
    assert int(requests[0]["since"]) == start * 1_000_000
    assert all(r["pair"] == PAIR and r["count"] == "1000" for r in requests)
    assert len(requests) == -(-len(expected) // 999)  # each page after the first repeats one trade


async def test_kraken_btc_prices_keep_its_ten_cent_tick(fake_binance, fake_time):
    async with client_for(fake_binance, fake_time) as client:
        _, rows = await collect(client.agg_trades(PAIR, DAY, DAY + 10 * MINUTE_MS))
    assert all(Decimal(p) % Decimal("0.1") == 0 for p in rows["price"])


async def test_a_span_with_nothing_after_it_ends_at_the_newest_trade(fake_binance, fake_time):
    fake_binance.now_ms = DAY + 30 * MINUTE_MS + 5_000
    async with client_for(fake_binance, fake_time) as client:
        _, rows = await collect(client.agg_trades(PAIR, DAY, DAY + HOUR_MS))
    expected = list(fake_binance.market.trades_between(PAIR, DAY, DAY + 30 * MINUTE_MS + 5_001))
    assert rows["agg_trade_id"] == [t["a"] for t in expected]


async def test_a_span_inside_an_outage_yields_nothing(fake_binance, fake_time):
    fake_binance.market.outages = [(DAY, DAY + 2 * HOUR_MS)]
    async with client_for(fake_binance, fake_time) as client:
        pages, rows = await collect(client.agg_trades(PAIR, DAY, DAY + HOUR_MS))
    assert (pages, rows) == (0, {})
    assert len(fake_binance.requests_to(KRAKEN_TRADES_PATH)) == 1  # its first page starts after the span


async def test_too_many_requests_pauses_and_carries_on(fake_binance, fake_time):
    fake_binance.fail_next_with(200, {"error": ["EGeneral:Too many requests"]})
    async with client_for(fake_binance, fake_time) as client:
        started = fake_time.now
        _, rows = await collect(client.agg_trades(PAIR, DAY, DAY + 10 * MINUTE_MS))
    assert len(rows["agg_trade_id"]) == 40
    assert fake_time.now - started >= 60  # Kraken names no wait: a minute


async def test_a_busy_or_unavailable_kraken_is_retried_with_backoff(fake_binance, fake_time):
    fake_binance.fail_next_with(200, {"error": ["EService:Unavailable"]})
    fake_binance.fail_next(502)
    async with client_for(fake_binance, fake_time, max_attempts=3) as client:
        _, rows = await collect(client.agg_trades(PAIR, DAY, DAY + 10 * MINUTE_MS))
        assert len(rows["agg_trade_id"]) == 40
        assert [s for s in fake_time.sleeps if s >= 1] == [1.0, 2.0]

        fake_binance.fail_next_with(200, {"error": ["EService:Busy"]}, count=3)
        with pytest.raises(ExchangeUnavailable, match="EService:Busy, 3 attempts"):
            await collect(client.agg_trades(PAIR, DAY, DAY + 10 * MINUTE_MS))


async def test_an_unknown_pair_ends_the_run_with_krakens_message(fake_binance, fake_time):
    async with client_for(fake_binance, fake_time) as client:
        with pytest.raises(ExchangeRequestError, match="Unknown asset pair"):
            await collect(client.agg_trades("NOPE/EUR", DAY, DAY + HOUR_MS))


async def test_there_are_no_kraken_klines_to_fetch(fake_binance, fake_time):
    async with client_for(fake_binance, fake_time) as client:
        assert client.candles_from_trades and not client.has_klines
        with pytest.raises(NotImplementedError, match="built from trades"):
            await collect(client.klines(PAIR, DAY, DAY + HOUR_MS))
