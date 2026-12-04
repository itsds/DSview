"""
Tests for backfill/coinbase_rest.py (Phase 5b): Coinbase's candles and
trades paged from the fake (tests/fake_binance.py answers Coinbase's
endpoints too), the trade-id search that finds a day's trades, and what
failures do. Waits run on a fake clock.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import pytest

from binance_rest import AGG_TRADE_COLUMNS, KLINE_COLUMNS
from coinbase_rest import CoinbaseHistoryClient
from exchange_rest import ExchangeRequestError, ExchangeUnavailable
from fake_binance import MINUTE_MS, coinbase_time_us

HOUR_MS = 60 * MINUTE_MS
PRODUCT = "BTC-USD"
DAY = int(datetime(2026, 3, 2, tzinfo=timezone.utc).timestamp() * 1000)
CANDLES_PATH = f"/api/v3/brokerage/market/products/{PRODUCT}/candles"
TRADES_PATH = f"/products/{PRODUCT}/trades"


def client_for(fake, fake_time, **kwargs) -> CoinbaseHistoryClient:
    return CoinbaseHistoryClient(fake.url, fake.url, sleep=fake_time.sleep, clock=fake_time.clock, **kwargs)


async def collect(pages):
    rows, count = {}, 0
    async for page in pages:
        count += 1
        for column, values in page.items():
            rows.setdefault(column, []).extend(values)
    return count, rows


async def test_candles_page_300_minutes_at_a_time_oldest_first(fake_binance, fake_time):
    start, end = DAY, DAY + 700 * MINUTE_MS
    async with client_for(fake_binance, fake_time) as client:
        pages, rows = await collect(client.klines(PRODUCT, start, end))

    expected = list(fake_binance.market.klines_between(PRODUCT, start, end))
    assert pages == 3  # 300 + 300 + 100
    assert set(rows) == set(KLINE_COLUMNS)
    assert rows["window_start"] == [k[0] * 1000 for k in expected]  # µs
    assert [Decimal(v) for v in rows["open"]] == [Decimal(k[1]) for k in expected]
    assert [Decimal(v) for v in rows["close"]] == [Decimal(k[4]) for k in expected]
    assert [Decimal(v) for v in rows["volume"]] == [Decimal(k[5]) for k in expected]
    # Coinbase's candles have no trade count or taker volume.
    assert set(rows["trade_count"]) == set(rows["quote_volume"]) == set(rows["taker_buy_volume"]) == {None}
    # Both ends of a request are included: each asks for exactly its 300 minutes.
    requests = fake_binance.requests_to(CANDLES_PATH)
    assert [(int(r["start"]), int(r["end"])) for r in requests] == [
        (start // 1000, (start + 299 * MINUTE_MS) // 1000),
        ((start + 300 * MINUTE_MS) // 1000, (start + 599 * MINUTE_MS) // 1000),
        ((start + 600 * MINUTE_MS) // 1000, (end - MINUTE_MS) // 1000),
    ]


async def test_a_minute_without_trades_has_no_candle(fake_binance, fake_time):
    fake_binance.market.quiet = [(DAY + 10 * MINUTE_MS, DAY + 15 * MINUTE_MS)]
    async with client_for(fake_binance, fake_time) as client:
        _, rows = await collect(client.klines(PRODUCT, DAY, DAY + 30 * MINUTE_MS))
    starts = {start // 1000 for start in rows["window_start"]}
    assert len(starts) == 25 and not starts & {DAY + m * MINUTE_MS for m in range(10, 15)}


async def test_trades_come_oldest_first_with_the_takers_side_and_microseconds(fake_binance, fake_time):
    start, end = DAY + 3 * HOUR_MS, DAY + 4 * HOUR_MS + 30 * MINUTE_MS
    async with client_for(fake_binance, fake_time) as client:
        pages, rows = await collect(client.agg_trades(PRODUCT, start, end))

    expected = list(fake_binance.market.trades_between(PRODUCT, start, end))
    assert set(rows) == set(AGG_TRADE_COLUMNS)
    assert rows["agg_trade_id"] == [t["a"] for t in expected]
    assert rows["first_trade_id"] == rows["last_trade_id"] == rows["agg_trade_id"]  # each row one trade
    assert set(rows["is_best_match"]) == {None}
    assert rows["event_time"] == [coinbase_time_us(t) for t in expected]
    assert [Decimal(p) for p in rows["price"]] == [Decimal(t["p"]) for t in expected]
    assert [Decimal(q) for q in rows["quantity"]] == [Decimal(t["q"]) for t in expected]
    # Coinbase reports the maker's side; DSView keeps the taker's, as Binance's "m" gives it.
    assert rows["side"] == ["sell" if t["m"] else "buy" for t in expected]
    assert pages == -(-len(expected) // 1000)


async def test_finding_a_days_first_trade_takes_a_few_dozen_requests_and_reuses_what_it_saw(fake_binance, fake_time):
    async with client_for(fake_binance, fake_time) as client:
        first = await client.first_id_at(PRODUCT, DAY * 1000)
        searched = len(fake_binance.requests_to(TRADES_PATH))
        nxt = await client.first_id_at(PRODUCT, (DAY + 24 * HOUR_MS) * 1000)
        again = await client.first_id_at(PRODUCT, DAY * 1000)
        total = len(fake_binance.requests_to(TRADES_PATH))

    trades = list(fake_binance.market.trades_between(PRODUCT, DAY, DAY + 25 * HOUR_MS))
    assert first == trades[0]["a"]
    assert nxt == next(t["a"] for t in trades if t["T"] >= DAY + 24 * HOUR_MS)
    assert again == first
    assert searched < 60  # nine months back from now, through over a million ids
    assert total - searched < 40  # the second search starts from points the first one saw; the third is free but one


async def test_a_search_steps_over_ids_the_market_never_used(fake_binance, fake_time):
    # Coinbase's ids run on one by one; the fake's skip an outage's minutes, which a search must not trip on.
    fake_binance.market.outages = [(DAY - 2 * HOUR_MS, DAY + 3 * HOUR_MS)]
    async with client_for(fake_binance, fake_time) as client:
        assert await client.first_id_at(PRODUCT, DAY * 1000) == next(
            t["a"] for t in fake_binance.market.trades_between(PRODUCT, DAY, DAY + 4 * HOUR_MS)
        )
        _, rows = await collect(client.agg_trades(PRODUCT, DAY, DAY + 3 * HOUR_MS))
    assert rows == {}  # nothing traded in the outage


async def test_a_span_ending_after_the_newest_trade_reads_up_to_it(fake_binance, fake_time):
    fake_binance.now_ms = DAY + 10 * MINUTE_MS + 20_000
    async with client_for(fake_binance, fake_time) as client:
        _, rows = await collect(client.agg_trades(PRODUCT, DAY, DAY + HOUR_MS))
    expected = list(fake_binance.market.trades_between(PRODUCT, DAY, DAY + 10 * MINUTE_MS + 20_001))
    assert rows["agg_trade_id"] == [t["a"] for t in expected]


async def test_an_unknown_market_ends_the_run_with_coinbases_message(fake_binance, fake_time):
    async with client_for(fake_binance, fake_time) as client:
        with pytest.raises(ExchangeRequestError, match="NotFound"):
            await collect(client.agg_trades("NOPE-EUR", DAY, DAY + HOUR_MS))
        with pytest.raises(ExchangeRequestError, match="ProductID is invalid"):
            await collect(client.klines("NOPE-EUR", DAY, DAY + HOUR_MS))


async def test_requests_are_paced_and_a_429_pauses_them_for_its_retry_after(fake_binance, fake_time):
    fake_binance.fail_next(429, retry_after=7)
    async with client_for(fake_binance, fake_time) as client:
        started = fake_time.now
        _, rows = await collect(client.klines(PRODUCT, DAY, DAY + 900 * MINUTE_MS))
    assert len(rows["window_start"]) == 900
    # The 429 wasn't a failed attempt: the same request again after 7 s, then two more, 0.2 s apart.
    assert len(fake_binance.requests_to(CANDLES_PATH)) == 4
    assert fake_time.now - started == pytest.approx(7 + 0.2 + 0.2)


async def test_an_outage_is_retried_with_backoff_then_ends_the_run(fake_binance, fake_time):
    fake_binance.fail_next(503, count=2)
    async with client_for(fake_binance, fake_time, max_attempts=3) as client:
        _, rows = await collect(client.klines(PRODUCT, DAY, DAY + 10 * MINUTE_MS))
        assert len(rows["window_start"]) == 10
        assert [s for s in fake_time.sleeps if s >= 1] == [1.0, 2.0]

        fake_binance.fail_next(503, count=3)
        with pytest.raises(ExchangeUnavailable, match="HTTP 503, 3 attempts"):
            await collect(client.klines(PRODUCT, DAY, DAY + 10 * MINUTE_MS))
