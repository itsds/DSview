"""Tests for ingestion/coinbase_client.py: Coinbase market_trades frames in, canonical trades out."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from decimal import Decimal
from typing import List

import websockets

from coinbase_client import CoinbaseClient
from schema import TradeEvent

from helpers import async_wait_for


async def _ignore(event) -> None:
    pass


def _client(symbols=("COINBASE_BTCUSD", "COINBASE_ETHUSD"), on_event=_ignore, url=CoinbaseClient.WS_URL) -> CoinbaseClient:
    return CoinbaseClient(symbols=list(symbols), on_event=on_event, url=url)


def _trade(trade_id: int, side: str = "SELL", product: str = "BTC-USD", price: str = "54229.42", size: str = "0.00028019",
           time: str = "2026-12-03T16:34:13.89152Z") -> dict:
    return {"product_id": product, "trade_id": str(trade_id), "price": price, "size": size, "time": time, "side": side}


def _frame(kind: str, trades: List[dict]) -> str:
    # The shape of a real market_trades message (recorded 2026-12-03): one
    # market's trades, newest first.
    trades = sorted(trades, key=lambda t: -int(t["trade_id"]))
    return json.dumps({
        "channel": "market_trades", "client_id": "", "timestamp": "2026-12-03T16:34:14.147687365Z", "sequence_num": 3,
        "events": [{"type": kind, "trades": trades}],
    })


def test_subscribes_to_market_trades_and_heartbeats_by_coinbase_product_id():
    market_trades, heartbeats = (json.loads(m) for m in _client().build_subscription_message())
    assert market_trades == {"type": "subscribe", "channel": "market_trades", "product_ids": ["BTC-USD", "ETH-USD"]}
    assert heartbeats == {"type": "subscribe", "channel": "heartbeats"}


async def test_a_trade_becomes_a_canonical_trade_with_the_takers_side():
    client = _client()
    await client.parse_message(_frame("snapshot", [_trade(100)]))
    # Coinbase's side is the maker's: SELL means a resting sell was lifted by a taker buy.
    [lifted] = await client.parse_message(_frame("update", [_trade(101, side="SELL")]))
    [hit] = await client.parse_message(_frame("update", [_trade(102, side="BUY")]))
    assert isinstance(lifted, TradeEvent)
    assert (lifted.side, hit.side) == ("buy", "sell")
    assert lifted.exchange == "coinbase"
    assert lifted.symbol == "COINBASE_BTCUSD"
    assert lifted.trade_id == "101"
    assert lifted.price == Decimal("54229.42") and lifted.quantity == Decimal("0.00028019")
    assert lifted.event_time == datetime(2026, 12, 3, 16, 34, 13, 891520, tzinfo=timezone.utc)


async def test_a_batch_comes_out_oldest_first():
    client = _client()
    await client.parse_message(_frame("snapshot", [_trade(10)]))
    events = await client.parse_message(_frame("update", [_trade(i) for i in (11, 12, 13)]))
    assert [e.trade_id for e in events] == ["11", "12", "13"]


async def test_the_first_snapshot_is_skipped_and_repeats_are_dropped():
    client = _client()
    assert await client.parse_message(_frame("snapshot", [_trade(i) for i in range(1, 101)])) == []
    events = await client.parse_message(_frame("update", [_trade(100), _trade(101)]))
    assert [e.trade_id for e in events] == ["101"]


async def test_each_market_keeps_its_own_ids():
    client = _client()
    await client.parse_message(_frame("snapshot", [_trade(500)]))
    await client.parse_message(_frame("snapshot", [_trade(7, product="ETH-USD")]))
    [eth] = await client.parse_message(_frame("update", [_trade(8, product="ETH-USD", price="1618.24")]))
    assert (eth.symbol, eth.trade_id, eth.price) == ("COINBASE_ETHUSD", "8", Decimal("1618.24"))


async def test_heartbeats_subscriptions_errors_and_other_products_yield_nothing():
    client = _client()
    heartbeat = {"channel": "heartbeats", "timestamp": "2026-12-03T16:34:14Z", "sequence_num": 11,
                 "events": [{"current_time": "2026-12-03 16:34:14.6 +0000 UTC", "heartbeat_counter": 4169}]}
    subscriptions = {"channel": "subscriptions", "events": [{"subscriptions": {"market_trades": ["BTC-USD"]}}]}
    error = {"type": "error", "message": "failure to subscribe"}
    for message in (heartbeat, subscriptions, error):
        assert await client.parse_message(json.dumps(message)) == []
    assert await client.parse_message(_frame("update", [_trade(1, product="DOGE-USD")])) == []


async def test_a_reconnect_resubscribes_and_fills_its_gap_from_the_snapshot():
    connections = 0
    subscriptions: List[dict] = []

    async def handler(ws) -> None:
        nonlocal connections
        connections += 1
        subscriptions.extend([json.loads(await ws.recv()), json.loads(await ws.recv())])
        if connections == 1:
            await ws.send(_frame("snapshot", [_trade(i) for i in range(1, 4)]))
            await ws.send(_frame("update", [_trade(4), _trade(5)]))
            return  # hang up, as an exchange drops a connection
        # Trades 6 and 7 happened while the client was away.
        await ws.send(_frame("snapshot", [_trade(i) for i in range(3, 8)]))
        await ws.send(_frame("update", [_trade(8)]))
        await asyncio.sleep(30)

    events: List[TradeEvent] = []

    async def on_event(event: TradeEvent) -> None:
        events.append(event)

    async with websockets.serve(handler, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        client = _client(["COINBASE_BTCUSD"], on_event=on_event, url=f"ws://127.0.0.1:{port}")
        task = asyncio.create_task(client.start())
        try:
            await async_wait_for(lambda: len(events) >= 5, timeout=10)
        finally:
            await client.stop()
            await asyncio.wait_for(task, timeout=5)

    assert [e.trade_id for e in events] == ["4", "5", "6", "7", "8"]
    assert [s["channel"] for s in subscriptions] == ["market_trades", "heartbeats"] * 2
