"""Tests for ingestion/kraken_client.py: Kraken v2 trade frames in, canonical trades out."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import List

from kraken_client import KrakenClient


async def _ignore(event) -> None:
    pass


def _client(symbols=("KRAKEN_BTCUSD", "KRAKEN_ETHUSD")) -> KrakenClient:
    return KrakenClient(symbols=list(symbols), on_event=_ignore)


def _trade_json(trade_id: int, side: str = "buy", symbol: str = "BTC/USD", price: str = "54229.4", qty: str = "0.00028019") -> str:
    # Written out as text: Kraken's numbers are JSON numbers, and the test
    # must send exactly the digits Kraken would.
    return (
        f'{{"symbol":"{symbol}","side":"{side}","price":{price},"qty":{qty},"ord_type":"market",'
        f'"trade_id":{trade_id},"timestamp":"2026-12-03T16:33:18.326266Z"}}'
    )


def _frame(kind: str, trades: List[str]) -> str:
    # The shape of a real v2 trade message (recorded 2026-12-03), oldest first.
    return f'{{"channel":"trade","type":"{kind}","data":[{",".join(trades)}]}}'


def test_subscribes_to_the_trade_channel_with_a_snapshot_by_kraken_pair():
    assert json.loads(_client().build_subscription_message()) == {
        "method": "subscribe", "params": {"channel": "trade", "symbol": ["BTC/USD", "ETH/USD"], "snapshot": True},
    }


async def test_a_trade_becomes_a_canonical_trade_with_krakens_exact_digits():
    client = _client()
    await client.parse_message(_frame("snapshot", [_trade_json(99)]))
    # 0.1 + 0.2-style digits a float can't hold; and a trailing zero Kraken keeps.
    [trade] = await client.parse_message(_frame("update", [_trade_json(100, price="1617.50", qty="0.30000000000000004", symbol="ETH/USD")]))
    assert trade.price == Decimal("1617.50") and str(trade.price) == "1617.50"
    assert trade.quantity == Decimal("0.30000000000000004")
    assert (trade.exchange, trade.symbol, trade.trade_id) == ("kraken", "KRAKEN_ETHUSD", "100")
    assert trade.event_time == datetime(2026, 12, 3, 16, 33, 18, 326266, tzinfo=timezone.utc)


async def test_krakens_side_is_already_the_takers():
    client = _client()
    await client.parse_message(_frame("snapshot", [_trade_json(1)]))
    bought, sold = await client.parse_message(_frame("update", [_trade_json(2, side="buy"), _trade_json(3, side="sell")]))
    assert (bought.side, sold.side) == ("buy", "sell")


async def test_a_whole_price_reads_too():
    client = _client()
    await client.parse_message(_frame("snapshot", [_trade_json(1)]))
    [trade] = await client.parse_message(_frame("update", [_trade_json(2, price="54000")]))
    assert trade.price == Decimal("54000")


async def test_snapshots_fill_a_reconnects_gap_and_nothing_repeats():
    client = _client()
    assert await client.parse_message(_frame("snapshot", [_trade_json(i) for i in range(1, 51)])) == []
    assert [e.trade_id for e in await client.parse_message(_frame("update", [_trade_json(51)]))] == ["51"]
    # A reconnect's snapshot: the last 50, of which 52..60 were missed.
    events = await client.parse_message(_frame("snapshot", [_trade_json(i) for i in range(11, 61)]))
    assert [e.trade_id for e in events] == [str(i) for i in range(52, 61)]


async def test_status_heartbeats_and_acknowledgements_yield_nothing(caplog):
    client = _client()
    status = '{"channel":"status","type":"update","data":[{"version":"2.0.10","system":"online","api_version":"v2","connection_id":17586168292522761954}]}'
    heartbeat = '{"channel":"heartbeat"}'
    ack = '{"method":"subscribe","result":{"channel":"trade","snapshot":true,"symbol":"BTC/USD"},"success":true}'
    refused = '{"method":"subscribe","error":"Currency pair not supported XYZ/USD","success":false,"symbol":"XYZ/USD"}'
    with caplog.at_level(logging.ERROR, logger="kraken_client"):
        for message in (status, heartbeat, ack, refused):
            assert await client.parse_message(message) == []
    [record] = caplog.records
    assert "Currency pair not supported" in record.getMessage()
