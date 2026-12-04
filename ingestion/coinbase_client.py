"""
coinbase_client.py

Coinbase Advanced Trade's public market data feed as a BaseExchangeClient
(Phase 5b): the `market_trades` channel for every subscribed market, plus
`heartbeats`, which keeps the subscriptions open through a quiet spell
(Coinbase closes a channel that sends nothing for a minute or so). Public
channels need no key. Trades only: Coinbase's book comes as a snapshot
plus changes, which only the order book work (Phase 7) will keep.

**`side` is the maker's** ("The maker's side of the trade", Coinbase's
docs), the opposite of DSView's taker side: a taker buy lifts a resting
sell, which Coinbase reports as SELL. Checked on the live feed at Phase
5b's kickoff: every multi-price sweep by one taker order ran against the
side reported. So every trade's side is flipped here.

A message carries one market's trades from the last 250 ms, newest first,
with prices and sizes as strings; the first message per market after
subscribing is a snapshot of its last 100 trades, which trade_ids.py
turns into the gap a reconnect missed, without repeats. Times drop
trailing zeros, hence timestamps.py.

    {"channel": "market_trades", "timestamp": "...", "sequence_num": 0,
     "events": [{"type": "update", "trades": [{"trade_id": "1158256637",
       "product_id": "BTC-USD", "price": "54229.42", "size": "0.00028019",
       "time": "2026-12-03T16:34:13.89152Z", "side": "SELL"}, ...]}]}

Author: @DS
"""

from __future__ import annotations

import json
import logging
from decimal import Decimal
from typing import Dict, List

from config.settings import instrument

from base_client import BaseExchangeClient, OnEventCallback
from schema import Exchange, MarketEvent, Side, TradeEvent
from timestamps import parse_rfc3339
from trade_ids import TradeIdGate

logger = logging.getLogger(__name__)

# Coinbase's maker side -> DSView's taker side.
_TAKER_SIDE = {"BUY": Side.SELL, "SELL": Side.BUY}


class CoinbaseClient(BaseExchangeClient):
    """Trades for a set of DSView symbols (COINBASE_BTCUSD, ...) from Coinbase Advanced Trade."""

    WS_URL = "wss://advanced-trade-ws.coinbase.com"

    def __init__(
        self,
        symbols: List[str],
        on_event: OnEventCallback,
        max_reconnect_delay: float = 60.0,
        url: str = WS_URL,
    ) -> None:
        super().__init__(symbols, on_event, max_reconnect_delay)
        self._url = url
        # Coinbase's product ids (BTC-USD) -> DSView's symbols (COINBASE_BTCUSD).
        self._symbol_of: Dict[str, str] = {instrument(symbol).native_symbol: symbol for symbol in self.symbols}
        self._gate = TradeIdGate("Coinbase")

    @property
    def ws_url(self) -> str:
        return self._url

    def build_subscription_message(self) -> List[str]:
        # "You must send a unique subscription message for each channel."
        return [
            json.dumps({"type": "subscribe", "channel": "market_trades", "product_ids": list(self._symbol_of)}),
            json.dumps({"type": "subscribe", "channel": "heartbeats"}),
        ]

    async def parse_message(self, raw_message: str) -> List[MarketEvent]:
        message = json.loads(raw_message)
        if message.get("channel") == "market_trades":
            events: List[MarketEvent] = []
            for batch in message.get("events", []):
                events.extend(self._admitted(batch.get("trades", []), snapshot=batch.get("type") == "snapshot"))
            return events
        if message.get("type") == "error":
            logger.warning("Coinbase: error message %s", message.get("message") or message)
        # heartbeats, subscriptions and anything new: nothing to send.
        return []

    def _admitted(self, trades: List[dict], snapshot: bool) -> List[MarketEvent]:
        """One message's trades as TradeEvents, oldest first, less those trade_ids.py holds back."""
        by_market: Dict[str, Dict[int, dict]] = {}
        for trade in trades:
            symbol = self._symbol_of.get(trade.get("product_id"))
            if symbol is None:
                logger.debug("Coinbase: trade for unsubscribed product %s, skipping", trade.get("product_id"))
                continue
            by_market.setdefault(symbol, {})[int(trade["trade_id"])] = trade
        events: List[MarketEvent] = []
        for symbol, by_id in by_market.items():
            for trade_id in self._gate.admit(symbol, by_id, snapshot):
                events.append(self._to_trade_event(symbol, by_id[trade_id]))
        return events

    @staticmethod
    def _to_trade_event(symbol: str, trade: dict) -> TradeEvent:
        return TradeEvent(
            exchange=Exchange.COINBASE,
            symbol=symbol,
            event_time=parse_rfc3339(trade["time"]),
            trade_id=str(int(trade["trade_id"])),
            price=Decimal(trade["price"]),
            quantity=Decimal(trade["size"]),
            side=_TAKER_SIDE[trade["side"].upper()],
        )
