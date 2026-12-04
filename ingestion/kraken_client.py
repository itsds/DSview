"""
kraken_client.py

Kraken's WebSocket v2 as a BaseExchangeClient (Phase 5b): the public
`trade` channel for every subscribed market. No key needed. Trades only:
Kraken's book comes as a snapshot plus changes, which only the order book
work (Phase 7) will keep.

Kraken's `side` is the taker's ("The side of the taker order"), DSView's
own. `trade_id` is "a sequence number, unique per book", so per market.
Prices and quantities are JSON numbers, which json.loads() would turn
into floats and round; they're parsed straight to Decimal instead, keeping
Kraken's exact digits. Subscribing asks for a snapshot (Kraken's last 50
trades per market), which trade_ids.py turns into the gap a reconnect
missed, without repeats.

    {"channel": "trade", "type": "update", "data": [{"symbol": "BTC/USD",
      "side": "buy", "price": 54229.4, "qty": 0.00028019, "ord_type": "market",
      "trade_id": 118692997, "timestamp": "2026-12-03T16:34:13.891520Z"}]}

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


class KrakenClient(BaseExchangeClient):
    """Trades for a set of DSView symbols (KRAKEN_BTCUSD, ...) from Kraken's WebSocket v2."""

    WS_URL = "wss://ws.kraken.com/v2"

    def __init__(
        self,
        symbols: List[str],
        on_event: OnEventCallback,
        max_reconnect_delay: float = 60.0,
        url: str = WS_URL,
    ) -> None:
        super().__init__(symbols, on_event, max_reconnect_delay)
        self._url = url
        # Kraken's pairs (BTC/USD) -> DSView's symbols (KRAKEN_BTCUSD).
        self._symbol_of: Dict[str, str] = {instrument(symbol).native_symbol: symbol for symbol in self.symbols}
        self._gate = TradeIdGate("Kraken")

    @property
    def ws_url(self) -> str:
        return self._url

    def build_subscription_message(self) -> str:
        return json.dumps(
            {"method": "subscribe", "params": {"channel": "trade", "symbol": list(self._symbol_of), "snapshot": True}}
        )

    async def parse_message(self, raw_message: str) -> List[MarketEvent]:
        message = json.loads(raw_message, parse_float=Decimal)
        if message.get("channel") == "trade":
            return self._admitted(message.get("data", []), snapshot=message.get("type") == "snapshot")
        if message.get("method") == "subscribe" and not message.get("success"):
            logger.error("Kraken: subscription refused: %s", message.get("error") or message)
        # heartbeat, status, acknowledgements: nothing to send.
        return []

    def _admitted(self, trades: List[dict], snapshot: bool) -> List[MarketEvent]:
        """One message's trades as TradeEvents, oldest first, less those trade_ids.py holds back."""
        by_market: Dict[str, Dict[int, dict]] = {}
        for trade in trades:
            symbol = self._symbol_of.get(trade.get("symbol"))
            if symbol is None:
                logger.debug("Kraken: trade for unsubscribed pair %s, skipping", trade.get("symbol"))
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
            exchange=Exchange.KRAKEN,
            symbol=symbol,
            event_time=parse_rfc3339(trade["timestamp"]),
            trade_id=str(int(trade["trade_id"])),
            price=Decimal(trade["price"]),
            quantity=Decimal(trade["qty"]),
            side=Side(trade["side"].lower()),
        )
