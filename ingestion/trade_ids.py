"""
trade_ids.py

Which trades an exchange adapter passes on, by each market's trade id
(Phase 5b): for exchanges that number every market's trades one by one
and send recent trades again whenever a connection subscribes, which
Coinbase (100 per market) and Kraken (50) both do.

Re-sent trades must not reach Kafka twice: the candle aggregator counts
every trade it reads (only Silver deduplicates), so a reconnect would add
its snapshot's trades to their candles a second time. And they're worth
having once: on a reconnect they're the trades that happened while the
connection was down, as far back as the snapshot reaches. So, per market:

- the first snapshot a process sees is only a starting point: its trades
  may already be on the topic from the previous run (a restart within a
  minute), so none is sent, and the newest id is remembered;
- after that, any trade, snapshot or update, is sent only if its id is
  past the last one sent, which fills a reconnect's gap from its snapshot
  and drops any repeat;
- a jump past the next id means trades were missed (an outage longer
  than a snapshot reaches back, or a dropped message), logged with how
  many.

Each message's trades are offered per market, as a batch, and come back
oldest first (Coinbase lists each batch newest first). Binance's adapter
doesn't need this: its stream sends no snapshot.

Author: @DS
"""

from __future__ import annotations

import logging
from typing import Dict, Iterable, List

logger = logging.getLogger(__name__)


class TradeIdGate:
    """Per market, the id of the newest trade passed on; see the module docstring."""

    def __init__(self, exchange: str) -> None:
        self._exchange = exchange
        self._last: Dict[str, int] = {}

    def admit(self, symbol: str, trade_ids: Iterable[int], snapshot: bool) -> List[int]:
        """
        Which of one message's trades for `symbol` to send, oldest first. A
        snapshot is judged whole, which is why this takes a batch: the first
        one's trades all stay unsent, however many there are.
        """
        ids = sorted(trade_ids)
        if not ids:
            return []
        last = self._last.get(symbol)
        if last is None and snapshot:
            # Only says where the market is; a previous run may have sent them.
            self._last[symbol] = ids[-1]
            return []
        admitted = ids if last is None else [trade_id for trade_id in ids if trade_id > last]
        if not admitted:
            return []
        if last is not None and admitted[0] > last + 1:
            logger.warning(
                "%s %s: %d trades missed (ids %d to %d)%s",
                self._exchange,
                symbol,
                admitted[0] - last - 1,
                last + 1,
                admitted[0] - 1,
                " before this snapshot reaches back" if snapshot else "",
            )
        self._last[symbol] = admitted[-1]
        return admitted
