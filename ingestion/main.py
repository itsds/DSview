"""
main.py

Ingestion service entrypoint.

Wires exchange clients to the Kafka producer and runs them concurrently:
one client per exchange SYMBOLS has markets on (config/settings.py's
INSTRUMENTS says which), each on its own connection, so one exchange's
outage never touches another's trades. This is deliberately the only
place that imports both the concrete exchange clients and the producer — base_client.py and the clients
themselves stay decoupled from Kafka, as documented in producer.py.

Author: @DS
"""

from __future__ import annotations

import asyncio
import logging
import signal
from typing import Dict, List, Type

from config.settings import KAFKA_BOOTSTRAP_SERVERS, PIPELINE, SYMBOLS, symbols_on, uncatalogued

from base_client import BaseExchangeClient
from binance_client import BinanceClient
from coinbase_client import CoinbaseClient
from kraken_client import KrakenClient
from producer import MarketDataProducer
from schema import Exchange, MarketEvent

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger(__name__)


async def run() -> None:
    if not PIPELINE.is_live:
        # Exchange data is live's: the replay pipeline is fed from Bronze by replay/.
        raise SystemExit(f"ingestion feeds the live pipeline only (DSVIEW_PIPELINE is {PIPELINE.name!r})")
    for symbol in uncatalogued(SYMBOLS):
        # It still flows, at BTCUSDT's $1 footprint step and 2 decimals, which suit few other markets.
        logger.warning("%s isn't in config/settings.py's INSTRUMENTS: add it there for its own footprint step and price decimals", symbol)
    producer = MarketDataProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    await producer.start()

    async def on_event(event: MarketEvent) -> None:
        await producer.send(event)

    adapters: Dict[str, Type[BaseExchangeClient]] = {
        Exchange.BINANCE.value: BinanceClient,
        Exchange.COINBASE.value: CoinbaseClient,
        Exchange.KRAKEN.value: KrakenClient,
    }
    clients: List[BaseExchangeClient] = []
    for exchange, client_class in adapters.items():
        symbols = symbols_on(exchange, SYMBOLS)
        if symbols:
            logger.info("%s: %s", exchange, ", ".join(symbols))
            clients.append(client_class(symbols=symbols, on_event=on_event))

    stop_event = asyncio.Event()

    def _handle_shutdown_signal() -> None:
        logger.info("Shutdown signal received")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_shutdown_signal)

    client_tasks = [asyncio.create_task(client.start()) for client in clients]

    await stop_event.wait()

    logger.info("Stopping ingestion clients...")
    for client in clients:
        await client.stop()
    await asyncio.gather(*client_tasks, return_exceptions=True)

    await producer.stop()
    logger.info("Ingestion service stopped cleanly")


if __name__ == "__main__":
    asyncio.run(run())
