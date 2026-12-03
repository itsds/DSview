"""
main.py

Backend service entrypoint (FastAPI). Wires up the WebSocket
live-candle push (routers/ws.py, from Redis), the REST historical-candles
endpoint (routers/candles.py, reading Postgres's candles_1m with each
candle's indicators from candle_indicators), the WebSocket live-indicator
push (routers/indicators.py, from Redis), the volume footprint
(routers/footprint.py: history and profiles from Postgres's footprint_1m,
the live minute from Redis), the WebSocket whale-alert feed
(routers/whales.py, from Kafka's alerts.whales), the replay's controls
(routers/replay.py, handed to replay/replay_service.py through Redis),
the backtest results (routers/backtests.py, from Postgres; live only),
the long/short ratios (routers/futures_ratios.py: history from Postgres,
changes announced through Redis; live only) and the symbols with their
catalogue entries (routers/symbols.py, from config/settings.py; Phase 5a).

Every data route serves the live pipeline by default and the replay's with
`?pipeline=replay` (routers/pipelines.py, Phase 4a).

Run from backend/ (matching ingestion/streaming's flat-import
convention), with the repo root on PYTHONPATH (see config/settings.py):

    cd backend && uvicorn main:app --reload --port 8000

Author: @DS
"""

from __future__ import annotations

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from config.settings import CORS_ALLOWED_ORIGINS

from routers.backtests import router as backtests_router
from routers.candles import router as candles_router
from routers.footprint import router as footprint_router
from routers.futures_ratios import router as futures_ratios_router
from routers.indicators import router as indicators_router
from routers.replay import router as replay_router
from routers.symbols import router as symbols_router
from routers.whales import router as whales_router
from routers.ws import router as ws_router

app = FastAPI(title="DSView Backend")

# REST (unlike the WebSocket router) is subject to browser CORS: the
# frontend's Vite dev server and this API run on different ports, which
# counts as a different origin. Once the frontend has a real deployed URL,
# set DSVIEW_CORS_ALLOWED_ORIGINS rather than editing this.
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ALLOWED_ORIGINS,
    allow_methods=["GET", "POST"],  # POST: the replay's controls (routers/replay.py)
    allow_headers=["*"],
)

app.include_router(ws_router)
app.include_router(candles_router)
app.include_router(indicators_router)
app.include_router(footprint_router)
app.include_router(whales_router)
app.include_router(replay_router)
app.include_router(backtests_router)
app.include_router(futures_ratios_router)
app.include_router(symbols_router)


@app.get("/health")
async def health() -> dict:
    return {"status": "ok"}
