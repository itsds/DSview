/**
 * useWatchlist.js
 *
 * The watchlist's numbers (Phase 5a): for every symbol, its last price and
 * its change since the UTC day's open, live. One /ws/candles socket per
 * symbol (through lib/reconnectingSocket.js; the chart's own symbol has a
 * second one, from useLiveCandles.js, which keeps the two independent) and
 * its newest 1D bar over REST, fetched again whenever a live candle starts
 * a new UTC day (lib/watchlist.js has the rules).
 *
 * Always live's prices, a replay or not: the watchlist is the market now,
 * as TradingView's stays during its bar replay.
 *
 * Returns a Map of symbol → row ({ last, lastTime, dayOpen, dayStart }).
 *
 * Author: @DS
 */

import { useEffect, useReducer, useRef } from "react";

import { fetchCandles } from "../api/candles.js";
import { BACKEND_WS_URL } from "../config.js";
import { openReconnectingSocket } from "../lib/reconnectingSocket.js";
import { EMPTY_ROW, applyDayBar, applyLiveCandle, wantsDayBar } from "../lib/watchlist.js";

// A day bar that comes back older than the day asked for (the day's first
// candle isn't stored yet) is asked for again at most this often.
const DAY_BAR_RETRY_MS = 60_000;

function reducer(rows, { symbol, apply }) {
  const row = rows.get(symbol) ?? EMPTY_ROW;
  const next = apply(row);
  if (next === row) return rows;
  return new Map(rows).set(symbol, next);
}

export function useWatchlist(symbols) {
  const [rows, dispatch] = useReducer(reducer, null, () => new Map());
  const asked = useRef(new Map()); // symbol -> when its day bar was last asked for
  const names = symbols.map((entry) => entry.symbol).join(",");

  useEffect(() => {
    if (names === "") return undefined;
    const closers = names.split(",").map((symbol) =>
      openReconnectingSocket(`${BACKEND_WS_URL}/ws/candles/${symbol}`, {
        onMessage: (data) => {
          let candle;
          try {
            candle = JSON.parse(data);
          } catch {
            return; // not a candle: nothing to show
          }
          dispatch({ symbol, apply: (row) => applyLiveCandle(row, candle) });
        },
      }),
    );
    return () => closers.forEach((close) => close());
  }, [names]);

  useEffect(() => {
    if (names === "") return;
    const now = Date.now();
    for (const symbol of names.split(",")) {
      const row = rows.get(symbol) ?? EMPTY_ROW;
      if (!wantsDayBar(row) || now - (asked.current.get(symbol) ?? -Infinity) < DAY_BAR_RETRY_MS) continue;
      asked.current.set(symbol, now);
      fetchCandles(symbol, { timeframe: "1D", limit: 1 })
        .then(([bar]) => bar && dispatch({ symbol, apply: (current) => applyDayBar(current, bar) }))
        .catch((error) => console.error(`Loading ${symbol}'s day for the watchlist failed:`, error));
    }
  }, [names, rows]);

  return rows;
}
