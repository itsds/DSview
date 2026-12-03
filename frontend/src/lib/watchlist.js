/**
 * watchlist.js
 *
 * One watchlist row's numbers (Phase 5a): a symbol's last price and its
 * change since the UTC day's open, as TradingView's watchlist shows them.
 * Pure functions over a row { last, lastTime, dayOpen, dayStart }, so
 * hooks/useWatchlist.js keeps no logic of its own and Vitest tests this.
 *
 * Two sources: the symbol's live 1m candles (/ws/candles, the same socket
 * the chart uses), whose close is the last price, and its newest 1D bar
 * over REST, whose open is the day's (the first stored minute of the UTC
 * day, the bar the chart draws on 1D) and whose close stands in for the
 * last price until the socket's first candle. Once a live candle starts a
 * new UTC day, the day's open is fetched again (wantsDayBar()).
 *
 * Author: @DS
 */

import { DAY_SECONDS } from "./timeframes.js";

export const EMPTY_ROW = Object.freeze({ last: null, lastTime: null, dayOpen: null, dayStart: null });

function seconds(iso) {
  return Math.floor(Date.parse(iso) / 1000);
}

/** The UTC day a time (Unix seconds) falls in, as the day's first second. */
export function utcDayStart(time) {
  return Math.floor(time / DAY_SECONDS) * DAY_SECONDS;
}

/** A row with a live 1m candle ({ window_start, close }) applied: never moved back by an older minute's revision. */
export function applyLiveCandle(row, candle) {
  const time = seconds(candle.window_start);
  const close = Number(candle.close);
  if (!Number.isFinite(time) || !Number.isFinite(close)) return row;
  if (row.lastTime !== null && time < row.lastTime) return row;
  return { ...row, last: close, lastTime: time };
}

/** A row with the symbol's newest 1D bar ({ window_start, open, close }) applied: never an older day than it has. */
export function applyDayBar(row, bar) {
  const start = seconds(bar.window_start);
  const open = Number(bar.open);
  if (!Number.isFinite(start) || !Number.isFinite(open)) return row;
  if (row.dayStart !== null && start < row.dayStart) return row;
  const next = { ...row, dayOpen: open, dayStart: start };
  if (row.last === null) {
    // Until the live socket's first candle: the bar's close, as of no later than the day's start.
    next.last = Number(bar.close);
    next.lastTime = start;
  }
  return next;
}

/** Whether the row's day open is missing or from an earlier UTC day than its last price. */
export function wantsDayBar(row) {
  if (row.dayStart === null) return true;
  return row.lastTime !== null && utcDayStart(row.lastTime) > row.dayStart;
}

/** { change, percent } since the day's open, or null without both numbers from the same UTC day. */
export function dayChange(row) {
  if (row.last === null || row.dayOpen === null || row.dayOpen === 0) return null;
  if (row.lastTime !== null && utcDayStart(row.lastTime) !== row.dayStart) return null;
  const change = row.last - row.dayOpen;
  return { change, percent: (change / row.dayOpen) * 100 };
}
