/**
 * useSymbols.js
 *
 * The symbols DSView ingests (Phase 5a) and which one the chart shows.
 *
 * useSymbols() fetches GET /symbols, retrying with backoff (1 s doubling
 * to 30 s, as the sockets do) until the backend answers, and keeps the
 * last answer in localStorage, so a reload has the list (and the chart its
 * symbol's decimals and footprint step) before the backend has answered.
 *
 * useSelectedSymbol(symbols) is the chart's symbol, remembered across
 * reloads: the saved one while the list has it, else the list's first
 * (lib/symbols.js's chooseSymbol()).
 *
 * Author: @DS
 */

import { useCallback, useEffect, useState } from "react";

import { fetchSymbols } from "../api/symbols.js";
import { RETRY_INITIAL_MS, RETRY_MAX_MS } from "../lib/reconnectingSocket.js";
import { chooseSymbol, parseSymbols } from "../lib/symbols.js";

const LIST_KEY = "dsview.symbols";
const SELECTED_KEY = "dsview.symbol";

function read(key) {
  try {
    return localStorage.getItem(key);
  } catch {
    return null; // storage blocked
  }
}

function write(key, value) {
  try {
    localStorage.setItem(key, value);
  } catch {
    // Storage full or blocked: it just won't be remembered.
  }
}

function cachedList() {
  try {
    return parseSymbols(JSON.parse(read(LIST_KEY) ?? "[]"));
  } catch {
    return [];
  }
}

export function useSymbols() {
  const [symbols, setSymbols] = useState(cachedList);

  useEffect(() => {
    let cancelled = false;
    let timer = null;
    let delay = RETRY_INITIAL_MS;
    const load = () => {
      fetchSymbols()
        .then((list) => {
          if (cancelled) return;
          setSymbols(list);
          // Stored in GET /symbols' own shape, so cachedList() parses it the same way.
          write(LIST_KEY, JSON.stringify(list.map(toWire)));
        })
        .catch((error) => {
          if (cancelled) return;
          console.error("Loading the symbols failed:", error);
          timer = setTimeout(load, delay);
          delay = Math.min(delay * 2, RETRY_MAX_MS);
        });
    };
    load();
    return () => {
      cancelled = true;
      clearTimeout(timer);
    };
  }, []);

  return symbols;
}

function toWire(entry) {
  return {
    symbol: entry.symbol,
    exchange: entry.exchange,
    base: entry.base,
    quote: entry.quote,
    price_decimals: entry.priceDecimals,
    footprint_step: String(entry.footprintStep),
    whale_threshold_usd: entry.whaleThresholdUsd === null ? null : String(entry.whaleThresholdUsd),
  };
}

export function useSelectedSymbol(symbols) {
  const [saved, setSaved] = useState(() => read(SELECTED_KEY));
  const select = useCallback((symbol) => {
    setSaved(symbol);
    write(SELECTED_KEY, symbol);
  }, []);
  return [chooseSymbol(saved, symbols), select];
}
