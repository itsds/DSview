/**
 * symbols.js
 *
 * The symbols DSView ingests (Phase 5a), as GET /symbols lists them
 * (backend/routers/symbols.py, from config/settings.py's catalogue), and
 * which one the chart shows. Pure functions; hooks/useSymbols.js fetches
 * and remembers.
 *
 * An instrument is { symbol, exchange, base, quote, priceDecimals,
 * footprintStep, whaleThresholdUsd }: how many decimals its prices are
 * shown with, how far apart its stored footprint levels are, and the
 * notional that makes one of its trades a whale. The frontend keeps no
 * copy of any of them, so a symbol added in the settings needs no change
 * here.
 *
 * Author: @DS
 */

// Before GET /symbols has ever answered, and what a symbol the list
// doesn't have is shown with: BTCUSDT's, what every symbol had before 5a.
export const DEFAULT_SYMBOL = "BTCUSDT";
const DEFAULTS = { exchange: "binance", quote: "", priceDecimals: 2, footprintStep: 1, whaleThresholdUsd: null };

function positive(value) {
  const number = Number(value);
  return Number.isFinite(number) && number > 0 ? number : null;
}

/** GET /symbols' body as instruments; entries without a symbol are skipped, missing numbers take the defaults. */
export function parseSymbols(json) {
  if (!Array.isArray(json)) return [];
  return json
    .filter((entry) => entry && typeof entry.symbol === "string" && entry.symbol !== "")
    .map((entry) => ({
      symbol: entry.symbol,
      exchange: entry.exchange ?? DEFAULTS.exchange,
      base: entry.base || entry.symbol,
      quote: entry.quote ?? DEFAULTS.quote,
      priceDecimals: Number.isInteger(entry.price_decimals) && entry.price_decimals >= 0 ? entry.price_decimals : DEFAULTS.priceDecimals,
      footprintStep: positive(entry.footprint_step) ?? DEFAULTS.footprintStep,
      whaleThresholdUsd: positive(entry.whale_threshold_usd),
    }));
}

/** `symbol`'s instrument from the list, or the defaults if the list doesn't have it (yet). */
export function instrumentFor(symbols, symbol) {
  return symbols.find((entry) => entry.symbol === symbol) ?? { symbol, base: symbol, ...DEFAULTS };
}

/**
 * The symbol to show: the saved one while the list has it (or there's no
 * list yet), else the list's first, else DEFAULT_SYMBOL.
 */
export function chooseSymbol(saved, symbols) {
  if (symbols.length === 0) return saved || DEFAULT_SYMBOL;
  if (saved && symbols.some((entry) => entry.symbol === saved)) return saved;
  return symbols[0].symbol;
}

/** A price at the symbol's decimals: 97000.10, 187.45. */
export function formatPrice(value, decimals = DEFAULTS.priceDecimals) {
  return Number(value).toFixed(decimals);
}
