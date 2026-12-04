/**
 * symbols.js
 *
 * The symbols DSView ingests (Phase 5a), as GET /symbols lists them
 * (backend/routers/symbols.py, from config/settings.py's catalogue), and
 * which one the chart shows. Pure functions; hooks/useSymbols.js fetches
 * and remembers.
 *
 * An instrument is { symbol, exchange, base, quote, displayName,
 * exchangeSymbol, ratioSymbol, priceDecimals, footprintStep,
 * whaleThresholdUsd }: how many decimals its prices are shown with, how
 * far apart its stored footprint levels are, and the notional that makes
 * one of its trades a whale. The frontend keeps no copy of any of them,
 * so a symbol added in the settings needs no change here.
 *
 * Since Phase 5b markets of three exchanges sit side by side, so a market
 * is shown by its pair as a trader reads it and its exchange
 * (`marketName()`: "BTCUSD · Kraken"), never DSView's own id
 * (KRAKEN_BTCUSD), which only the API sees. `ratioSymbol` is the Binance
 * perpetual whose long/short ratios its chart shows (its coin's, off
 * Binance).
 *
 * Author: @DS
 */

// Before GET /symbols has ever answered, and what a symbol the list
// doesn't have is shown with: BTCUSDT's, what every symbol had before 5a.
export const DEFAULT_SYMBOL = "BTCUSDT";
const DEFAULTS = { exchange: "binance", quote: "", priceDecimals: 2, footprintStep: 1, whaleThresholdUsd: null };
const EXCHANGE_NAMES = { binance: "Binance", coinbase: "Coinbase", kraken: "Kraken" };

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
      displayName: entry.display_name || entry.symbol,
      exchangeSymbol: entry.exchange_symbol || entry.symbol,
      ratioSymbol: entry.ratio_symbol || entry.symbol,
      priceDecimals: Number.isInteger(entry.price_decimals) && entry.price_decimals >= 0 ? entry.price_decimals : DEFAULTS.priceDecimals,
      footprintStep: positive(entry.footprint_step) ?? DEFAULTS.footprintStep,
      whaleThresholdUsd: positive(entry.whale_threshold_usd),
    }));
}

/** `symbol`'s instrument from the list, or the defaults if the list doesn't have it (yet). */
export function instrumentFor(symbols, symbol) {
  return (
    symbols.find((entry) => entry.symbol === symbol) ?? {
      symbol,
      base: symbol,
      displayName: symbol,
      exchangeSymbol: symbol,
      ratioSymbol: symbol,
      ...DEFAULTS,
    }
  );
}

/** An exchange as people write it: "Coinbase" for "coinbase". */
export function exchangeName(exchange) {
  const id = String(exchange ?? "");
  return EXCHANGE_NAMES[id] ?? id.charAt(0).toUpperCase() + id.slice(1);
}

/** A market as the page names it: its pair, then its exchange ("BTCUSD · Kraken"). */
export function marketName(instrument) {
  return `${instrument.displayName} · ${exchangeName(instrument.exchange)}`;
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
