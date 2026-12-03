import { describe, expect, it } from "vitest";

import { DEFAULT_SYMBOL, chooseSymbol, formatPrice, instrumentFor, parseSymbols } from "./symbols.js";

const WIRE = [
  { symbol: "BTCUSDT", exchange: "binance", base: "BTC", quote: "USDT", price_decimals: 2, footprint_step: "1", whale_threshold_usd: "100000" },
  { symbol: "SOLUSDT", exchange: "binance", base: "SOL", quote: "USDT", price_decimals: 2, footprint_step: "0.01", whale_threshold_usd: "25000" },
];

describe("parseSymbols", () => {
  it("reads GET /symbols' entries, decimal strings as numbers", () => {
    expect(parseSymbols(WIRE)).toEqual([
      { symbol: "BTCUSDT", exchange: "binance", base: "BTC", quote: "USDT", priceDecimals: 2, footprintStep: 1, whaleThresholdUsd: 100000 },
      { symbol: "SOLUSDT", exchange: "binance", base: "SOL", quote: "USDT", priceDecimals: 2, footprintStep: 0.01, whaleThresholdUsd: 25000 },
    ]);
  });

  it("skips entries without a symbol and gives bad numbers the defaults", () => {
    const [entry] = parseSymbols([null, { base: "X" }, { symbol: "XUSDT", price_decimals: -1, footprint_step: "0", whale_threshold_usd: "abc" }]);
    expect(entry).toEqual({
      symbol: "XUSDT", exchange: "binance", base: "XUSDT", quote: "", priceDecimals: 2, footprintStep: 1, whaleThresholdUsd: null,
    });
    expect(parseSymbols({ not: "a list" })).toEqual([]);
  });
});

describe("instrumentFor", () => {
  it("is the listed entry, or the defaults BTCUSDT always had", () => {
    const symbols = parseSymbols(WIRE);
    expect(instrumentFor(symbols, "SOLUSDT").footprintStep).toBe(0.01);
    expect(instrumentFor(symbols, "ETHUSDT")).toMatchObject({ symbol: "ETHUSDT", priceDecimals: 2, footprintStep: 1 });
  });
});

describe("chooseSymbol", () => {
  const symbols = parseSymbols(WIRE);

  it("keeps the saved symbol while the list has it", () => {
    expect(chooseSymbol("SOLUSDT", symbols)).toBe("SOLUSDT");
  });

  it("falls back to the list's first when the saved one is gone or there's none", () => {
    expect(chooseSymbol("ETHUSDT", symbols)).toBe("BTCUSDT");
    expect(chooseSymbol(null, symbols)).toBe("BTCUSDT");
  });

  it("trusts the saved symbol before the list has ever loaded", () => {
    expect(chooseSymbol("SOLUSDT", [])).toBe("SOLUSDT");
    expect(chooseSymbol(null, [])).toBe(DEFAULT_SYMBOL);
  });
});

describe("formatPrice", () => {
  it("writes the symbol's decimals", () => {
    expect(formatPrice("97000.1", 2)).toBe("97000.10");
    expect(formatPrice(2.34567, 4)).toBe("2.3457");
  });
});
