import { readFileSync } from "node:fs";

import { describe, expect, it } from "vitest";

import {
  FOOTPRINT_TIMEFRAMES,
  IMBALANCE_RATIO,
  MIN_ROW_PX,
  ROW_STEPS,
  barStats,
  combineLevels,
  formatRowSize,
  formatVolume,
  mergeLevels,
  parseLevels,
  pickRowSize,
  rowSize,
  valueArea,
} from "./levels.js";

const settings = readFileSync(new URL("../../../config/settings.py", import.meta.url), "utf8");

describe("the footprint's contract", () => {
  it("matches config/settings.py's timeframes", () => {
    const [, timeframes] = settings.match(/^FOOTPRINT_TIMEFRAMES[^=]*= \(([^)]*)\)/m);
    expect(FOOTPRINT_TIMEFRAMES).toEqual([...timeframes.matchAll(/"([^"]+)"/g)].map((m) => m[1]));
  });

  it("only offers whole numbers of steps", () => {
    for (const steps of ROW_STEPS) expect(Number.isInteger(steps)).toBe(true);
  });
});

describe("rowSize", () => {
  it("is a number of the symbol's steps in dollars, without float drift", () => {
    expect(rowSize(5, 1)).toBe(5);
    expect(rowSize(5, 0.01)).toBe(0.05);
    expect(rowSize(3, 0.1)).toBe(0.3); // 3 × 0.1 is 0.30000000000000004 in floats
    expect(ROW_STEPS.map((n) => formatRowSize(rowSize(n, 0.01)))).toEqual([
      "$0.01", "$0.02", "$0.05", "$0.1", "$0.25", "$0.5", "$1", "$2.5", "$5", "$10",
    ]);
  });
});

const level = (price, buy, sell) => ({ price, buy, sell });

describe("parseLevels", () => {
  it("reads the backend's decimal strings as numbers", () => {
    expect(parseLevels([["97000", "1.25", "0"]])).toEqual([level(97000, 1.25, 0)]);
  });
});

describe("mergeLevels", () => {
  it("adds levels into rows named by their lower bound, prices ascending", () => {
    const merged = mergeLevels([level(97012, 1, 0), level(97003, 0.5, 2), level(97009, 1, 1), level(97000, 0, 1)], 5);
    expect(merged).toEqual([level(97000, 0.5, 3), level(97005, 1, 1), level(97010, 1, 0)]);
  });

  it("keeps $1 levels as they are", () => {
    expect(mergeLevels([level(97001, 1, 2), level(97000, 3, 4)], 1)).toEqual([level(97000, 3, 4), level(97001, 1, 2)]);
  });

  it("merges cent levels into rows without float drift", () => {
    // SOLUSDT's $0.01 levels: 150.23 / 0.01 is 15022.999999999998 in floats, still the 150.23 row at $0.01.
    const levels = [level(150.23, 1, 0), level(150.24, 0, 1), level(150.29, 2, 2), level(150.3, 1, 1)];
    expect(mergeLevels(levels, 0.01)).toEqual(levels);
    expect(mergeLevels(levels, 0.05)).toEqual([level(150.2, 1, 1), level(150.25, 2, 2), level(150.3, 1, 1)]);
  });
});

describe("combineLevels", () => {
  it("sums several minutes level by level", () => {
    expect(combineLevels([[level(100.1, 0, 1)], [level(100.1, 2, 2), level(100.2, 1, 0)]], 0.1)).toEqual([
      level(100.1, 2, 3),
      level(100.2, 1, 0),
    ]);
    expect(combineLevels([[level(100, 1, 0), level(101, 0, 1)], [level(101, 2, 2)]], 1)).toEqual([
      level(100, 1, 0),
      level(101, 2, 3),
    ]);
  });
});

describe("pickRowSize", () => {
  it("takes the smallest size whose rows are tall enough", () => {
    expect(pickRowSize(MIN_ROW_PX)).toBe(1); // 14 px a dollar: $1 rows
    expect(pickRowSize(3)).toBe(5); // $5 rows are 15 px
    expect(pickRowSize(MIN_ROW_PX / 10)).toBe(10);
    expect(pickRowSize(0.001)).toBeNull(); // even $1000 rows are 1 px
    expect(pickRowSize(null)).toBeNull();
  });

  it("uses a fixed size from the settings, in the symbol's steps", () => {
    expect(pickRowSize(0.001, 25)).toBe(25);
    expect(pickRowSize(0.001, 25, 0.01)).toBe(0.25);
  });

  it("picks among multiples of the symbol's step", () => {
    expect(pickRowSize(MIN_ROW_PX * 100, "auto", 0.01)).toBe(0.01); // 14 px a cent
    expect(pickRowSize(300, "auto", 0.01)).toBe(0.05); // 3 px a cent: 5 cents are 15 px
    expect(pickRowSize(0.1, "auto", 0.01)).toBeNull(); // even $10 rows are 1 px
  });
});

describe("barStats", () => {
  it("finds the point of control, the delta and the biggest cell", () => {
    const stats = barStats([level(100, 1, 2), level(101, 4, 3), level(102, 0.5, 0)], 1);
    expect(stats.poc).toBe(101);
    expect(stats.delta).toBeCloseTo(5.5 - 5);
    expect(stats.total).toBeCloseTo(10.5);
    expect(stats.maxCell).toBe(4);
  });

  it("compares buys with the sells one row below, and sells with the buys one row above", () => {
    const rows = [level(100, 1, 1), level(101, IMBALANCE_RATIO, 9), level(102, 1, 2)];
    const stats = barStats(rows, 1);
    expect([...stats.buyImbalance]).toEqual([101]); // 3 bought at 101 against 1 sold at 100
    expect([...stats.sellImbalance]).toEqual([101]); // 9 sold at 101 against 1 bought at 102
  });

  it("doesn't compare across a gap or against nothing", () => {
    const stats = barStats([level(100, 0, 5), level(105, 50, 0), level(106, 10, 0)], 1);
    expect(stats.buyImbalance.size).toBe(0); // 105 is no neighbour of 100; 106 is, but 105 sold nothing
    expect(barStats([level(100, 50, 0), level(110, 0, 50)], 10).sellImbalance.size).toBe(0);
  });
});

describe("valueArea", () => {
  it("grows from the point of control towards the busier neighbour until it holds 70%", () => {
    // Volumes by row: 1, 2, 10, 4, 3 (total 20). From 10: above 4 vs below 2 → 4
    // (14 of 20, 70%): done. For 80%: above 3 vs below 2 → 3 (17, 85%).
    const rows = [1, 2, 10, 4, 3].map((volume, i) => level(100 + 5 * i, volume, 0));
    expect(valueArea(rows)).toEqual({ poc: 110, low: 110, high: 115 });
    expect(valueArea(rows, 0.8)).toEqual({ poc: 110, low: 110, high: 120 });
    expect(valueArea(rows, 0.5)).toEqual({ poc: 110, low: 110, high: 110 });
    expect(valueArea(rows, 1)).toEqual({ poc: 110, low: 100, high: 120 });
  });

  it("has nothing for no rows", () => {
    expect(valueArea([])).toBeNull();
  });
});

describe("formatVolume", () => {
  it("fits a cell", () => {
    expect([0, 0.004, 0.42, 3.1, 3.175, 12.54, 128.4, 1234, 25000].map(formatVolume)).toEqual([
      "0", "<.01", "0.42", "3.1", "3.17", "12.5", "128", "1.2K", "25K",
    ]);
    expect(formatVolume(-1.5)).toBe("-1.5");
  });
});
