import { describe, expect, it } from "vitest";

import { EMPTY_ROW, applyDayBar, applyLiveCandle, dayChange, utcDayStart, wantsDayBar } from "./watchlist.js";

const DAY = Date.UTC(2026, 10, 28) / 1000; // 2026-11-28 00:00 UTC
const iso = (seconds) => new Date(seconds * 1000).toISOString();
const minute = (offset, close) => ({ window_start: iso(DAY + offset), open: "0", close: String(close) });

describe("a row", () => {
  it("takes the day's open from the 1D bar and the last price from live candles", () => {
    let row = applyDayBar(EMPTY_ROW, { window_start: iso(DAY), open: "100", close: "104" });
    expect(row).toMatchObject({ last: 104, dayOpen: 100, dayStart: DAY }); // the bar's close until the socket's first candle
    expect(dayChange(row).percent).toBeCloseTo(4);

    row = applyLiveCandle(row, minute(600, 98));
    expect(row.last).toBe(98);
    expect(dayChange(row)).toEqual({ change: -2, percent: -2 });
  });

  it("is never moved back by an older minute's revision, nor an older day's bar", () => {
    let row = applyLiveCandle(EMPTY_ROW, minute(120, 101));
    row = applyLiveCandle(row, minute(60, 99)); // a late trade revising the minute before
    expect(row.last).toBe(101);

    row = applyDayBar(row, { window_start: iso(DAY), open: "100", close: "100" });
    expect(row.last).toBe(101); // live's price stays
    expect(applyDayBar(row, { window_start: iso(DAY - 86400), open: "90", close: "95" }).dayOpen).toBe(100);
  });

  it("asks for the day's bar again once a live candle starts a new UTC day", () => {
    expect(wantsDayBar(EMPTY_ROW)).toBe(true);
    let row = applyDayBar(applyLiveCandle(EMPTY_ROW, minute(60, 101)), { window_start: iso(DAY), open: "100", close: "101" });
    expect(wantsDayBar(row)).toBe(false);

    row = applyLiveCandle(row, minute(86400 + 60, 105)); // 00:01 the next day
    expect(wantsDayBar(row)).toBe(true);
    expect(dayChange(row)).toBeNull(); // yesterday's open isn't today's change

    row = applyDayBar(row, { window_start: iso(DAY + 86400), open: "104", close: "105" });
    expect(dayChange(row).change).toBe(1);
  });

  it("shows nothing without a price, and ignores what isn't a candle", () => {
    expect(dayChange(EMPTY_ROW)).toBeNull();
    expect(applyLiveCandle(EMPTY_ROW, { window_start: "not a time", close: "1" })).toBe(EMPTY_ROW);
  });
});

describe("utcDayStart", () => {
  it("floors to the UTC day", () => {
    expect(utcDayStart(DAY + 86399)).toBe(DAY);
    expect(utcDayStart(DAY + 86400)).toBe(DAY + 86400);
  });
});
