/**
 * Legend.jsx
 *
 * Top-left readout over the price pane: symbol and timeframe, then
 * open/high/low/close, the bar's change, and volume — for the bar under the
 * crosshair, or the latest bar when the crosshair is off the chart — and
 * below that a row per indicator drawn over the candles (see
 * IndicatorLegend.jsx), and an optional `note` (what the footprint is
 * showing). Purely presentational; CandleChart.jsx decides which bar and
 * which values to show.
 *
 * Author: @DS
 */

import { formatPrice } from "../../lib/symbols.js";
import { IndicatorLegendRow } from "./IndicatorLegend.jsx";
import styles from "./Legend.module.css";

const volumeFormat = new Intl.NumberFormat("en-US", { notation: "compact", maximumFractionDigits: 2 });

// Prices at the symbol's decimals (GET /symbols, Phase 5a), as the candle series' own axis shows them.
export default function Legend({ symbol, priceDecimals = 2, timeframe, bar, indicators, indicatorActions, note = null }) {
  return (
    <div className={styles.legend}>
      <div className={styles.main}>
        <span className={styles.title}>
          {symbol} · {timeframe}
        </span>
        {bar && <BarValues bar={bar} decimals={priceDecimals} />}
      </div>
      {note && <div className={styles.note}>{note}</div>}
      {indicators.map((row) => (
        <IndicatorLegendRow key={row.id} row={row} actions={indicatorActions} />
      ))}
    </div>
  );
}

function BarValues({ bar, decimals }) {
  const change = bar.close - bar.open;
  const changePct = bar.open === 0 ? 0 : (change / bar.open) * 100;
  const sign = change >= 0 ? "+" : ""; // negatives already carry their "-"
  const tone = change >= 0 ? styles.up : styles.down;

  return (
    <>
      <Field label="O" tone={tone}>{formatPrice(bar.open, decimals)}</Field>
      <Field label="H" tone={tone}>{formatPrice(bar.high, decimals)}</Field>
      <Field label="L" tone={tone}>{formatPrice(bar.low, decimals)}</Field>
      <Field label="C" tone={tone}>{formatPrice(bar.close, decimals)}</Field>
      <span className={tone}>
        {sign}
        {formatPrice(change, decimals)} ({sign}
        {changePct.toFixed(2)}%)
      </span>
      {bar.volume !== undefined && (
        <Field label="Vol" tone={tone}>{volumeFormat.format(bar.volume)}</Field>
      )}
    </>
  );
}

function Field({ label, tone, children }) {
  return (
    <span className={styles.field}>
      <span className={styles.label}>{label}</span>
      <span className={tone}>{children}</span>
    </span>
  );
}
