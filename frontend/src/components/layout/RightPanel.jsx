/**
 * RightPanel.jsx
 *
 * Watchlist and whale-trade feed down the right side.
 *
 * The watchlist (Phase 5a) is the symbol switcher: a row per symbol DSView
 * ingests (GET /symbols), with its last price and change since the UTC
 * day's open, live (hooks/useWatchlist.js), each at the symbol's own
 * decimals. Clicking a row, or Enter on its symbol, puts it on the chart.
 *
 * The whale feed lists every symbol's whale trades, newest first, as
 * hooks/useWhaleTrades.js receives them from the backend's /ws/whales;
 * each symbol has its own threshold, listed above the feed. Times are UTC,
 * like the chart's time axis and the bottom bar's clock.
 *
 * Author: @DS
 */

import { Plus } from "lucide-react";

import { exchangeName, formatPrice, instrumentFor, marketName } from "../../lib/symbols.js";
import { EMPTY_ROW, dayChange } from "../../lib/watchlist.js";
import styles from "./RightPanel.module.css";
import ToolbarButton from "./ToolbarButton.jsx";

const STATUS_LABELS = { connecting: "Connecting", live: "Live", reconnecting: "Reconnecting" };

const EMPTY_MESSAGES = {
  connecting: "Connecting…",
  live: "No whale trades yet.",
  reconnecting: "Can't reach the whale feed. Retrying…",
};

// Notional is in the quote currency (USDT or USD for every symbol so far), shown as dollars.
const usd = new Intl.NumberFormat("en-US", {
  style: "currency",
  currency: "USD",
  notation: "compact",
  maximumFractionDigits: 1,
});

const quantity = new Intl.NumberFormat("en-US", { maximumFractionDigits: 8 });
const percent = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2, signDisplay: "exceptZero" });

/**
 * "BTC $100K · ETH $50K · SOL $25K or more", from each symbol's threshold
 * (a coin listed on several exchanges once, while they agree); else the
 * newest alert's.
 */
function thresholdsCaption(symbols, whaleTrades) {
  const listed = symbols.filter((entry) => entry.whaleThresholdUsd !== null);
  const parts = [...new Set(listed.map((entry) => `${entry.base} ${usd.format(entry.whaleThresholdUsd)}`))];
  if (parts.length > 0) return parts.join(" · ") + " or more";
  const threshold = whaleTrades[0]?.threshold;
  return threshold ? `${usd.format(threshold)} or more` : null;
}

function utcTime(iso) {
  return iso ? new Date(iso).toISOString().slice(11, 19) : "";
}

export default function RightPanel({ symbols, symbol, onSymbolChange, watchlist, whaleTrades, whaleStatus, replaying = false }) {
  const caption = thresholdsCaption(symbols, whaleTrades);
  // Before GET /symbols has answered: the chart's symbol alone.
  const rows = symbols.length > 0 ? symbols : [instrumentFor([], symbol)];

  return (
    <aside className={styles.panel}>
      <section className={styles.section} aria-labelledby="watchlist-heading">
        <div className={styles.header}>
          <h2 id="watchlist-heading" className={styles.heading}>
            Watchlist
          </h2>
          <ToolbarButton icon={Plus} title="Add symbol" notBuilt />
        </div>
        <table className={styles.table}>
          <thead>
            <tr>
              <th scope="col">Symbol</th>
              <th scope="col" className={styles.numeric}>
                Last
              </th>
              <th scope="col" className={styles.numeric}>
                Chg%
              </th>
            </tr>
          </thead>
          <tbody>
            {rows.map((entry) => (
              <WatchlistRow
                key={entry.symbol}
                instrument={entry}
                row={watchlist.get(entry.symbol) ?? EMPTY_ROW}
                current={entry.symbol === symbol}
                onSelect={() => onSymbolChange(entry.symbol)}
              />
            ))}
          </tbody>
        </table>
      </section>
      <section className={`${styles.section} ${styles.grow}`} aria-labelledby="whales-heading">
        <div className={styles.header}>
          <h2 id="whales-heading" className={styles.heading}>
            Whale trades
          </h2>
          <span className={styles.status} data-status={whaleStatus} role="status">
            {replaying && whaleStatus === "live" ? "Replay" : STATUS_LABELS[whaleStatus]}
          </span>
        </div>
        {caption && <p className={styles.caption}>{caption} · times in UTC</p>}
        {whaleTrades.length === 0 ? (
          <p className={styles.empty}>{EMPTY_MESSAGES[whaleStatus]}</p>
        ) : (
          <ol className={styles.whales} aria-labelledby="whales-heading">
            {whaleTrades.map((trade) => (
              <WhaleTrade
                key={`${trade.exchange}:${trade.symbol}:${trade.trade_id}`}
                trade={trade}
                instrument={instrumentFor(symbols, trade.symbol)}
              />
            ))}
          </ol>
        )}
      </section>
    </aside>
  );
}

function WatchlistRow({ instrument, row, current, onSelect }) {
  const change = dayChange(row);
  const tone = change === null ? undefined : change.change >= 0 ? "up" : "down";
  return (
    <tr className={current ? styles.current : styles.row} aria-current={current ? "true" : undefined} onClick={onSelect}>
      <td>
        <button
          type="button"
          className={styles.symbolButton}
          title={`Show ${marketName(instrument)} on the chart`}
          onClick={(event) => {
            event.stopPropagation(); // the row's own click would select it a second time
            onSelect();
          }}
        >
          {instrument.displayName}
          <span className={styles.exchange}>{exchangeName(instrument.exchange)}</span>
        </button>
      </td>
      <td className={styles.numeric}>{row.last === null ? "—" : formatPrice(row.last, instrument.priceDecimals)}</td>
      <td className={styles.numeric} data-tone={tone}>
        {change === null ? "—" : `${percent.format(change.percent)}%`}
      </td>
    </tr>
  );
}

function WhaleTrade({ trade, instrument }) {
  const isBuy = trade.side === "buy";
  const time = trade.event_time ?? trade.detected_at;
  return (
    <li className={styles.whale}>
      <span className={styles.side} data-side={isBuy ? "buy" : "sell"}>
        {isBuy ? "Buy" : "Sell"}
      </span>
      {/* The exchange beside the notional, not at the end of the detail line, where a
          quantity with Coinbase's eight decimals pushed it out of sight. */}
      <span className={styles.notional}>
        {usd.format(trade.notional)}
        <span className={styles.exchange}>{exchangeName(trade.exchange ?? instrument.exchange)}</span>
      </span>
      <time className={styles.time} dateTime={time}>
        {utcTime(time)}
      </time>
      <span className={styles.detail}>
        {quantity.format(trade.quantity)} {instrument.displayName} @ {formatPrice(trade.price, instrument.priceDecimals)}
      </span>
    </li>
  );
}
