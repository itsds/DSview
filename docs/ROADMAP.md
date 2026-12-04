# DSView roadmap

The execution plan for everything DSView still needs, grouped into phases
that are built and shipped one at a time. CLAUDE.md's "Feature roadmap"
section holds the original design intent and build order; this file turns
it into phases with tasks, decisions and a definition of done.

Keep it current: tick a task when its commit lands, update the phase table
when a phase is merged, and change the matching node's `status` in
`docs/architecture.html` as each stage is built.

Last updated: 2026-12-04

## Where things stand

Built and running end to end: live Binance trades → Redpanda → Spark
(1-minute candles to Redis and Postgres; Bronze/Silver/Gold Parquet) →
FastAPI (live candles over WebSocket, history over REST) → a
`lightweight-charts` chart with backfill, scroll-back, six timeframes,
drawing tools and indicators. EMA 20, 50 and 200 come from Spark on every
timeframe, live and on history (candles → `market.candles.1m` →
`applyInPandasWithState` → Postgres, Redis and Gold); every other
indicator is computed in the browser. Whale trades flow from the
detector to the `alerts.whales` topic, out through `/ws/whales` into the
right panel, and through the Telegram bot to your phone. A re-runnable
backfill fills `candles_1m` a year back from Binance's REST klines and
lands 30 days of aggTrades in Bronze, after which the live indicators
rebuild themselves. The volume footprint (buy and sell volume per $1
price level per minute) is computed live in Spark next to the candles
and backfilled from those aggTrades; the chart draws it on 1m to 1h once
zoomed in, and fixed-range and anchored volume profiles work on every
timeframe. Replay plays Bronze's history (the live recording, or the
backfill's aggTrades) back through a separate copy of the pipeline with
its own topics, schema and keys, at 1× to 1000× or as fast as Spark keeps
up: the Replay button picks a bar and the chart, indicators, footprint
and whales show the past forming bar by bar while live carries on.
Backtests run a Python strategy from the command line over a year of
Bronze's klines, on EMAs from Spark's own engine that equal the chart's on
every bar; each run's trades and equity curve go to Postgres, and the
Strategy Tester under the chart shows them, with the trades marked on the
chart. Binance Futures' four long/short ratios for the perpetual are
polled every 5 minutes (a first start fetches the 30 days Binance keeps),
stored in Postgres and shown as four indicators in panes of their own,
live and on history. BTCUSDT, ETHUSDT and SOLUSDT all flow, each with its
own price decimals, footprint step and whale threshold from one catalogue
in `config/settings.py`, and the watchlist switches the chart between
them. Coinbase's and Kraken's BTC, ETH and SOL against USD flow beside
Binance's, nine markets in all, each with its own history from its own
exchange (candles built from its trades within its 30 days of them),
shown by pair and exchange, and charted with the ratios of its coin's Binance perpetual.
All hardcoded
config lives in `config/settings.py`. `./scripts/test.sh` runs a pytest
suite over real Kafka, Redis and Postgres plus the frontend's Vitest
tests, and GitHub Actions runs it on every push.

## How a phase runs

1. **Kickoff.** A short design note listing the decisions that are the
   owner's to make (each phase below names them). Answered once, up front.
2. **Build.** A fresh branch from `main`. One commit per logical step,
   each tested before the next one starts.
3. **Phase end.** A full end-to-end run plus the whole test suite (from
   Phase 1 on), then a pull request with the test evidence and a laptop
   checklist.
4. **Owner.** Runs the checklist on the laptop with live data, then
   merges. The next phase starts from `main`.

## What can be tested where

Each phase is tested as far as possible in Claude Code's cloud container,
then confirmed on the laptop for what only the laptop has.

| Piece | Cloud container | Laptop |
|---|---|---|
| Kafka | Apache Kafka 4.3 (same protocol as Redpanda) | Redpanda via `docker compose` |
| Redis, Postgres | Local installs | `docker compose` |
| Spark + Kafka connector | Spark 3.5.9 on JDK 17 (Java 21 breaks the Arrow transfer `applyInPandasWithState` uses) | Spark on JDK 17 |
| Frontend | Real Chromium via Playwright | Your browser |
| Live market data | Coinbase and Kraken, live (Phase 5b); Binance blocked: synthetic trades through ingestion's real producer | Live Binance, Coinbase and Kraken |
| Telegram API | Blocked: a fake Telegram server | Your real bot |
| `docker compose`, `scripts/dev.sh` | No Docker daemon | Yes |

## Phases at a glance

| Phase | Goal | Size | Status |
|---|---|---|---|
| 0 | Prerequisites (owner) | S | Done |
| 1 | Finish whale tracking; make everything trustworthy | M | Done |
| 2 | Technical indicators in Spark | L | Done |
| 3a | History backfill | M | Done |
| 3b | Volume footprint | L | Done |
| 4a | Replay | L | Done |
| 4b | Backtest | M | Done |
| 4c | Long/short ratio | M | Done |
| 5a | More Binance symbols | M | Done |
| 5b | More exchanges | M | In progress |
| 5c | Gold | M | Not started |
| 6 | Production readiness | L | Not started |
| 7 | Stretch and future | XL | Not started |

CLAUDE.md roadmap items map to phases as: item 1 (whale tracking) → 1,
item 2 (indicators) → 2, item 3 (footprint) → 3a and 3b, item 4 (backtest, replay,
long/short) → 4a, 4b and 4c, the gold extension (Repo & code conventions) → 5c, items 5–6 (order book, AI layer) → 7. The diagram's
"step 4" backfill lands in Phase 3a, because the footprint needs history to
show anything useful; its replay and backtest nodes land in Phases 4a and 4b.

## Phase 0 — prerequisites (owner)

- [x] Commit `frontend/src/lib/` (`timeframes.js`, `keyboard.js`, `ids.js`)
      from the laptop. The root `.gitignore` hid it until commit `959afc1`,
      so the frontend can't build from the repo until it's in. Landed on
      `main` as `81b164c`.
- [x] Merge branch `claude/vibrant-edison-ql23n3` into `main` (pull
      request #1).

## Phase 1 — finish whale tracking; make everything trustworthy

- [x] Telegram bot, `alerts/telegram_bot.py`: reads `alerts.whales` in its
      own consumer group, ignores repeats on `(exchange, trade_id)`,
      respects Telegram's rate limits when several whales land at once,
      takes its token from an environment variable (never committed), and
      gets a `scripts/dev.sh` window.
- [x] Whale detector: a time limit on shutdown. With the broker down,
      `consumer.stop()` hung indefinitely; each client now gets 5 s.
- [x] `useLiveCandles`: reconnect with backoff, like `useWhaleTrades`.
      The chart stopped updating after any backend restart until the
      page was reloaded; both hooks now share `lib/reconnectingSocket.js`.
- [x] `tests/`: a `pytest` suite against real Kafka, Redis and Postgres
      covering everything built so far, plus frontend tests once
      `frontend/src/lib/` is committed, with a one-command runner
      (`./scripts/test.sh`).
- [x] GitHub Actions running the suite on every push (decision 3 below):
      `.github/workflows/tests.yml`.

**Kickoff decisions** (made 2026-11-20):

1. **Message format.** Each whale is a three-line card:

   ```
   🐋 BUY · BTCUSDT
   $242.5K — 2.5 @ 97,000.10
   Binance · 10:16:57 UTC
   ```

2. **What gets sent.** Every whale the right panel shows also goes to
   Telegram. Whales within 10 seconds of each other are combined into one
   message rather than one notification each.
3. **CI: yes.** GitHub Actions runs the full test suite on every push,
   with Kafka, Redis and Postgres as service containers.

**Done when:** a live whale reaches both the phone and the right panel; the
detector exits promptly on Ctrl+C even with the broker down; the chart
resumes live updates after a backend restart without a page reload; the
test suite passes.

## Phase 2 — technical indicators in Spark

- [x] `candle_aggregator.py` also publishes every 1m candle update to a new
      topic, `market.candles.1m` (decision 3 below): `streaming/candle_topic.py`.
- [x] Spark job computing EMA 20, 50 and 200 on all six timeframes from that
      topic, keeping running state between candles with
      `applyInPandasWithState`; written to Redis (live) and Postgres
      (history), with history warmed up from `candles_1m` on first start:
      `streaming/jobs/indicators.py`, around `indicator_engine.py` (the
      math) and `indicator_state.py` (the Spark state).
- [x] Gold: the same computation over Gold's finalized candles, into
      `gold/indicators` (a fourth query in `storage_writer.py`).
- [x] Backend: REST history and live push for indicator values: each
      candle from `GET /candles` carries its `indicators`, and
      `/ws/indicators/{symbol}?timeframe=` pushes changed bars.
- [x] Frontend: switch `compute()` in `indicators/definitions.js` to the
      backend's values for the standard set (`indicators/server.js`,
      `hooks/useLiveIndicators.js`).

Found along the way and fixed in this phase: the chart's scroll-back
could fire before the first history page landed (when the live candle got
there first) and then throw "data must be asc ordered"; and Spark 3.5's
streaming Parquet source misreads a schema whose partition column isn't
last, which crashed the JVM until the Gold indicator query's read schema
was reordered.

**Kickoff decisions** (made 2026-11-21):

1. **Indicators: EMA 20, 50 and 200.** 20 is the chart's default length, 50
   and 200 the usual trend lengths. These gain most from Spark: an EMA
   depends on every bar before it, so the browser's value depends on how
   much history happens to be loaded (with 300 bars, its EMA 200 still
   carries ~37% of its starting guess at the newest bar). Everything else
   (RSI, MACD, VWAP, SMA, Bollinger, and EMA at any other length) stays
   computed in the browser.
2. **Timeframes: all six** (1m, 5m, 15m, 1h, 4h, 1D), rolled up from 1m
   candles in the chart's own epoch-aligned buckets. The big timeframes
   stay sparse until Phase 3's backfill adds history.
3. **State: Spark's stateful API**, `applyInPandasWithState`, keyed by
   symbol and checkpointed. Spark 3.5 refuses to run it after a streaming
   aggregation in the same query (in update mode and in append mode alike;
   checked at kickoff), so the candles reach it through a Kafka topic
   rather than straight from `candle_windowing.py`. It needs pandas and
   pyarrow, pinned below the versions Spark 3.5 breaks on.

**Done when:** Spark's values match the browser's `indicators/math.js` on
identical candles (a golden test in the suite), and the chart shows server
values both live and on history.

Met in the cloud container: golden tests require exact equality with
math.js for the engine alone, from trades through both Spark jobs into
Postgres, and for Gold; an end-to-end run with ten hours of history and
live synthetic trades showed no mismatch on any bar of any timeframe,
before and after a restart from the checkpoint, and Chromium showed
Spark's values live and on scroll-back. Left for the laptop: the same
with live Binance data.

## Phase 3 — history backfill + volume footprint

Split at kickoff into 3a (backfill) and 3b (footprint), each its own
branch, pull request and laptop check: 3b builds on history 3a has
already proved on live Binance.

**Kickoff decisions** (made 2026-11-21):

1. **Split: 3a backfill, 3b footprint.**
2. **Backfill source: klines for candles, aggTrades for trades.** Binance
   REST 1m klines fill `candles_1m` (a year back by default: about 530
   requests, a few minutes), so EMA 200 seeds on every timeframe, 1D
   included (it needs 200 days). aggTrades for the last 30 days by default
   go to Bronze, for the footprint and, later, replay. Both depths are
   flags. Paging a year of aggTrades instead (roughly a million a day for
   BTCUSDT) would take hours and many GB.
3. **Footprint rows: $1 stored, merged for display.** `footprint_1m`
   keeps $1 price levels; each bar shows rows merged to a multiple ($5,
   $10, $25…) picked to fit the zoom and timeframe, with a manual
   override in the footprint's settings (TradingView's "ticks per row").
4. **Footprint timeframes: 1m to 1h.** Fetched only for the bars on
   screen, once zoomed in far enough to read cells; 4h and 1D stay plain
   candles. The volume profile tools work on every timeframe.

### Phase 3a — history backfill

- [x] Backfill job: pages Binance REST klines into `candles_1m` and
      aggTrades into Bronze (decision 2); safe to rerun. Also fixes the
      thin chart on higher timeframes: `backfill/history_backfill.py`,
      around `binance_rest.py` (the client), `bronze_files.py` (Bronze's
      `klines_1m` and `agg_trades`) and `candle_store.py` (Postgres).
- [x] Rebuild the indicators after a backfill: an EMA depends on every bar
      before it, so history inserted before the oldest stored candle
      changes every value after it. Until now that meant deleting
      `_checkpoints/indicators` by hand; now the backfill bumps the
      symbol's revision in a new `candle_revisions` table and the running
      indicator job rebuilds that symbol on its next batch.

Found along the way and fixed in this phase: with a year of history, a
page of 1D bars took ~3 s from `GET /candles`, because the roll-up sorted
432,000 minute rows on disk to pick each bucket's open and close; they now
come from a primary-key lookup of each bucket's first and last minute
(0.2 s, same results). Gold is deliberately untouched by the backfill:
Gold holds what the live stream finalized, and filling it from Bronze's
history belongs with replay (Phase 4).

**Done when:** rerunning the backfill adds no duplicate rows; the chart
shows a year of history on every timeframe with Spark's EMA 200 on 1D;
the live indicators rebuild themselves after a backfill, without a
restart.

Met in the cloud container, against a fake Binance (`tests/fake_binance.py`)
with the live pipeline running on synthetic trades: a year of candles
(526,619 rows, 751 requests) in 21 s; the running indicator job noticed
the new revision within 3 s and rebuilt in ~25 s; every EMA value of
every timeframe over the whole year (2,035,164 values) equals math.js's;
a rerun added one row (the minute between the first run's end and the
live data) and no duplicates; a restart from the checkpoint didn't
rebuild; the chart showed months of 1D and 4h bars with Spark's EMA 50
and 200. A million aggTrades a day cost 6.6 s of CPU and 26 MB of
Parquet. Left for the laptop: the same against live Binance, where the
request budget, not the client, sets the pace (~40 minutes for 30 days of
aggTrades).

### Phase 3b — volume footprint

- [x] Footprint: buy and sell volume per $1 price level within each
      candle, computed in Spark, stored in a new `footprint_1m` table and
      in Redis; history for the backfilled range from Bronze's aggTrades:
      `streaming/footprint_windowing.py` (a second query in
      `candle_aggregator.py`'s app, with the candles' window and
      watermark), `storage/ddl/footprint.sql`, and
      `backfill/footprint_rows.py` for the history.
- [x] Optional (a suggestion in the diagram): an append-mode Gold copy,
      `gold/footprint_1m` (a fifth query in `storage_writer.py`).
- [x] Backend: `GET /footprint/{symbol}` plus live push
      (`/ws/footprint/{symbol}`), and `GET /footprint/{symbol}/profile`
      for the volume profiles: `backend/routers/footprint.py`.
- [x] Frontend: a footprint overlay drawn on the chart (1m to 1h), and the
      fixed-range and anchored volume profile tools: `frontend/src/footprint/`,
      the chart type menu in the top bar, and two drawing tools.

**Choices made while building** (inside the kickoff decisions; easy to
change if you'd rather they went another way):

- **Cells:** each bar shows bid × ask, the volume sold at the bid on the
  left and bought at the ask on the right, tinted by size, the point of
  control outlined, diagonal imbalances (3:1) in bold, and the bar's delta
  beneath. A slim candle runs along each column's left edge.
- **When it shows:** bars at least 48 px apart; turning the footprint on
  zooms to 72 px. Auto row size is the smallest of $1, $2, $5, $10, $25,
  $50, $100, $250, $500 or $1000 whose rows are 14 px tall; the chart type
  menu fixes one instead.
- **Volume profiles:** 24 rows over the range's traded prices
  (TradingView's default), a 70% value area, buy and sell split per row.
- **Gold copy built**, as the diagram suggested: a past minute's
  footprint or profile can be rebuilt from Gold without replaying Bronze.

Found along the way and fixed in this phase: lightweight-charts' default
right margin is 8 bars, which at footprint widths is half the screen, so
the footprint narrows it to 2 while it shows.

**Done when:** each candle's footprint buy + sell volume equals its candle
volume; the footprint renders live and on history.

Met in the cloud container, with the live pipeline on synthetic trades
and the backfill against a fake Binance (`tests/fake_binance.py`): every
one of 3,038 minutes with a footprint (two days backfilled from aggTrades
plus the live minutes) adds up exactly to its candle's volume, with no
duplicate level and no footprint without a candle; the live minute's
grid reaches `/ws/footprint` every 5 s; Gold's footprint equals Postgres
for every finalized live minute; a rerun of the backfill fetched only
today and replaced the live minutes with the exchange's, still exact;
the minute still forming can be a batch apart between the candle and
footprint queries and agrees once it closes. Chromium showed the
footprint on history and updating live on 1m and 5m, plain candles when
zoomed out and on 4h/1D, and both volume profile tools placed through the
toolbar. Postgres timings over 30 days (1.4 million rows): a screen of 1m
bars 5 ms, 100 hourly bars 0.2 s, a 30-day profile 0.2 s; the backfill
adds about a second per million aggTrades. Left for the laptop: the same
with live Binance, where real trades crowd many more onto each level.

## Phase 4 — replay, backtest, long/short ratio

Split at kickoff into 4a (replay), 4b (backtest) and 4c (long/short ratio),
each its own branch, pull request and laptop check, as Phase 3 was. None
depends on another; they run in the feature roadmap's order.

**Kickoff decisions** (made 2026-11-22):

1. **Replay runs in a namespace of its own.** The same jobs, started with
   one setting, get their own Kafka topics (`replay.market.trades.raw`, …),
   Postgres schema (`replay`), Redis key prefix (`replay:`), Parquet root,
   checkpoints and consumer groups. The names stay in `config/settings.py`,
   derived from the pipeline's name, so a producer and its consumers still
   can't disagree. Live is never touched, and the Telegram bot only ever
   reads the live topic. One replay at a time; starting one clears the last.

   Checked at kickoff: replaying into the live topic can't work at all. A
   query's watermark is one value for every symbol it reads, so once live
   trades have moved it to "now", every replayed trade is dropped as late,
   with no error. On Spark 3.5.9 with the repo's own `build_candles()`, 240
   trades from the day before made no candles, under the live symbol and
   under a renamed one alike, and Spark counted them as dropped by the
   watermark. They would also land in Bronze a second time.
2. **Replay is driven from the chart.** A Replay button in the top bar:
   pick the start bar and a speed (1×, 10×, 100×, or as fast as Spark keeps
   up), then play, pause or stop. While it runs the chart shows the
   replay's data, then returns to live. Updates arrive once per Spark batch,
   as live ones do.
3. **Backtests: strategies in Python, results on the chart.** A strategy is
   a Python class with `on_bar()`, run from the command line over the lake's
   history: Bronze's `klines_1m` (a year, from the exchange) for candles,
   with EMAs from Spark's own `IndicatorEngine` so a strategy sees the
   values the chart shows, and `agg_trades` for strategies that read the
   footprint. Fills at the next bar's open, 0.1% fee per side (Binance
   spot's base taker fee). Each run's trades and equity curve go to
   Postgres; the chart marks the trades, and a results panel shows the
   curve and the stats. Sample strategy: EMA 20/50 crossover, long and
   short.
4. **Long/short: all four of Binance Futures' ratios**, each in its own
   pane under the chart, like RSI: global accounts
   (`globalLongShortAccountRatio`), top traders' positions
   (`topLongShortPositionRatio`), top traders' accounts
   (`topLongShortAccountRatio`) and taker buy/sell volume
   (`takerlongshortRatio`), for the USDⓈ-M perpetual of the same name
   (BTCUSDT). They are REST endpoints with 5-minute periods at the finest,
   and Binance keeps only the latest 30 days: the backfill fetches those,
   and the poller keeps everything after, so DSView's history outgrows
   Binance's.

**Choices made at kickoff** (inside the decisions; easy to change):

- **Replay's source:** Bronze's live `trades` for days the laptop recorded,
  `agg_trades` (the backfilled 30 days) for the rest, picked per run.
  Replayed aggTrades make Binance's own klines, so either source has an
  exact reference to check against.
- **Replay's jobs run only during a replay:** the candle aggregator (with
  its footprint query) and the indicator job start with a replay and stop
  with it, so nothing holds a JVM between replays. The whale detector runs
  in the namespace too, so replayed whales reach the right panel, never
  Telegram.
- **Replay's indicators start from the history before the start bar:** the
  `replay` schema's `candles_1m` is seeded from live's before the first
  trade, so EMA 200 on 1D has its 200 days, as it did live.
- **Backtests:** one position at a time, $10,000 starting capital, all of
  it in each trade. Run the backfill first to bring `klines_1m` up to date.
- **Long/short pipeline:** a Futures poller in `ingestion/` (a REST poll at
  each 5-minute close, so not a `BaseExchangeClient`, as the diagram
  anticipated) → a `market.futures.ratios` topic through
  `MarketDataProducer` → a plain Python consumer (no windowing, so no
  Spark, like the whale detector) → Postgres and Redis → the backend → the
  chart.

### Phase 4a — replay

- [x] Pipeline namespaces: one setting in `config/settings.py` from which
      every topic, Redis prefix, Postgres schema, Parquet root, checkpoint
      and consumer group follows; `init_db.py` creates the `replay` schema
      from the same DDL: `Pipeline` and `DSVIEW_PIPELINE`.
- [x] Replay service: reads a span of Bronze (`trades` or `agg_trades`) in
      event-time order and produces it to the replay namespace's trades
      topic through `MarketDataProducer` on a scaled clock, with pause,
      resume, speed and stop; seeds the replay schema's history; starts and
      stops the replay namespace's jobs: `replay/`.
- [x] Backend: start and control a replay, and serve every live route for
      the replay namespace too: `?pipeline=replay`, `backend/routers/replay.py`.
- [x] Frontend: the Replay button and its controls in the top bar; the
      chart, indicators, footprint and whale panel switch to the replay's
      data and back: `components/replay/ReplayBar.jsx`, `hooks/useReplay.js`,
      `lib/pipelines.js`.
- [x] `docs/architecture.html`: the replay node feeds the replay
      namespace's own topic, not `market.trades.raw` as drawn today.

**Done when:** replaying a recorded day reproduces Gold's candles for it
(what the live stream finalized from the same trades; `candles_1m` won't
do, since a backfill replaces live minutes with the exchange's) on every
full minute, exactly; replaying a backfilled day reproduces Binance's
klines; live runs untouched throughout; the chart plays, pauses and stops
a replay.

**Choices made while building** (inside the kickoff decisions; easy to
change if you'd rather they went another way):

- **Live's names don't change.** Topics, Redis keys, the `public` schema
  and `storage/data/` are exactly what they were, so the laptop needs no
  migration; replay's are the same names prefixed (`replay.` topics,
  `replay:` keys, a `replay` schema reached through the DSN's
  `search_path`, `storage/data/replay/`). The backend serves both from one
  process: every route takes `?pipeline=replay`.
- **A run's topics are truncated, not recreated** (Kafka's DeleteRecords),
  and the replay's consumers start from the earliest offset, so a trade
  produced while Spark is still starting is never missed, and the replay
  whale detector's committed offsets line up with the new run.
- **Bronze's live recording is read through Spark's own log.** A file the
  log doesn't list is a failed batch's, whose trades the rerun wrote again.
  Spark writes `event_time` as INT96, which has no Parquet statistics, so
  the log's write times are what find a span's files (a file can only
  hold a trade at or after the start if it was written after it).
- **The replay starts at the clicked bar's start**, so that bar is the
  first to form; the chart shows the history before it.
- **The service is a process of its own** (`replay/replay_service.py`, a
  `dev.sh` window), steered through two Redis keys, so a backend reload
  never touches a running replay. It keeps the replay's jobs running once
  the history runs out, so the chart keeps what it shows, until the exit.
- **Holes in the recording are skipped:** a trade over a minute ahead of
  the replay's clock means the laptop was off, not a quiet market, so the
  clock jumps to it rather than replay the silence at 1×.
- **The replay's candle aggregator triggers every second**, live's every
  5 s: at 100× a 5 s batch is eight minutes of bars.
- **Speeds on the bar: 1×, 10×, 100× and Max**; the API takes any multiple
  up to 1000.

Met in the cloud container, on a dev-style stack (Kafka, Redis, Postgres)
with live synthetic trades through ingestion's real producer, all four
live jobs running, and a backfill against a fake Binance: 12 recorded
live minutes (6,415 trades, read from 1,079 Bronze files through Spark's
log) replayed at max speed equal Gold on every minute, open, high, low,
close, volume and trade count, the `auto` source picking the recording;
two backfilled hours (480 aggTrades) equal the fake Binance's klines on
all 120 minutes; live's latest candle kept updating throughout both.
Chromium: the Replay button, picking a bar, the replay forming at 10×
and 100× with the whale panel following, pause holding the clock,
resume, speed, and the exit back to live, with no page errors. The
replay's Spark jobs took 15 to 30 s to start (two JVMs, alongside live's
three, on four cores). The suite adds an end-to-end test through the
real jobs: six minutes of aggTrades come back as exactly the klines,
with the footprint adding up to each candle's volume, EMAs computed in
the replay's schema, and whales on the replay's topic, none of it in
live's. Left for the laptop: the same with live Binance data, where a
day is a few million trades and Bronze's tiny files are the slow part
of a replay at Max.

**Known limitations:** trades live received more than the watermark
(10 s) late were dropped live but are in Bronze, so a replay, which
plays them in order, keeps them: such a minute differs from Gold, and
`compare.py` lists it. Redis's cached candle expires after 2 minutes, so
a chart reopened on a replay paused for longer than that waits for the
next update to show the bar in progress.

### Phase 4b — backtest

**Kickoff decisions** (made 2026-11-26, inside Phase 4's decision 3):

1. **Every run is kept.** Each run has an id, its strategy, parameters,
   timeframe and span; the results panel lists runs newest first and the
   chart marks the one picked. A rerun is a new run, which is how "a rerun
   gives the same result" is checked.
2. **The results panel sits under the chart**, opened from the bottom bar,
   as TradingView's Strategy Tester does; the chart gets shorter while it
   is open.
3. **Trade markers show on every timeframe**, each fill on the bar that
   contains it, whatever timeframe the run traded; on bigger timeframes
   several can share a bar.
4. **The sample strategy is always in the market, on 1h by default**: an
   EMA 20 cross above EMA 50 closes any short and goes long, a cross below
   closes any long and goes short. Any timeframe by flag.

**Choices made at kickoff** (inside the decisions; easy to change):

- **Plain Python, no Spark.** The backtest reads Bronze's `klines_1m` with
  pyarrow and feeds `IndicatorEngine` itself (`final_only`, settled at
  once, as Gold's indicators do). Timed at kickoff: a year of minutes
  through the engine takes 3 s on all six timeframes, 0.4 s on 1h alone.
- **EMAs warm up from the first stored minute**, whatever `--start` says:
  Spark seeds from the oldest row of `candles_1m`, and an EMA depends on
  every bar before it, so a backtest seeded at its start would disagree
  with the chart. The strategy only trades from `--start`. Zero-trade
  klines are skipped, as `candle_store.py` skips them on the way into
  `candles_1m`, or they would add bars Spark never saw; a bar counts once
  its last minute is in, so the bar in progress at the data's end is
  never traded.
- **The check against Spark:** every bar's EMA 20, 50 and 200 over the
  run's span against `candle_indicators`, exactly. Strategies can ask for
  any EMA length (the engine takes any), but only the server's lengths
  have Spark values to compare with.
- **Equity is marked to market at every bar's close**; max drawdown comes
  from that curve, so it counts losses inside an open trade. A position
  still open when the data ends is closed at the last bar's close and
  marked as such in the trade list.
- **Shorts mirror longs:** no borrow interest or funding (Binance spot
  can't short; a margin or futures short would pay one of them). Fills at
  the next bar's open, 0.1% of the traded value per side, no slippage.
- **The footprint for strategies that ask for it:** a strategy that
  declares it gets each bar's levels, bucketed as
  `backfill/footprint_rows.py` does, over the span `agg_trades` covers
  (30 days by default). The sample strategy doesn't use it; a test
  strategy covers it.
- **Live's lake and schema only:** backtests read live's Bronze and keep
  their results in `public` (`backtest_runs`, `backtest_trades`,
  `backtest_equity`); a replay has nothing to add.
- **Run from `backtest/`:** `python run_backtest.py --strategy ema_cross`
  (`--timeframe`, `--start`, `--end`, strategy parameters). The diagram's
  backtest node reads Bronze's `klines_1m` and `agg_trades`, not Silver's
  trades and Gold's candles as drawn today (Gold only holds what the live
  stream finalized), and writes to Postgres for the backend.

- [x] Backtest engine (`backtest/`): reads the lake's history, rolls it up
      into the chart's timeframes, steps a strategy bar by bar with
      `IndicatorEngine`'s EMAs, fills at the next bar's open with fees:
      `lake_history.py`, `bar_series.py`, `strategy.py`, `broker.py`,
      `backtester.py`, `indicator_check.py`, `run_backtest.py`.
- [x] Sample strategy: EMA 20/50 crossover, long and short:
      `strategies/ema_cross.py`.
- [x] Results: each run's trades, equity curve and stats in Postgres, served
      by the backend: `storage/ddl/backtests.sql`, `backtest_store.py`,
      `backtest_stats.py`, `backend/routers/backtests.py`.
- [x] Frontend: trade markers on the chart and a results panel (equity
      curve, net profit, win rate, max drawdown, profit factor, the trade
      list): `components/backtest/StrategyTester.jsx`,
      `backtest/BacktestMarkers.js`, `hooks/useBacktests.js`.
- [x] `docs/architecture.html`: the backtest node reads Bronze's
      `klines_1m` and `agg_trades` and writes its results to Postgres, with
      the route, hook and panel after it: 88 movements.

**Done when:** the sample strategy backtests over a year of stored
history; the EMAs it trades on equal Spark's on every bar; a rerun gives
the same result; the trades show on the chart.

**Choices made while building** (inside the kickoff decisions; easy to
change if you'd rather they went another way):

- **The check runs with every backtest**: every bar's EMA 20, 50 and 200
  against `candle_indicators`, stored with the run and shown in the panel.
  A difference fails the run (exit status 1, the run still stored); a bar
  Spark hasn't computed yet is counted, not failed.
- **The strategy sees bars from `--start` on**; their EMAs were warmed up
  from the oldest minute already. An order on the last bar has no open to
  fill at and is dropped.
- **A short that loses all the equity stops trading** (nothing left to
  commit); liquidation isn't modelled.
- **`same_as_run`** is worked out when a run is stored: the newest earlier
  run with the same strategy, parameters, timeframe, span, capital and
  fee whose trades and curve hash the same.
- **Trades show on the chart while the Strategy Tester is open**, with a
  "Trades on chart" toggle, so the chart is clean when you aren't looking
  at a backtest. The picked run and the toggle are remembered.
- **The equity curve is served thinned** to about 2,000 points, each
  stretch's lowest and highest, so every trough and peak survives; the
  trade list shows the newest 1,000 trades.
- **Markers only on loaded bars**: lightweight-charts moves a marker with
  no bar onto the nearest one, so every trade older than the first page
  would pile up on the oldest bar; scroll-back adds them as it loads.

Met in the cloud container, on a dev-style stack (Kafka, Redis, Postgres)
with the candle aggregator and indicator job running on synthetic live
trades and a year backfilled from a fake Binance (`tests/fake_binance.py`;
526,722 traded minutes): the indicator job rebuilt the year after the
backfill, then the sample strategy on 1h traded 8,778 bars (1,397 trades)
with every bar's EMA 20, 50 and 200 equal to Spark's, in 5 s; the rerun was
stored as run 2, "the same result as run 1"; on every other timeframe too
every bar equals Spark's (1m 526,722 bars in 16 s, equity curve included;
5m 105,344; 15m 35,114; 4h 2,194; 1D 365). The backend lists runs and
serves a run's trades in 0.06 s, and thins the 1m run's 526,722-point
curve to 2,001 points in 1.6 s. Chromium: the Strategy Tester opened from
the bottom bar, the run picker, the overview's stats and equity curve, the
trade list, markers on 5m and 4h for runs that traded other timeframes,
the toggle, and the picked run remembered across a reload, with no page
errors. The suite adds 51 Python tests (one through the real indicator
job) and 13 Vitest tests. The fake market is a sawtooth that loses on
every crossover once fees are paid, so the numbers say nothing about the
strategy. Left for the laptop: the same over a year of Binance's own
klines.

### Phase 4c — long/short ratio

- [x] Futures poller and the `market.futures.ratios` topic:
      `ingestion/futures_main.py`, `futures_poller.py`,
      `binance_futures_rest.py`, `ratio_topic.py`; `FuturesRatio` in
      `schema.py`.
- [x] Consumer: Postgres (a ratios table) and Redis:
      `streaming/jobs/futures_ratios.py`, `storage/ddl/futures_ratios.sql`.
- [x] Backfill: the latest 30 days of all four ratios: the poller's first
      start (and `--refetch-days`), through the topic and the consumer.
- [x] Backend: REST history and live push: `backend/routers/futures_ratios.py`.
- [x] Frontend: four indicators, each in its own pane:
      `indicators/futuresRatios.js`, `hooks/useLiveFuturesRatios.js`.
- [x] `tests/fake_binance.py`: the four Futures endpoints.

**Done when:** all four ratios show live and on 30 days of history; a
restarted poller fills in the periods it missed (inside Binance's 30
days).

**Kickoff decisions** (made 2026-11-27, inside Phase 4's decision 4):

1. **The perpetual only.** Every ratio is the USDⓈ-M perpetual's
   (`contractType=PERPETUAL` wherever an endpoint takes one), never the
   perpetual and the quarterlies combined.

**What Binance's docs say** (read through searches: the docs site is
blocked in the cloud container): each endpoint takes `period` (5m to 1d),
`limit` (default 30, max 500) and `startTime`/`endTime`, and keeps only the
latest 30 days; they share an IP limit of 1000 requests per 5 minutes. The
change log's August 2026 entry gives `globalLongShortAccountRatio`,
`topLongShortAccountRatio` and `topLongShortPositionRatio` an optional
`contractType` (PERPETUAL, CURRENT_QUARTER, NEXT_QUARTER; without it, all
contract types combined), three endpoints rather than the two the kickoff
search found, and renames `topLongShortAccountRatio`'s `symbol` to `pair`.
`takerlongshortRatio` takes the contract's own symbol. Each row's
`timestamp` is taken as its period's start, as klines' open time is.

**Choices made at kickoff** (inside the decisions; easy to change):

- **The request's shape is checked, not assumed.** Search summaries can't
  be read as the docs, so each endpoint has its parameter shapes in order
  of likelihood (`symbol` or `pair`, with `contractType=PERPETUAL`), and
  the first request falls through to the next shape when Binance refuses
  a parameter (a -11xx error), logging the one that worked. The last
  resort is `symbol` alone, only reached when Binance takes no
  `contractType` at all, where a symbol is one contract: still the
  perpetual. No shape ever leaves `contractType` off where it's accepted.
- **Stored at 5 minutes, rolled up at read time**, epoch-aligned like the
  candles: the account and position ratios take each bar's last period
  (the ratio as of the bar's close, like a candle's close); the taker
  ratio is the bar's buy volume over its sell volume. On 1m charts each
  bar shows the 5-minute period it falls in.
- **The poller is its own process** in `ingestion/` (`futures_main.py`),
  so a Futures outage or ban never touches the trade stream, and it
  resumes from its own topic: the newest period of each ratio already on
  `market.futures.ratios`. With none there (the first start, or after the
  topic's retention), it starts 30 days back, which is the backfill:
  Binance keeps nothing older. A `--refetch-days` flag fetches again
  whatever the topic holds, to restore an emptied table. One path into
  Postgres: the backfill goes through the topic and the consumer too.
- **The consumer reads the topic from its start** the first time
  (`earliest`, unlike the trade consumers), commits after Postgres has a
  batch (at-least-once; the upsert makes repeats harmless) and publishes
  which periods changed, so a refetch of unchanged history pushes nothing.
- **Live only**, like backtests: the replay has no Futures feed, and a
  replayed chart shows live's ratios for its bars.

**Choices made while building** (inside the kickoff decisions; easy to
change if you'd rather they went another way):

- **The backfill is the poller's first start**, not a lane of
  `backfill/history_backfill.py`: one fetcher and one path into Postgres
  for every period, and nothing to forget to run while Binance's 30 days
  run out. Restoring an emptied table is `futures_main.py
  --refetch-days 30`.
- **Each period is asked for 5 s after it closes**, then every 15 s until
  Binance has it (a period still missing after 10 minutes is logged). How
  soon Binance publishes a period is one of the things only the laptop
  can show.
- **The consumer publishes which periods changed, not their values**, and
  the backend rolls the touched bars up again from Postgres for each
  socket's timeframe (the newest 12 at most), so live and history come
  from the one query. No Redis SET of the newest values: a bar the chart
  shows is several periods rolled up.
- **1m charts ask for 5m** and show each period on its five minutes; the
  API refuses 1m with a message saying so.
- **The legend shows a line's latest value off the chart** when the newest
  bar has none: a ratio's period only arrives once it has closed, so the
  bar in progress never has one.
- **The fake Binance plays both sides of the August 2026 change**
  (`futures_params`), and answers for every contract combined when an
  endpoint takes a contractType but gets none, so a test can tell the
  perpetual's values from the mix.

Met in the cloud container, on a dev-style stack (Kafka, Redis, Postgres)
against the fake Binance (`tests/fake_binance.py`), the real clock: the
poller's first start fetched 30 days of all four ratios (8,639 periods
each, 72 requests) in 2 s and the consumer stored them; each endpoint
settled on its shape at once (global accounts and top positions by
`symbol`, top accounts by `pair`, all with `contractType=PERPETUAL`; taker
volume by `symbol`). Each period was asked for 5 s after it closed and
reached the browser over the socket 14 ms after the poller had it (the
17:00 period: published 17:05:05.021, stored .024, in the browser .035);
the poller, stopped across two period closes and restarted, filled both in
from the topic's tail and repeated nothing. `GET /futures-ratios` answers
in 40–65 ms (1h, 4h and 1D over the whole 30 days; 5m over the 1000 bars a
request allows). Chromium: all four indicators, each in its own pane
(three from a saved list, the fourth from the Indicators dialog), the
legend's latest values equal to the API's newest bar on 1m (its 5-minute
period), 1h and 1D, scroll-back fetching each older page's ratios, the
lines stopping where the 30 days begin, live periods landing on their bar,
no page errors. The suite adds 70 Python tests and 17 Vitest tests; all
393 and 100 pass. Left for the laptop: the same against Binance itself,
which settles the one thing the docs couldn't (which parameter shape each
endpoint takes; the poller logs it) and how soon after a close Binance
publishes a period.

## Phase 5 — more markets

Split at kickoff into 5a (more Binance symbols), 5b (more exchanges) and
5c (gold), each its own branch, pull request and laptop check, as Phases
3 and 4 were. 5b and 5c build on 5a's symbol catalogue and switcher.

**Kickoff decisions** (made 2026-11-28):

1. **ETHUSDT and SOLUSDT join BTCUSDT**, all Binance spot, each with
   everything BTCUSDT has: trades, candles, EMAs, footprint, whales,
   long/short ratios and a year of backfill.
2. **Gold is Binance Futures' XAUUSDT perpetual**, one of the TradFi
   perpetuals Binance listed in January 2026 (through Nest Exchange, its
   ADGM-regulated affiliate), not spot XAU-USD from a forex data vendor.
   Its trades carry the taker side, so gold can keep the footprint and
   whale detection that CLAUDE.md's original plan turned off for spot
   gold (an OTC market, quotes only). Its price is the perpetual's, which
   tracks spot gold closely but isn't spot.
3. **Every exchange's market is its own instrument.** Coinbase's BTC-USD
   and Kraken's markets each get their own watchlist entry, candles,
   footprint and whales, never merged with Binance's.

**Choices made at kickoff** (inside the decisions; easy to change):

- **One instrument catalogue**, `INSTRUMENTS` in `config/settings.py`:
  per symbol its exchange, base and quote, price decimals (Binance's tick
  size) and footprint step. `SYMBOLS` may only name catalogued symbols.
  The frontend reads the catalogue from a new `GET /symbols`, so there is
  no second copy to keep in step.
- **A footprint step per symbol**, at roughly the same share of its
  price: BTCUSDT $1 (unchanged, so the stored footprint stays valid),
  ETHUSDT $0.10, SOLUSDT $0.01 (its tick size). Row sizes are multiples of
  the step (1, 2, 5 … 1000 steps), and the footprint's saved row setting
  becomes a number of steps, which on BTCUSDT is the dollars it was. A
  symbol's step never changes once it has footprint stored.
- **Whale thresholds per symbol**: BTCUSDT $100K, ETHUSDT $50K, SOLUSDT
  $25K, overridden by `DSVIEW_WHALE_THRESHOLDS_USD`
  (`ETHUSDT=75000,SOLUSDT=20000`); `DSVIEW_WHALE_THRESHOLD_USD` becomes
  the threshold for a symbol without one of its own.
- **The watchlist is the symbol switcher**: a row per symbol with its
  last price and its change since the UTC day's open, both live; clicking
  a row puts it on the chart, remembered across reloads. Drawings were
  already kept per symbol; the indicator list and chart settings stay
  shared by every symbol.
- **Binance spot symbols keep their bare names** (`BTCUSDT`), so a year
  of stored history keeps its keys. 5b's and 5c's markets need ids that
  can't collide with them (Kraken also lists a BTCUSDT; a perpetual and a
  spot market can share a name): settled when 5b starts.

### Phase 5a — more Binance symbols

- [x] Instrument catalogue: `INSTRUMENTS`, per-symbol whale thresholds,
      `SYMBOLS` defaulting to all three (`config/settings.py`).
- [x] Footprint step per symbol: the live and Gold footprint
      (`streaming/footprint_windowing.py`), the backfill
      (`backfill/footprint_rows.py`), backtests
      (`backtest/lake_history.py`), the backend's footprint routes and the
      chart's footprint and volume profiles.
- [x] Per-symbol whale thresholds in the whale detector.
- [x] Silver: deduplicate on `(exchange, symbol, trade_id)`, not `trade_id`
      alone (`streaming/jobs/storage_writer.py`). Binance numbers trades
      per symbol, so once a second symbol flows, two trades can share an
      id and Silver would drop one. Found in Phase 1; harmless while
      BTCUSDT was the only symbol.
- [x] `GET /symbols`: the catalogue for the frontend.
- [x] Symbol switcher and a multi-row watchlist (`App.jsx` hardcoded
      `BTCUSDT` before).
- [x] Price formatting from each symbol's decimals (TODO in `Legend.jsx`).
- [x] Whale repeats keyed on `(exchange, symbol, trade_id)` in the right
      panel and the Telegram bot (found while building: the same id in two
      symbols is two trades).

**Done when:** three symbols flow at once, each with its own candles,
EMAs, footprint, whales and ratios; switching symbols in the UI works end
to end (chart, indicators, footprint, volume profiles, ratios, whales,
replay, Strategy Tester).

**Choices made while building** (inside the kickoff decisions; easy to
change if you'd rather they went another way):

- **An unlisted symbol isn't refused**: it gets BTCUSDT's $1 step and 2
  decimals, what every symbol had before, and ingestion logs a warning
  at start. Refusing would have stopped every test (each uses a symbol of
  its own) and any quick `DSVIEW_SYMBOLS` experiment.
- **Silver's dedup also stopped growing**: `dropDuplicates()` had no
  event-time column among its keys, so its state kept every trade id
  since the checkpoint began. `dropDuplicatesWithinWatermark()` lets them
  go. The state's schema changed, so Silver starts afresh once (laptop
  checklist below); nothing reads Silver yet.
- **Spark's footprint division keeps 10 decimals**: the step is cast to
  `decimal(18, 8)` before dividing, where `(38, 18)` by `(38, 18)` kept
  only 6, enough to round a price a hair below a level up onto it.
- **The watchlist's prices are always live's**, a replay or not, as
  TradingView's watchlist stays real-time during its bar replay; the
  chart and the whale list follow the replay as before. Its change is
  since the UTC day's open, from the newest 1D bar.
- **`GET /symbols` is cached in localStorage**, so a reload has the list,
  the decimals and the step before the backend answers; the chart
  remounts if they arrive different.
- **The fake Binance prices BTCUSDT, ETHUSDT and SOLUSDT near their real
  levels** (97,000, 3,500, 180), so a dev-style stack on it shows each
  symbol's decimals and footprint step as they'll look live.

Met in the cloud container, on a dev-style stack (Kafka, Redis, Postgres,
the three Spark jobs, every Python service, the backend and Vite) against
the fake Binance, with synthetic live trades for all three symbols
through ingestion's real producer (sharing one trade-id range, as
Binance's can overlap): the backfill filled 30 days of candles and 3 days
of aggTrades for all three in 6 s, `footprint_1m` holding whole dollars
for BTCUSDT, tenths for ETHUSDT and cents for SOLUSDT, as did the live
footprint. The whale detector flagged a $27K SOLUSDT trade and passed a
$21.6K one, under SOLUSDT's $25K; ETHUSDT's at $56K, BTCUSDT's at $116K.
Silver kept every symbol's trades (518 each) where `trade_id` alone would
have kept one in three. `GET /footprint/SOLUSDT` answered at $0.01 rows and
refused `row_size=0.005` (422); an ETHUSDT profile picked $0.30 rows. A
SOLUSDT replay of ten minutes of aggTrades matched Binance's klines on all
ten; a SOLUSDT backtest's EMAs equalled Spark's on 737 of 737 1h bars.
Chromium: the watchlist's three rows live with their day change; a click
on SOLUSDT put it on the chart at its decimals, remembered across a
reload; its footprint drew $0.01 rows and the row menu offered $0.01 to
$10; ETHUSDT's 5m footprint chose $0.20 rows; the whale panel listed each
symbol's threshold; SOLUSDT's Strategy Tester run and long/short pane
showed; no page errors. The suite adds 17 Python tests and 17 Vitest
tests; all 410 and 117 pass. Left for the laptop: the same on live Binance,
which settles whether the thresholds and steps suit the real markets
(how many whales an hour each symbol gives; how many rows a minute spans).

### Phase 5b — more exchanges

**Kickoff decisions** (made 2026-12-03):

1. **Market ids are the exchange's name, an underscore and the pair**:
   `COINBASE_BTCUSD`, `KRAKEN_ETHUSD`. Binance's keep their bare names
   (Phase 5's kickoff), and a Binance symbol never holds an underscore,
   so the two can't collide. Safe in Parquet folder names, URLs and Redis
   keys; the watchlist shows the pair and the exchange, not the id.
2. **BTC, ETH and SOL against USD on both Coinbase and Kraken**: six new
   markets, nine in all. USD is where both exchanges trade the most.
3. **History like Binance's where it's cheap**: Coinbase gets a year of
   1-minute candles and 30 days of trades, as Binance does. Kraken's API
   keeps only its last 720 1-minute candles (12 hours), so Kraken gets 30
   days of trades, with its candles and footprint built from them; its
   backtests cover those 30 days.
4. **The long/short ratios of Binance's perpetual for the same coin**:
   Coinbase's and Kraken's BTC/USD charts show Binance Futures' BTCUSDT
   ratios, labelled as Binance Futures' as they already are. They measure
   market-wide positioning, so they still apply.

**Choices made at kickoff** (inside the decisions; easy to change):

- **Coinbase's `side` is the maker's**, by its docs ("The maker's side of
  the trade") and by its live feed: in 30 s of `market_trades` on
  2026-12-03, all 244 multi-price sweeps by one taker ran against the
  side reported, while Kraken's 31 ran with it (its `side` is the
  taker's). The Coinbase adapter and its backfill flip it, so `side`
  means the taker's everywhere in DSView.
- **Trades only** from Coinbase and Kraken. Their books come as a
  snapshot plus changes, so a depth feed means keeping each book: that
  belongs with the order book (Phase 7).
- **Reconnects fill their gap without double counting.** Both exchanges
  send recent trades on subscribing (Coinbase 100 per market, Kraken
  50) and number each market's trades in sequence, so an adapter sends a
  snapshot's trades newer than the last it sent, none on its first
  connection (a previous run may have sent them), and drops anything at
  or below the last id.
- **Each coin keeps Binance's whale threshold and footprint step**: $100K
  and $1 for BTC, $50K and $0.10 for ETH, $25K and $0.01 for SOL. Price
  decimals are each market's tick: Kraken's BTC/USD trades in $0.10
  steps, so 1 decimal; every other new market 2.
- **The catalogue knows each market's own name** (`BTC-USD` on Coinbase,
  `BTC/USD` on Kraken) and the Binance perpetual its ratios come from.
  The Futures poller follows the perpetual of every market's coin, once
  per perpetual.
- **Coinbase's candles carry no trade count**, unlike Binance's klines,
  so `candles_1m.trade_count` becomes nullable: unknown for the minutes
  Coinbase's own candles fill (those before its trade days, as it
  turned out: see below). Nothing on the chart shows it.
- **Coinbase's trade history is paged back from a trade id**; a day's
  first trade is found by bisecting ids, so days are fetched in parallel
  as Binance's are. Kraken's is paged forward from a time, at a request a
  second by default.
- **Bronze keeps one layout for every exchange**: each exchange's trades
  go to `bronze/agg_trades` as aggregates of one fill, and the minutes
  built from them to `bronze/klines_1m`, so replay and backtests read
  every market alike.
- **The cloud container now reaches Coinbase's and Kraken's APIs**, so
  their adapters are tested on live data here; Binance stays the
  laptop's.

- [x] Instrument ids that can't collide across exchanges.
- [x] Coinbase Advanced Trade and Kraken WS v2 adapters (subclasses of
      `BaseExchangeClient`).
- [x] Per-exchange history: what the backfill, replay and backtests do
      for a market that isn't on Binance.

**Done when:** two or more exchanges flow at once, each market on its own
chart.

**Choices made while building** (inside the kickoff decisions; easy to
change if you'd rather they went another way):

- **Coinbase's first trade of a day is found by searching trade ids**:
  its public trades page back from an id and take no time, so a span's
  ends are found by interpolating on time, then halving, remembering every
  trade seen: about eight requests for the first day and four for each
  day after, checked on the real API. Its ids run on one by one, so the
  days between are then read 1000 ids a request.
- **Coinbase is the slow exchange to backfill.** Measured on its API in
  November 2026, BTC-USD trades about 1.46 million times a day (4.7
  million on 2026-12-03, a volatile one, which took 17 minutes to fetch),
  ETH-USD 270,000, SOL-USD 160,000: 30 days of
  the three is about 57,000 requests, three hours at 5 a second, half
  Coinbase's public limit. Kraken's three are about 8,000 requests, two
  hours at Kraken's one a second, side by side with Coinbase's. Exchanges
  run at once, each exchange's markets one after another, and one
  exchange failing doesn't stop the others.
- **Kraken's candles only reach as far back as its trades**: `--days`
  past `--trade-days` is said in the log and skipped for Kraken, never
  fetched (its API keeps 12 hours of candles).
- **Coinbase's candles are built from its trades within the trade days**,
  as Kraken's are; Coinbase's own fill only the days before. Its candles
  don't match its public trades: on the end-to-end run, BTC-USD's
  candles for 2026-12-03 had the open of their minute's trades on 59% of
  minutes, the high on 60%, the low on 48% and the close on 72%, with the
  volume nearly always equal. Neither a clock offset nor one taker side
  explains it, and Coinbase Exchange's candle endpoint gives the same
  candles. Its live candles, from its WebSocket's trades, equalled those
  built from its REST trades on every minute compared. So the chart, the
  footprint, replays and backtests now agree on a Coinbase market's trade
  days. A rerun rebuilds a trade day whose Bronze klines are Coinbase's
  own (an earlier run's, with fewer trade days).
- **A live candle keeps its trade count when Coinbase's candle replaces
  it** (`COALESCE`), before the trade days: Coinbase's has none, so the
  minute keeps the count Spark gave it, and a minute only the backfill
  has keeps NULL. Backtests and the replay's comparison read such
  minutes as traded, not empty.
- **A minute opens and closes on its first and last trade by time, then
  trade id** (`candle_windowing.py`). A sweep's fills can share one
  timestamp (Kraken's to the same 100 ns, Coinbase's to the microsecond,
  Binance's to the millisecond), and Spark's `min_by`/`max_by` kept
  whichever tied row it met last, so a minute that opened on a sweep
  took the sweep's last fill as its open. The end-to-end run found it as
  3 of 20 Kraken replay minutes differing from their klines; Binance's
  live candles had it too, less often. Gold's candle query keeps the
  aggregation in its state, so Gold's candles start afresh once (the
  laptop checklist).
- **Kraken's errors come inside an HTTP 200** and are sorted by kind: a
  rate limit pauses every request (a minute: Kraken names no wait),
  `EService:` is retried with backoff, anything else ends the run with
  Kraken's message.
- **A live ratio message names both the chart's market and the perpetual**
  (`symbol`, `perpetual`), and the ratio legend's tooltip names the
  perpetual: "…5-minute data: BTCUSDT" on Coinbase's and Kraken's charts.
- **A market is shown by its pair and its exchange everywhere**: the
  watchlist, the top bar, the legend ("BTCUSD · Kraken"), the whale list
  (the exchange beside each whale's notional, where an eight-decimal
  Coinbase quantity can't push it out of sight, found on the end-to-end
  run) and the Telegram card (`🐋 BUY · BTCUSD`, then `Coinbase · …`).
  DSView's own ids (`KRAKEN_BTCUSD`) only appear in URLs, keys and logs.
- **The whale list's caption names each coin's threshold once**: "BTC
  $100K · ETH $50K · SOL $25K or more", not nine entries.
- **The fake Binance answers Coinbase's and Kraken's history too**, each
  endpoint in its real shape (Kraken's errors inside a 200 included), so
  the backfill's tests run every exchange on one server.

Met in the cloud container, on a dev-style stack (Kafka, Redis, Postgres,
the three Spark jobs, every Python service, the backend and Vite) with
Coinbase's and Kraken's real WebSockets and REST APIs, and Binance from
the fake (`tests/fake_binance.py`) with synthetic live trades through
ingestion's real producer. All nine markets had live candles, EMAs,
Bronze and a live footprint within a minute (whole dollars for BTC,
tenths for ETH, cents for SOL, on every exchange). In the first quarter
hour the whale detector flagged nine real trades over their coin's
threshold, seven on Coinbase and two on Kraken, the largest a $356K
Coinbase BTC buy; the fake Telegram's card read `🐋 BUY · BTCUSD`,
`Coinbase · 01:57:22 UTC`. The backfill took each new market's trades
from the previous UTC midnight, and two days of Coinbase's own candles
before them: Coinbase BTC-USD's 2026-12-03 was 4,713,302 trades (17
minutes), Kraken BTC/USD's 450,273 (8 minutes); each market's indicators
rebuilt themselves when its revision moved. Checked minute by minute,
exactly:

- A replay of 20 minutes of Kraken BTC's trades against the klines built
  from them: 17 of 20 at first. Each of the three others opened on a
  sweep whose fills share one timestamp, where Spark kept the last fill.
  20 of 20 once open and close were ordered by trade id.
- Kraken's live candles (its WebSocket through Spark) against candles
  rebuilt from its REST trades: every whole minute after that fix equal
  on all three markets, trade counts included, so the adapter neither
  missed nor repeated a trade (before it, only the sweep-opened minutes'
  opens differed).
- Coinbase's the same: 54 of 54 minutes after the fix (18 per market)
  equal, trade counts included. Coinbase's own candles for those minutes
  agreed with them on 3, 9 and 11 of 18 (BTC, ETH, SOL); over all of
  2026-12-03, BTC-USD's had the open of their minute's trades on 59% of
  minutes and the low on 48%. Hence Coinbase's trade days now get
  candles built from its trades.
- A replay of 20 minutes of Coinbase BTC's trades (177,675) against its
  klines: 0 of 20 while they were Coinbase's own candles, 20 of 20 once
  a rerun of the backfill had built them from its trades (34 s for the
  three markets' two days, nothing fetched; the indicators rebuilt
  again).
- Replays of the live recording against Gold: Coinbase SOL 2 of 2,
  Kraken BTC 5 of 5.

A Kraken ETH chart's ratios were exactly Binance's ETHUSDT's, over REST
and the live socket (whose messages name both). A Kraken BTC 5m
backtest's EMAs equalled Spark's on 310 of 310 bars. Chromium: the
watchlist's nine rows with pair, exchange, live price and day change,
Kraken's BTC at one decimal; a Kraken chart's legend "BTCUSD · Kraken",
its EMA "Computed by Spark" after the rebuild and its ratio pane's
tooltip naming BTCUSDT; Kraken ETH's footprint at $0.50 rows; a Coinbase
SOL replay started through the backend's API, the whale list saying
Replay; the Strategy Tester with the Kraken run's trades on the chart;
no page errors. The suite adds 65 Python tests and 4 Vitest tests; all
475 and 121 pass. Left for the laptop: Binance live beside the other
two, the full history (a year of Coinbase candles, 30 days of both
exchanges' trades), and the phone.

### Phase 5c — gold

- [ ] A Binance USDⓈ-M Futures trade adapter for XAUUSDT (Futures streams
      are another host and format than spot's).
- [ ] Backfill from Futures klines and aggTrades.
- [ ] Per-asset feature flags, for whatever Binance doesn't publish for a
      TradFi perpetual (the long/short ratios, perhaps).
- [ ] Gold's catalogue entry: price decimals, footprint step, whale
      threshold.

**Done when:** gold runs end to end beside the crypto symbols, with every
feature Binance's data supports for it.

## Phase 6 — production readiness

- [ ] Data quality: Great Expectations checks on Bronze, Silver and Gold.
- [ ] Dead-letter topic `market.trades.dlq`, so malformed trades are kept
      instead of dropped (a suggestion in the diagram).
- [ ] Schema Registry for the trade schema (a suggestion in the diagram).
- [ ] Observability: Prometheus and Grafana.
- [ ] Containerize the backend and frontend.
- [ ] Frontend backend URLs from environment variables (TODO in
      `frontend/src/config.js`).
- [ ] Postgres connection pool (TODO in `backend/postgres_client.py`).
- [ ] A timeframe query parameter on `/ws/candles` (TODO in `routers/ws.py`;
      moved from Phase 5, since nothing needs it yet: the chart rolls
      the 1m stream up itself).
- [ ] Chart: fill in the bars missed while the live socket was
      disconnected. Since Phase 1 it reconnects and resumes with the
      minute in progress, but minutes that closed entirely during a
      longer outage stay missing until a reload (a backend restart's
      second or two misses nothing). Needs a fetch since the last bar,
      merged like a scroll-back page, plus reseeding
      `useTimeframeCandle`'s open bucket.
- [ ] Chart: the browser's VWAP starts at the first loaded bar rather than
      at midnight UTC, so on 1m (300 bars, five hours) it is wrong for most
      of the day. Found at Phase 2's kickoff; VWAP wasn't chosen for Spark.
      Fix by fetching the day's bars for it, or move it to Spark.
- [ ] Optional (suggestions in the diagram): a batch scheduler and a
      Gold → Postgres sync.

**Kickoff decisions:** which of these must land before any move to the
cloud.

**Done when:** quality checks run against every layer; a Grafana dashboard
shows pipeline lag and throughput; the backend and frontend run in
containers.

## Phase 7 — stretch and future

- [ ] Order book: reconstruct book state from `market.depth.raw` (flowing
      since day one, unread so far); depth imbalance; heatmap.
- [ ] AI layer: FinBERT or CryptoBERT sentiment from a news and social
      source; a Kronos-style candlestick forecast overlay.
- [ ] Optional: CoinGecko for market-wide context (e.g. BTC dominance).

Scoped in detail at kickoff.

## Not scheduled

- **Cloud move (AWS: MSK, EMR, ElastiCache, S3):** its own plan, after
  Phase 6.
