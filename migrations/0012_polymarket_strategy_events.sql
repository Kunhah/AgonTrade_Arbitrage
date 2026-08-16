-- Append-only journal for the Polymarket strategies that are *not* the pure
-- set arbitrage (which has its own `prediction_opportunities` table because it
-- has a fixed, fully-typed shape).
--
-- Dip-arb legs, copy-trade decisions and trend entries each carry a different
-- payload and are all low-volume relative to the book scanner, so they share
-- one table with a jsonb `detail` rather than three near-empty ones. The typed
-- columns are exactly the fields every strategy has in common and that we
-- filter or aggregate on; anything strategy-specific lives in `detail`.
--
-- Partitioned by month with the BRIN-on-timestamp pattern used by
-- `opportunities` / `trades` / `prediction_opportunities`.
CREATE TABLE IF NOT EXISTS polymarket_strategy_events (
  event_id       BIGSERIAL,
  strategy       TEXT NOT NULL,          -- dip_arb | smart_money | trend
  event_type     TEXT NOT NULL,          -- leg1_signal | leg2_signal | leg1_exit | copy_trade | ...
  market_id      TEXT NOT NULL,          -- conditionId
  market_slug    TEXT,
  side           TEXT,                   -- buy | sell (null when not applicable)
  price          NUMERIC(28,12),
  size           NUMERIC(28,12),
  notional_usd   NUMERIC(28,12),
  -- Whether this was recorded in paper mode. Mixing paper and live rows in one
  -- table without this flag would silently corrupt every PnL aggregate.
  paper          BOOLEAN NOT NULL DEFAULT TRUE,
  detail         JSONB NOT NULL DEFAULT '{}'::jsonb,
  recorded_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (event_id, recorded_at)
) PARTITION BY RANGE (recorded_at);

CREATE INDEX IF NOT EXISTS polymarket_strategy_events_recorded_brin
  ON polymarket_strategy_events USING BRIN (recorded_at);
CREATE INDEX IF NOT EXISTS polymarket_strategy_events_time
  ON polymarket_strategy_events (recorded_at DESC);
CREATE INDEX IF NOT EXISTS polymarket_strategy_events_strategy
  ON polymarket_strategy_events (strategy, recorded_at DESC);
