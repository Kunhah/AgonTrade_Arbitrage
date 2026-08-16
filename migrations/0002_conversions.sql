-- Per-account auto-sweep configuration. One row per exchange_account; absent
-- row = sweep disabled. min_reserves is a JSONB map of {asset: decimal} that
-- the operator wants the sweep worker to leave behind on the exchange so the
-- bot's strategies still have inventory to work with.
CREATE TABLE IF NOT EXISTS auto_sweep_settings (
  account_id              UUID PRIMARY KEY,
  user_id                 TEXT NOT NULL,
  enabled                 BOOLEAN NOT NULL DEFAULT FALSE,
  target_stable           TEXT NOT NULL DEFAULT 'USDT',
  threshold_usd           NUMERIC(28,8) NOT NULL DEFAULT 50,
  min_notional_usd        NUMERIC(28,8) NOT NULL DEFAULT 10,
  min_reserves            JSONB NOT NULL DEFAULT '{}'::jsonb,
  excluded_assets         JSONB NOT NULL DEFAULT '[]'::jsonb,
  updated_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS auto_sweep_settings_user_idx
  ON auto_sweep_settings (user_id);
CREATE INDEX IF NOT EXISTS auto_sweep_settings_enabled_idx
  ON auto_sweep_settings (enabled) WHERE enabled = TRUE;

-- Append-only conversion ledger. One row per attempted convert (manual or
-- auto_sweep). Same monthly-partition pattern as `trades` so retention is
-- one DDL per month.
CREATE TABLE IF NOT EXISTS conversions (
  conversion_id           BIGSERIAL,
  user_id                 TEXT NOT NULL,
  account_id              UUID NOT NULL,
  exchange                TEXT NOT NULL,
  from_asset              TEXT NOT NULL,
  to_asset                TEXT NOT NULL,
  requested_amount        NUMERIC(28,18) NOT NULL,
  executed_amount         NUMERIC(28,18),
  executed_price          NUMERIC(28,12),
  -- 'manual' or 'auto_sweep'.
  source                  TEXT NOT NULL,
  -- 'success', 'failed', 'skipped' (skipped = below min notional, etc).
  status                  TEXT NOT NULL,
  failure_reason          TEXT,
  metadata                JSONB NOT NULL DEFAULT '{}'::jsonb,
  recorded_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (conversion_id, recorded_at)
) PARTITION BY RANGE (recorded_at);

CREATE INDEX IF NOT EXISTS conversions_recorded_brin
  ON conversions USING BRIN (recorded_at);
CREATE INDEX IF NOT EXISTS conversions_user_time
  ON conversions (user_id, recorded_at DESC);
CREATE INDEX IF NOT EXISTS conversions_account_time
  ON conversions (account_id, recorded_at DESC);
