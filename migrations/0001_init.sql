-- Bot-managed schema. Idempotent on every startup.
-- Lives in the same Postgres database as the web service's Prisma tables;
-- table names are non-overlapping. user_id is plain TEXT (not a FK) so the
-- bot can boot independently of the web service's migration order.

CREATE TABLE IF NOT EXISTS exchange_accounts (
  account_id              UUID PRIMARY KEY,
  user_id                 TEXT NOT NULL,
  label                   TEXT NOT NULL,
  exchange_type             TEXT NOT NULL,
  api_key_encrypted       TEXT NOT NULL,
  secret_key_encrypted    TEXT NOT NULL,
  passphrase_encrypted    TEXT,
  is_testnet              BOOLEAN NOT NULL,
  onchain                 JSONB,
  metadata                JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS exchange_accounts_user_id_idx
  ON exchange_accounts (user_id);

CREATE TABLE IF NOT EXISTS arbitrage_profiles (
  profile_id              UUID PRIMARY KEY,
  user_id                 TEXT NOT NULL,
  name                    TEXT NOT NULL,
  description             TEXT,
  is_active               BOOLEAN NOT NULL DEFAULT FALSE,
  symbols                 JSONB NOT NULL,
  exchanges               JSONB NOT NULL,
  execution               JSONB NOT NULL,
  scoring                 JSONB NOT NULL,
  metadata                JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS arbitrage_profiles_user_id_idx
  ON arbitrage_profiles (user_id);
CREATE INDEX IF NOT EXISTS arbitrage_profiles_active_idx
  ON arbitrage_profiles (is_active) WHERE is_active = TRUE;

-- Append-only opportunities. Partitioned by month so we can drop a month
-- of history with one DDL and so range scans only touch relevant partitions.
CREATE TABLE IF NOT EXISTS opportunities (
  opportunity_id          BIGSERIAL,
  user_id                 TEXT NOT NULL,
  profile_id              UUID NOT NULL,
  symbol                  TEXT NOT NULL,
  buy_exchange            TEXT NOT NULL,
  sell_exchange           TEXT NOT NULL,
  buy_price               NUMERIC(28,12) NOT NULL,
  sell_price              NUMERIC(28,12) NOT NULL,
  quantity                NUMERIC(28,18) NOT NULL,
  gross_spread_bps        NUMERIC(12,4) NOT NULL,
  net_edge_bps            NUMERIC(12,4) NOT NULL,
  detected_at             TIMESTAMPTZ NOT NULL,
  recorded_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (opportunity_id, recorded_at)
) PARTITION BY RANGE (recorded_at);

-- BRIN is ~1000x smaller than B-tree on append-only timestamp columns;
-- ideal because data arrives in time order and never gets updated.
CREATE INDEX IF NOT EXISTS opportunities_recorded_brin
  ON opportunities USING BRIN (recorded_at);
CREATE INDEX IF NOT EXISTS opportunities_profile_time
  ON opportunities (profile_id, recorded_at DESC);
CREATE INDEX IF NOT EXISTS opportunities_user_time
  ON opportunities (user_id, recorded_at DESC);

-- Append-only executed trades. Same partitioning + indexing pattern.
CREATE TABLE IF NOT EXISTS trades (
  trade_id                BIGSERIAL,
  user_id                 TEXT NOT NULL,
  profile_id              UUID NOT NULL,
  opportunity_id          BIGINT,
  symbol                  TEXT NOT NULL,
  buy_exchange            TEXT NOT NULL,
  sell_exchange           TEXT NOT NULL,
  buy_price               NUMERIC(28,12) NOT NULL,
  sell_price              NUMERIC(28,12) NOT NULL,
  buy_executed_price      NUMERIC(28,12),
  sell_executed_price     NUMERIC(28,12),
  quantity                NUMERIC(28,18) NOT NULL,
  expected_edge_bps       NUMERIC(12,4) NOT NULL,
  realized_edge_bps       NUMERIC(12,4),
  status                  TEXT NOT NULL,
  failure_reason          TEXT,
  metadata                JSONB NOT NULL DEFAULT '{}'::jsonb,
  detected_at             TIMESTAMPTZ NOT NULL,
  recorded_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (trade_id, recorded_at)
) PARTITION BY RANGE (recorded_at);

CREATE INDEX IF NOT EXISTS trades_recorded_brin
  ON trades USING BRIN (recorded_at);
CREATE INDEX IF NOT EXISTS trades_profile_time
  ON trades (profile_id, recorded_at DESC);
CREATE INDEX IF NOT EXISTS trades_user_time
  ON trades (user_id, recorded_at DESC);
CREATE INDEX IF NOT EXISTS trades_failures
  ON trades (recorded_at DESC) WHERE status <> 'success';

-- Helper to create a monthly partition for a parent partitioned table.
-- Called by the bot at startup and on a periodic timer; idempotent.
CREATE OR REPLACE FUNCTION ensure_monthly_partition(
  parent_table TEXT,
  month_anchor TIMESTAMPTZ
) RETURNS void AS $$
DECLARE
  start_date  TIMESTAMPTZ := date_trunc('month', month_anchor);
  end_date    TIMESTAMPTZ := start_date + INTERVAL '1 month';
  part_name   TEXT := format(
    '%s_y%sm%s',
    parent_table,
    to_char(start_date, 'YYYY'),
    to_char(start_date, 'MM')
  );
BEGIN
  EXECUTE format(
    'CREATE TABLE IF NOT EXISTS %I PARTITION OF %I FOR VALUES FROM (%L) TO (%L)',
    part_name, parent_table, start_date, end_date
  );
END;
$$ LANGUAGE plpgsql;
