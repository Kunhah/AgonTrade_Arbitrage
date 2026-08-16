-- Per-user Polymarket prediction-arbitrage bots. Distinct from the cross-venue
-- `arbitrage_profiles` (different engine), so it gets its own table + runner.
-- The detector thresholds live in `config` jsonb; `paper` gates execution
-- (paper = detect-only). A live bot ALSO needs the server-side operator creds
-- + POLYMARKET_LIVE_ENABLED before any order is placed.
CREATE TABLE IF NOT EXISTS prediction_bots (
  bot_id      UUID PRIMARY KEY,
  user_id     TEXT NOT NULL,
  name        TEXT NOT NULL,
  is_active   BOOLEAN NOT NULL DEFAULT FALSE,
  paper       BOOLEAN NOT NULL DEFAULT TRUE,
  config      JSONB NOT NULL,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS prediction_bots_user_idx ON prediction_bots (user_id);
CREATE INDEX IF NOT EXISTS prediction_bots_active_idx
  ON prediction_bots (is_active) WHERE is_active = TRUE;

-- Scope discovered opportunities to the bot (and user) that found them. The
-- system-wide env scanner leaves these NULL; the per-bot runner stamps them so
-- the dashboard can filter a bot's own opportunities.
ALTER TABLE prediction_opportunities
  ADD COLUMN IF NOT EXISTS bot_id UUID,
  ADD COLUMN IF NOT EXISTS user_id TEXT;

CREATE INDEX IF NOT EXISTS prediction_opportunities_bot
  ON prediction_opportunities (bot_id, recorded_at DESC);
