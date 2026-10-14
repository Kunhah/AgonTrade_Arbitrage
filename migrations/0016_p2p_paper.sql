-- P2P paper trading: per-user bots that simulate taking P2P routes against
-- live ad books (see src/p2p_paper.rs), and the trades they simulate. A trade
-- is stored whole as JSON - its shape follows the engine - with the columns
-- the dashboard filters and sums on pulled out beside it.
CREATE TABLE IF NOT EXISTS p2p_paper_bots (
  bot_id      UUID PRIMARY KEY,
  user_id     TEXT NOT NULL,
  name        TEXT NOT NULL,
  is_active   BOOLEAN NOT NULL DEFAULT FALSE,
  config      JSONB NOT NULL,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS p2p_paper_bots_user_idx ON p2p_paper_bots (user_id);
CREATE INDEX IF NOT EXISTS p2p_paper_bots_active_idx
  ON p2p_paper_bots (is_active) WHERE is_active = TRUE;

CREATE TABLE IF NOT EXISTS p2p_paper_trades (
  trade_id    UUID PRIMARY KEY,
  bot_id      UUID NOT NULL REFERENCES p2p_paper_bots (bot_id) ON DELETE CASCADE,
  user_id     TEXT NOT NULL,
  is_open     BOOLEAN NOT NULL,
  pnl_fiat    NUMERIC,
  opened_at   TIMESTAMPTZ NOT NULL,
  closed_at   TIMESTAMPTZ,
  trade       JSONB NOT NULL,
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS p2p_paper_trades_bot_idx
  ON p2p_paper_trades (bot_id, opened_at DESC);
CREATE INDEX IF NOT EXISTS p2p_paper_trades_open_idx
  ON p2p_paper_trades (bot_id) WHERE is_open = TRUE;
