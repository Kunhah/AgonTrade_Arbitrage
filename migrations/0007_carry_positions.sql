-- Cash-and-carry (spot-perp funding) positions.
--
-- A carry position is long spot + short perp held to collect funding. Unlike
-- `trades` (instant, terminal rows) these are long-lived and mutate: funding
-- accrues and the position later closes. Persisted so the manager can recover
-- open positions across restarts instead of losing track of live exposure.
CREATE TABLE IF NOT EXISTS carry_positions (
    carry_id          BIGSERIAL PRIMARY KEY,
    user_id           TEXT        NOT NULL,
    profile_id        TEXT,
    symbol            TEXT        NOT NULL,
    spot_exchange     TEXT        NOT NULL,
    perp_exchange     TEXT        NOT NULL,
    notional_usd      NUMERIC     NOT NULL,
    quantity          NUMERIC     NOT NULL,
    spot_entry_price  NUMERIC     NOT NULL,
    perp_entry_price  NUMERIC     NOT NULL,
    leverage          INTEGER     NOT NULL,
    entry_funding_apr_pct NUMERIC NOT NULL,
    accrued_funding_usd   NUMERIC NOT NULL DEFAULT 0,
    -- 'open' | 'closed'
    status            TEXT        NOT NULL DEFAULT 'open',
    close_reason      TEXT,
    opened_at         TIMESTAMPTZ NOT NULL,
    closed_at         TIMESTAMPTZ,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Fast lookup of a user's still-open positions on restart / for the dashboard.
CREATE INDEX IF NOT EXISTS idx_carry_positions_open
    ON carry_positions (user_id, status)
    WHERE status = 'open';
