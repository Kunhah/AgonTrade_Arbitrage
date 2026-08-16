-- Targeted indexes for two hot read paths that the original schema left to
-- full / wide scans. Both are idempotent (IF NOT EXISTS) and safe to replay on
-- every startup. Created on the partitioned parents so Postgres cascades them
-- to every existing and future monthly partition automatically.

-- 1. Auto-sweep break-even guard: held_basis_summary() runs once per held
--    asset on every sweep tick (per account, every sweep_interval_secs). Its
--    predicate is
--        user_id = $1
--        AND status = 'buy_only_held'
--        AND buy_executed_price IS NOT NULL
--        AND quantity > 0
--        AND upper(split_part(symbol, '/', 1)) = $2
--    The upper(split_part(...)) expression defeats any plain symbol index, and
--    no index narrows on status, so today this scans *all* of a user's trades
--    across every partition. A partial expression index keyed on
--    (user_id, base-asset) over only the held-lot rows turns that into a
--    direct lookup, and — because the partial predicate already encodes
--    status/price/quantity — keeps the index tiny (held lots are a small
--    fraction of the append-only trade ledger).
CREATE INDEX IF NOT EXISTS trades_held_basis_idx
  ON trades (user_id, (upper(split_part(symbol, '/', 1))))
  WHERE status = 'buy_only_held'
    AND buy_executed_price IS NOT NULL
    AND quantity > 0;

-- 2. Dashboard carry-position listing: list_carry_positions() filters on
--    user_id and ORDER BY opened_at DESC for both open *and* closed rows. The
--    only existing index (idx_carry_positions_open) is partial on
--    status = 'open', so the general listing falls back to a full filter +
--    in-memory sort. This composite serves the WHERE + ORDER BY directly.
CREATE INDEX IF NOT EXISTS idx_carry_positions_user_opened
  ON carry_positions (user_id, opened_at DESC);
