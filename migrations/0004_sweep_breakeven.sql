-- Break-even guard for auto-sweep / manual conversions. The sweep must not
-- dump a volatile balance below what it cost (plus fees), so each conversion
-- now checks net-of-fee proceeds against a reference price:
--   1. the recorded cost basis of held lots for that asset (preferred), else
--   2. a per-asset min sell price the operator configures here.
-- `breakeven_safety_bps` is an extra margin required *above* pure break-even
-- before a convert fires, mirroring the execution engine's held-position
-- resell logic.
ALTER TABLE auto_sweep_settings
  ADD COLUMN IF NOT EXISTS min_sell_prices JSONB NOT NULL DEFAULT '{}'::jsonb,
  ADD COLUMN IF NOT EXISTS breakeven_safety_bps NUMERIC(28,8) NOT NULL DEFAULT 0;
