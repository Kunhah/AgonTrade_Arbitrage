-- Additional per-account auto-sweep tuning:
--   taker_fee_bps_override — use the account's real fee tier in the break-even
--     guard instead of the conservative published-rate default. NULL = default.
--   sweep_interval_secs    — per-account cadence overriding the global tick.
--   min_hold_age_secs      — don't sweep an asset whose newest held lot is
--     younger than this, so the sweep doesn't race the execution engine's
--     break-even resell and lets fresh arb legs settle. 0 = no wait.
--   convert_style          — 'market' (taker, immediate) or 'maker' (rest a
--     post-only limit at break-even, defer if unfilled).
--   maker_ttl_secs         — how long a resting maker order may sit before
--     it's cancelled and the convert deferred to a later tick.
ALTER TABLE auto_sweep_settings
  ADD COLUMN IF NOT EXISTS taker_fee_bps_override NUMERIC(28,8),
  ADD COLUMN IF NOT EXISTS sweep_interval_secs INTEGER NOT NULL DEFAULT 300,
  ADD COLUMN IF NOT EXISTS min_hold_age_secs INTEGER NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS convert_style TEXT NOT NULL DEFAULT 'market',
  ADD COLUMN IF NOT EXISTS maker_ttl_secs INTEGER NOT NULL DEFAULT 5;
