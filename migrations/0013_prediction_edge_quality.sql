-- Edge-quality columns for prediction-arb opportunities.
--
-- The original table recorded the *touch* edge only: the sum of best asks at
-- the moment of the scan. That number decides nothing on its own, because you
-- can fill only a few shares at the touch. These columns add the two things
-- that actually determine whether the strategy makes money:
--
--   * depth_*   - what a real-sized position would earn, from walking the whole
--                 book (crate::prediction_quality), not just the top level.
--   * scans_seen / first_seen_at - how long the arb stood. A fat edge that
--                 vanishes in one 30s scan can't be filled in practice; a
--                 workable arb persists across several.
--
-- Together they let `prediction_edge_summary` answer "is there a fillable,
-- fee-clearing edge here, and how often?" from recorded data, with no capital
-- at risk. All nullable/defaulted so existing rows and the append path keep
-- working unchanged.
ALTER TABLE prediction_opportunities
  ADD COLUMN IF NOT EXISTS depth_sets          NUMERIC(28,12),
  ADD COLUMN IF NOT EXISTS depth_avg_price     NUMERIC(28,12),
  ADD COLUMN IF NOT EXISTS depth_net_edge_bps  NUMERIC(12,4),
  ADD COLUMN IF NOT EXISTS first_seen_at       TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS scans_seen          INTEGER NOT NULL DEFAULT 1;

-- The summary groups market-wide observations (bot_id IS NULL) into episodes
-- keyed by (market_id, strategy, first_seen_at); this supports that grouping.
CREATE INDEX IF NOT EXISTS prediction_opportunities_episode
  ON prediction_opportunities (market_id, strategy, first_seen_at)
  WHERE bot_id IS NULL;
