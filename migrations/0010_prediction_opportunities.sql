-- Polymarket prediction-market arbitrage opportunities discovered by the
-- background scanner (crate::prediction). These are system-discovered, public
-- market observations (not tied to a user's bot), so there's no user_id/
-- profile_id scope — the API surfaces the latest across all users.
--
-- Append-only, partitioned by month like `opportunities` / `trades`, with the
-- same BRIN-on-timestamp pattern.
CREATE TABLE IF NOT EXISTS prediction_opportunities (
  opportunity_id          BIGSERIAL,
  strategy                TEXT NOT NULL,          -- binary_underpriced | binary_overpriced | neg_risk_basket
  side                    TEXT NOT NULL,          -- buy | sell
  market_id               TEXT NOT NULL,          -- conditionId (binary) or neg-risk group id (basket)
  question                TEXT NOT NULL,
  neg_risk                BOOLEAN NOT NULL DEFAULT FALSE,
  legs                    JSONB NOT NULL,         -- [{token_id,label,side,price,size}, ...]
  cost_per_set            NUMERIC(28,12) NOT NULL,
  gross_edge_bps          NUMERIC(12,4) NOT NULL,
  net_edge_bps            NUMERIC(12,4) NOT NULL,
  sets                    NUMERIC(28,12) NOT NULL,
  notional_usd            NUMERIC(28,12) NOT NULL,
  est_profit_usd          NUMERIC(28,12) NOT NULL,
  detected_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
  recorded_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (opportunity_id, recorded_at)
) PARTITION BY RANGE (recorded_at);

CREATE INDEX IF NOT EXISTS prediction_opportunities_recorded_brin
  ON prediction_opportunities USING BRIN (recorded_at);
CREATE INDEX IF NOT EXISTS prediction_opportunities_time
  ON prediction_opportunities (recorded_at DESC);
CREATE INDEX IF NOT EXISTS prediction_opportunities_edge
  ON prediction_opportunities (net_edge_bps DESC, recorded_at DESC);
