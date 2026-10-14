-- Persist an in-progress carry unwind. A position whose exit has triggered but
-- whose legs are not yet confirmed flat is stored as status 'unwinding' with
-- the base quantity still held on each leg, so a restart resumes the unwind
-- with only the residual instead of treating it as open (or closed) and
-- re-sending the full size. NULL residuals (pre-upgrade rows) read as the full
-- position quantity.
ALTER TABLE carry_positions
    ADD COLUMN IF NOT EXISTS spot_remaining NUMERIC;

ALTER TABLE carry_positions
    ADD COLUMN IF NOT EXISTS perp_remaining NUMERIC;

CREATE INDEX IF NOT EXISTS idx_carry_positions_live
    ON carry_positions (user_id, profile_id, status)
    WHERE status IN ('open', 'unwinding');
