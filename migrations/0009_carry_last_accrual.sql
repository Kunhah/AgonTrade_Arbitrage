-- Persist the funding-accrual watermark so restart recovery resumes accrual
-- from where it left off instead of resetting to "now" (which silently dropped
-- all funding that accrued while the service was down). Defaults to opened_at
-- for any pre-existing rows so their first post-upgrade accrual is bounded.
ALTER TABLE carry_positions
    ADD COLUMN IF NOT EXISTS last_accrual_at TIMESTAMPTZ;

UPDATE carry_positions
    SET last_accrual_at = opened_at
    WHERE last_accrual_at IS NULL;
