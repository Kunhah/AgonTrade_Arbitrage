-- Per-user Polymarket non-custodial delegations (custody model D3).
--
-- When a user completes the "approve once" flow, they authorise the platform's
-- session-signer key to place CLOB orders that settle against THEIR deposit
-- wallet — without the platform ever holding the user's key or being able to
-- withdraw. This table records that grant so the per-user bot runner can resolve
-- a live config for the user (`live_config_for`). No secret material is stored:
-- the deposit wallet and session-signer address are public; the authorisation
-- itself lives on-chain in the deposit wallet, revocable by the user there.
--
-- A row's presence does NOT by itself arm live trading — the bot must also be
-- non-paper, POLYMARKET_LIVE_ENABLED must be set, and (because the ERC-7739
-- signing path is not yet byte-verified) POLYMARKET_DELEGATION_VERIFIED must be
-- set. Revoking is a soft flag here plus the on-chain revocation the user does.
CREATE TABLE IF NOT EXISTS polymarket_delegations (
  user_id           TEXT PRIMARY KEY,
  -- The user's Polymarket deposit wallet (funder). Orders settle against this.
  deposit_wallet    TEXT NOT NULL,
  -- The platform session-signer address the user authorised (informational;
  -- the actual signing key is the operator key held server-side).
  session_signer    TEXT NOT NULL,
  -- CLOB signature type (3 = POLY_1271 deposit wallet).
  signature_type    SMALLINT NOT NULL DEFAULT 3,
  -- Soft revocation. The authoritative revocation is on-chain; this stops the
  -- runner from trying to trade for a user who has revoked.
  revoked           BOOLEAN NOT NULL DEFAULT FALSE,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS polymarket_delegations_active
  ON polymarket_delegations (user_id) WHERE revoked = FALSE;
