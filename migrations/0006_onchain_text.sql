-- The `exchange_accounts.onchain` column holds a venue's on-chain config, but
-- the wallet private key inside it is encrypted at rest (encrypt_api_key) — the
-- whole config is serialized to JSON and then encrypted, producing an opaque
-- ciphertext string that is NOT valid JSON. Storing that in a JSONB column
-- fails the `::jsonb` cast on insert, so on-chain accounts could never be
-- saved. Switch the column to TEXT so the encrypted blob round-trips.
--
-- Idempotent: altering an already-TEXT column to TEXT is a no-op cast.
ALTER TABLE exchange_accounts
  ALTER COLUMN onchain TYPE TEXT USING onchain::text;
