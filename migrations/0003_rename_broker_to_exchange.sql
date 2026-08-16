-- One-time rename for databases initialized before the broker→exchange
-- terminology change. Idempotent on every startup because the runner
-- replays all migrations.

DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = current_schema()
      AND table_name = 'exchange_accounts'
      AND column_name = 'broker_type'
  ) THEN
    ALTER TABLE exchange_accounts RENAME COLUMN broker_type TO exchange_type;
  END IF;
END$$;

-- Rewrite arbitrage_profiles.exchanges JSONB: each item's nested
-- `symbols` array may have entries keyed on `broker_symbol`. Re-key to
-- `exchange_symbol`. Already-migrated rows have no `broker_symbol` to
-- rename and are left untouched.
UPDATE arbitrage_profiles
SET exchanges = (
  SELECT jsonb_agg(
    CASE
      WHEN jsonb_typeof(item->'symbols') = 'array' THEN
        jsonb_set(
          item,
          '{symbols}',
          (
            SELECT jsonb_agg(
              CASE
                WHEN sym ? 'broker_symbol' THEN
                  (sym - 'broker_symbol')
                    || jsonb_build_object('exchange_symbol', sym->'broker_symbol')
                ELSE sym
              END
            )
            FROM jsonb_array_elements(item->'symbols') AS sym
          )
        )
      ELSE item
    END
  )
  FROM jsonb_array_elements(exchanges) AS item
)
WHERE jsonb_typeof(exchanges) = 'array'
  AND exchanges::text LIKE '%"broker_symbol"%';
