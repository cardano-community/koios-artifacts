-- 0001_create_schema.up.sql
-- Ensures the configured schema exists without requiring CREATE privilege on
-- the database when the schema already exists.
DO $pmf$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = '{schema}') THEN
    EXECUTE format('CREATE SCHEMA %I', '{schema}');
  END IF;
  IF EXISTS (
    SELECT 1
    FROM pg_namespace n
    WHERE n.nspname = '{schema}'
      AND pg_has_role(current_user, n.nspowner, 'MEMBER')
  ) THEN
    EXECUTE format('COMMENT ON SCHEMA %I IS %L', '{schema}', 'Schema for koios-pool-meta-fetcher objects; defaults to grest');
  END IF;
END
$pmf$;
