-- koios-pool-meta-fetcher audit log (populated externally by the Go daemon, NOT by db-sync).
-- One row per failed off-chain metadata fetch attempt.
-- See openspec/specs/pool-offchain-metadata-cache/spec.md for the contract.

CREATE TABLE IF NOT EXISTS grest.pool_offchain_fetch_error (
  id                  BIGSERIAL    PRIMARY KEY,
  pool_id             BIGINT       NOT NULL REFERENCES public.pool_hash(id) ON DELETE CASCADE,
  pmr_id              BIGINT       NOT NULL,
  meta_url            VARCHAR(256) NOT NULL,
  http_status_code    INT,
  error_class         VARCHAR(64)  NOT NULL,
  error_message       TEXT         NOT NULL,
  response_preview    BYTEA,
  attempted_at        TIMESTAMPTZ  NOT NULL DEFAULT now()
);

COMMENT ON TABLE  grest.pool_offchain_fetch_error IS 'Audit log of per-pool fetch failures; TTL-driven cleanup recommended';
COMMENT ON COLUMN grest.pool_offchain_fetch_error.pool_id        IS 'FK -> public.pool_hash(id); CASCADE removes audit rows when the pool is deregistered from db-sync';
COMMENT ON COLUMN grest.pool_offchain_fetch_error.pmr_id         IS 'public.pool_metadata_ref.id at fetch time (snapshot, intentionally no FK — audit history must survive db-sync pruning of the on-chain metadata ref)';
COMMENT ON COLUMN grest.pool_offchain_fetch_error.meta_url       IS 'Snapshot of the URL attempted at fetch time (intentionally not a FK; the chain URL may change later)';
COMMENT ON COLUMN grest.pool_offchain_fetch_error.error_class   IS 'Stable error category (timeout, ip_blocked, content_type, size, json, hash, etc)';
COMMENT ON COLUMN grest.pool_offchain_fetch_error.http_status_code IS 'HTTP status code if reached; NULL for connect/DNS/TLS errors';
COMMENT ON COLUMN grest.pool_offchain_fetch_error.response_preview IS 'First ~4KB of body; NULL for connect errors';

-- Indexes -----------------------------------------------------------------------

CREATE INDEX IF NOT EXISTS idx_pool_offchain_fetch_error_pool_id
  ON grest.pool_offchain_fetch_error (pool_id, attempted_at DESC);

CREATE INDEX IF NOT EXISTS idx_pool_offchain_fetch_error_attempted_at
  ON grest.pool_offchain_fetch_error (attempted_at DESC);

CREATE INDEX IF NOT EXISTS idx_pool_offchain_fetch_error_class
  ON grest.pool_offchain_fetch_error (error_class, attempted_at DESC);

-- Access control ---------------------------------------------------------------
-- (Role 'grest_owner' is created in db-scripts/basics.sql.)

ALTER TABLE grest.pool_offchain_fetch_error OWNER TO grest_owner;

GRANT SELECT ON grest.pool_offchain_fetch_error TO web_anon;

GRANT INSERT, UPDATE, DELETE ON grest.pool_offchain_fetch_error TO grest_owner;
GRANT USAGE   ON SEQUENCE grest.pool_offchain_fetch_error_id_seq TO grest_owner;
