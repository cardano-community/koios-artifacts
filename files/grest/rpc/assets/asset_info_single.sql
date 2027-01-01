DROP FUNCTION IF EXISTS grest.asset_info(text, text);

CREATE OR REPLACE FUNCTION grest.asset_info(
  _asset_policy text,
  _asset_name text DEFAULT ''
)
RETURNS TABLE (
  policy_id text,
  asset_name text,
  asset_name_ascii text,
  fingerprint varchar,
  minting_tx_hash text,
  total_supply numeric,
  mint_cnt bigint,
  burn_cnt bigint,
  creation_time integer,
  minting_tx_metadata jsonb,
  token_registry_metadata jsonb,
  cip68_metadata jsonb
)
LANGUAGE sql STABLE
AS $$
  SELECT * FROM grest.asset_info(ARRAY[ARRAY[_asset_policy, _asset_name]]);
$$;
