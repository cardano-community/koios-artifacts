CREATE OR REPLACE FUNCTION grest.address_assets(_addresses text [])
RETURNS TABLE (
  address varchar,
  policy_id text,
  asset_name text,
  fingerprint varchar,
  decimals integer,
  quantity numeric
)
LANGUAGE plpgsql
AS $$
BEGIN
  RETURN QUERY

    WITH _all_assets AS (
      SELECT
        a.address,
        ma.policy,
        ma.name,
        ma.fingerprint,
        COALESCE(aic.decimals, 0) AS decimals,
        SUM(mtx.quantity) AS quantity
      FROM ma_tx_out AS mtx
      INNER JOIN multi_asset AS ma ON ma.id = mtx.ident
      LEFT JOIN grest.asset_info_cache AS aic ON aic.asset_id = ma.id
      INNER JOIN tx_out AS txo ON txo.id = mtx.tx_out_id
      INNER JOIN address AS a ON a.id = txo.address_id
      WHERE a.address = ANY(_addresses)
        AND txo.consumed_by_tx_id IS NULL
      GROUP BY
        a.address, ma.policy, ma.name, ma.fingerprint, aic.decimals
    )

    SELECT
      aa.address,
      ENCODE(aa.policy, 'hex') AS policy_id,
      ENCODE(aa.name, 'hex') AS asset_name,
      aa.fingerprint AS fingerprint,
      aa.decimals AS decimals,
      aa.quantity::numeric AS quantity
    FROM _all_assets AS aa
    ORDER BY aa.address;
END;
$$;

COMMENT ON FUNCTION grest.address_assets(text[]) IS 'Get the list of all the assets (policy, name and quantity) for given addresses'; --noqa: LT01

CREATE OR REPLACE FUNCTION grest.address_assets(
  _address text
)
RETURNS TABLE (
  address varchar,
  policy_id text,
  asset_name text,
  fingerprint varchar,
  decimals integer,
  quantity numeric
)
LANGUAGE sql STABLE
AS $$
  SELECT * FROM grest.address_assets(ARRAY[_address]);
$$;
