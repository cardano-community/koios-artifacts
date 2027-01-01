CREATE OR REPLACE FUNCTION grest.address_utxos(_addresses text [], _extended boolean DEFAULT false)
RETURNS TABLE (
  tx_hash text,
  tx_index smallint,
  address text,
  value numeric,
  stake_address text,
  payment_cred text,
  epoch_no word31type,
  block_height word31type,
  block_time integer,
  datum_hash text,
  inline_datum jsonb,
  reference_script jsonb,
  asset_list jsonb,
  is_spent boolean
)
LANGUAGE plpgsql
AS $$
BEGIN
  -- Early exit for empty/null input
  IF _addresses IS NULL OR array_length(_addresses, 1) IS NULL THEN
    RETURN;
  END IF;

  -- Return empty result if extended is false (no assets needed)
  -- This avoids the expensive asset aggregation
  IF _extended = false THEN
    RETURN QUERY
      SELECT
        ENCODE(tx.hash, 'hex')::text AS tx_hash,
        tx_out.index::smallint,
        a.address::text,
        tx_out.value::numeric,
        sa.view::text AS stake_address,
        ENCODE(a.payment_cred, 'hex') AS payment_cred,
        b.epoch_no,
        b.block_no,
        EXTRACT(EPOCH FROM b.time)::integer AS block_time,
        ENCODE(tx_out.data_hash, 'hex') AS datum_hash,
        NULL::jsonb AS inline_datum,
        NULL::jsonb AS reference_script,
        NULL::jsonb AS asset_list,
        false AS is_spent
      FROM tx_out
      INNER JOIN address AS a ON a.id = tx_out.address_id
      INNER JOIN tx ON tx_out.tx_id = tx.id
      LEFT JOIN stake_address AS sa ON tx_out.stake_address_id = sa.id
      LEFT JOIN block AS b ON b.id = tx.block_id
      WHERE a.address = ANY(_addresses)
        AND tx_out.consumed_by_tx_id IS NULL;
    RETURN;
  END IF;

  -- Extended mode with assets - use CTE to pre-aggregate
  RETURN QUERY
    WITH _txo_assets AS (
      -- Pre-aggregate all assets for the requested addresses in one pass
      SELECT
        mto.tx_out_id,
        JSONB_AGG(
          CASE WHEN ma.policy IS NULL THEN NULL
          ELSE JSONB_BUILD_OBJECT(
            'policy_id', ENCODE(ma.policy, 'hex'),
            'asset_name', ENCODE(ma.name, 'hex'),
            'fingerprint', ma.fingerprint,
            'decimals', aic.decimals,
            'quantity', mto.quantity
          )
          END
        ) FILTER (WHERE ma.policy IS NOT NULL) AS assets_agg
      FROM ma_tx_out AS mto
      INNER JOIN multi_asset AS ma ON ma.id = mto.ident
      LEFT JOIN grest.asset_info_cache AS aic ON aic.asset_id = ma.id
      WHERE mto.tx_out_id IN (
        SELECT txo.id
        FROM tx_out AS txo
        INNER JOIN address AS a ON a.id = txo.address_id
        WHERE a.address = ANY(_addresses)
          AND txo.consumed_by_tx_id IS NULL
      )
      GROUP BY mto.tx_out_id
    )
    SELECT
      ENCODE(tx.hash, 'hex')::text AS tx_hash,
      tx_out.index::smallint,
      a.address::text,
      tx_out.value::numeric,
      sa.view::text AS stake_address,
      ENCODE(a.payment_cred, 'hex') AS payment_cred,
      b.epoch_no,
      b.block_no,
      EXTRACT(EPOCH FROM b.time)::integer AS block_time,
      ENCODE(tx_out.data_hash, 'hex') AS datum_hash,
      CASE WHEN tx_out.inline_datum_id IS NULL THEN NULL
        ELSE JSONB_BUILD_OBJECT(
          'bytes', ENCODE(datum.bytes, 'hex'),
          'value', datum.value
        )
      END AS inline_datum,
      CASE WHEN tx_out.reference_script_id IS NULL THEN NULL
        ELSE JSONB_BUILD_OBJECT(
          'hash', ENCODE(script.hash, 'hex'),
          'bytes', ENCODE(script.bytes, 'hex'),
          'value', script.json,
          'type', script.type::text,
          'size', script.serialised_size
        )
      END AS reference_script,
      COALESCE(ta.assets_agg, JSONB_BUILD_ARRAY()) AS asset_list,
      false AS is_spent
    FROM tx_out
    INNER JOIN address AS a ON a.id = tx_out.address_id
    INNER JOIN tx ON tx_out.tx_id = tx.id
    LEFT JOIN stake_address AS sa ON tx_out.stake_address_id = sa.id
    LEFT JOIN block AS b ON b.id = tx.block_id
    LEFT JOIN datum ON datum.id = tx_out.inline_datum_id
    LEFT JOIN script ON script.id = tx_out.reference_script_id
    LEFT JOIN _txo_assets AS ta ON ta.tx_out_id = tx_out.id
    WHERE a.address = ANY(_addresses)
      AND tx_out.consumed_by_tx_id IS NULL;
END;
$$;

COMMENT ON FUNCTION grest.address_utxos(text[], boolean) IS 'Get UTxO details for requested addresses'; -- noqa: LT01

CREATE OR REPLACE FUNCTION grest.address_utxos(
  _address text,
  _extended boolean DEFAULT false
)
RETURNS TABLE (
  tx_hash text,
  tx_index smallint,
  address text,
  value numeric,
  stake_address text,
  payment_cred text,
  epoch_no word31type,
  block_height word31type,
  block_time integer,
  datum_hash text,
  inline_datum jsonb,
  reference_script jsonb,
  asset_list jsonb,
  is_spent boolean
)
LANGUAGE sql STABLE
AS $$
  SELECT * FROM grest.address_utxos(ARRAY[_address], _extended);
$$;
