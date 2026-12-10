CREATE OR REPLACE FUNCTION grest.asset_txs(
  _asset_policy text,
  _asset_name text DEFAULT '',
  _after_block_height integer DEFAULT 0,
  _history boolean DEFAULT FALSE
)
RETURNS TABLE (
  tx_hash text,
  epoch_no word31type,
  block_height word31type,
  block_time integer
)
LANGUAGE plpgsql
AS $$
DECLARE
  _asset_policy_decoded bytea;
  _asset_name_decoded bytea;
  _asset_id int;
BEGIN
  SELECT DECODE(_asset_policy, 'hex') INTO _asset_policy_decoded;
  SELECT DECODE(
    CASE
      WHEN _asset_name IS NULL THEN ''
      ELSE _asset_name
    END,
    'hex'
  ) INTO _asset_name_decoded;
  SELECT id INTO _asset_id
  FROM multi_asset AS ma
  WHERE ma.policy = _asset_policy_decoded AND ma.name = _asset_name_decoded;

  RETURN QUERY
    SELECT
      ENCODE(tx.hash, 'hex') AS tx_hash,
      b.epoch_no,
      b.block_no AS block_height,
      EXTRACT(EPOCH FROM b.time)::integer AS block_time
    FROM (
      SELECT txo.tx_id
      FROM ma_tx_out AS mto
      INNER JOIN tx_out AS txo ON txo.id = mto.tx_out_id
      WHERE mto.ident = _asset_id
        AND (_history = TRUE OR txo.consumed_by_tx_id IS NULL)
      UNION
      SELECT mtm.tx_id
      FROM ma_tx_mint AS mtm
      WHERE mtm.ident = _asset_id
    ) AS asset_txs
    INNER JOIN tx ON tx.id = asset_txs.tx_id
    INNER JOIN block AS b ON b.id = tx.block_id
    WHERE b.block_no >= _after_block_height
    ORDER BY b.block_no DESC, tx.id DESC;
END;
$$;

COMMENT ON FUNCTION grest.asset_txs IS 'Get the list of all asset transaction hashes (newest first)'; -- noqa: LT01
