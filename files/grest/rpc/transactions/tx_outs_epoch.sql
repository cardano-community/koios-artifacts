CREATE OR REPLACE FUNCTION grest.tx_outs_epoch(_epoch_no numeric)
RETURNS TABLE (
  tx_hash text,
  tx_index smallint,
  address text,
  stake_address text,
  payment_cred text,
  epoch_no word31type,
  block_height word31type,
  block_time integer,
  value numeric,
  datum_hash text,
  is_spent boolean
)
LANGUAGE sql STABLE
AS $$
  WITH _epoch_blocks AS (
    SELECT b.id, b.epoch_no, b.block_no, b.time
    FROM public.block AS b
    WHERE b.epoch_no = _epoch_no::word31type
  )
  SELECT
    ENCODE(tx.hash, 'hex')::text AS tx_hash,
    txo.index::smallint AS tx_index,
    a.address::text,
    sa.view::text AS stake_address,
    ENCODE(a.payment_cred, 'hex') AS payment_cred,
    b.epoch_no,
    b.block_no AS block_height,
    EXTRACT(EPOCH FROM b.time)::integer AS block_time,
    txo.value::numeric,
    ENCODE(txo.data_hash, 'hex') AS datum_hash,
    txo.consumed_by_tx_id IS NOT NULL AS is_spent
  FROM _epoch_blocks AS b
    INNER JOIN public.tx AS tx ON tx.block_id = b.id
    INNER JOIN public.tx_out AS txo ON txo.tx_id = tx.id
    INNER JOIN public.address AS a ON a.id = txo.address_id
    LEFT JOIN public.stake_address AS sa ON sa.id = txo.stake_address_id
  ORDER BY b.block_no, tx.id, txo.index;
$$;

COMMENT ON FUNCTION grest.tx_outs_epoch IS 'Get a list of transaction outputs with basic details for requested epoch'; -- noqa: LT01
