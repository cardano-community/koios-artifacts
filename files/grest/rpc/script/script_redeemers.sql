CREATE OR REPLACE FUNCTION grest.script_redeemers(_script_hash text)
RETURNS TABLE (
  tx_hash     text,
  tx_index    integer,
  unit_mem    bigint,
  unit_steps  bigint,
  fee         numeric,
  purpose     text,
  datum_hash  text,
  datum_value text
)
LANGUAGE sql STABLE
AS $$
  SELECT
    ENCODE(tx.hash, 'hex')       AS tx_hash,
    redeemer.index               AS tx_index,
    redeemer.unit_mem,
    redeemer.unit_steps,
    redeemer.fee                 AS fee,
    redeemer.purpose::text       AS purpose,
    ENCODE(rd.hash, 'hex')       AS datum_hash,
    rd.value                     AS datum_value
  FROM redeemer
  JOIN tx ON tx.id = redeemer.tx_id
  JOIN redeemer_data rd ON rd.id = redeemer.redeemer_data_id
  WHERE redeemer.script_hash = DECODE(_script_hash, 'hex')
  ORDER BY redeemer.id;
$$;

COMMENT ON FUNCTION grest.script_redeemers IS 'Get all redeemers for a given script hash.'; --noqa: LT01
