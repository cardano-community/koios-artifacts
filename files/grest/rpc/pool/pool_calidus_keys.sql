CREATE OR REPLACE FUNCTION grest.pool_calidus_keys()
RETURNS TABLE (
  pool_id_bech32 varchar,
  pool_status text,
  calidus_nonce numeric,
  calidus_pub_key text,
  calidus_id_bech32 text,
  tx_hash text,
  epoch_no word31type,
  block_height word31type,
  block_time integer,
  registered boolean,
  bytes text
)
LANGUAGE sql STABLE
AS $$
  SELECT DISTINCT ON (x.pool_id_bech32)
    x.pool_id_bech32,
    x.pool_status,
    x.calidus_nonce,
    x.calidus_key,
    cardano.bech32_encode('calidus', E'\\xa1' || cardano.blake2b_hash(DECODE(x.calidus_key, 'hex'), 28) ) AS calidus_id_bech32,
    x.tx_hash,
    x.epoch_no,
    x.block_height,
    x.block_time,
    x.calidus_key != '0000000000000000000000000000000000000000000000000000000000000000' AS registered,
    x.bytes
  FROM (
    SELECT
      cardano.bech32_encode('pool', r.pool_id) AS pool_id_bech32,
      r.calidus_nonce,
      ENCODE(r.calidus_key, 'hex') AS calidus_key,
      COALESCE(pic.pool_status,'unregistered') AS pool_status,
      ENCODE(tx.hash, 'hex') AS tx_hash,
      b.epoch_no AS epoch_no,
      b.block_no AS block_height,
      EXTRACT(EPOCH FROM b.time)::integer AS block_time,
      ENCODE(tm.bytes::bytea, 'hex') AS bytes,
      tx.id as tx_id
    FROM public.tx_metadata AS tm
      -- pool id, nonce and key come from the verified bytes (see grest.cip88_pool_key_registration), not from tm.json
      CROSS JOIN LATERAL grest.cip88_pool_key_registration(tm.id) AS r
      LEFT JOIN public.pool_hash AS ph ON ph.hash_raw = r.pool_id
      LEFT JOIN grest.pool_info_cache AS pic ON pic.pool_hash_id = ph.id
      INNER JOIN public.tx ON tm.tx_id = tx.id
      INNER JOIN public.block AS b ON tx.block_id = b.id
    WHERE tm.key = 867
  ) AS x
  ORDER BY x.pool_id_bech32, x.calidus_nonce DESC, x.tx_id ASC;
$$;

COMMENT ON FUNCTION grest.pool_calidus_keys IS 'List of valid calidus keys for all pools'; --noqa: LT01
