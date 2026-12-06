-- Returns the pool id, nonce and calidus key of a CIP-0088 pool key registration, or no row when pg_cardano does not verify it.
--
-- The values are read from the bytes that were verified, not from tx_metadata.json: the JSON is a lossy copy of the
-- metadata (map keys lose their type), so it is not guaranteed to say what was signed.
-- cardano.cbor_decode_jsonb_ext keeps the type of every key, and only untagged integer keys are followed here.
--
-- The argument is the id of the tx_metadata row; the function reads the bytes of that row itself.
-- Use with pg_cardano 1.2.3 or later: 1.2.2 and 1.2.3 tighten the check of the registration.
CREATE OR REPLACE FUNCTION grest.cip88_pool_key_registration(_tx_metadata_id bigint)
RETURNS TABLE (
  pool_id bytea,
  calidus_nonce numeric,
  calidus_key bytea
)
LANGUAGE plpgsql STABLE
ROWS 1
AS $$
DECLARE
  _field CONSTANT jsonpath := '$.value[*] ? (@.key.type == "int" && @.key.value == $label && !exists(@.key.tag)).val';
  _bytes bytea;
  _payload jsonb;
  _scope jsonb;
  _nonce jsonb;
  _key jsonb;
BEGIN
  SELECT tm.bytes INTO _bytes
  FROM public.tx_metadata AS tm
  WHERE tm.id = _tx_metadata_id
    AND tm.key = 867;

  IF _bytes IS NULL OR cardano.tools_verify_cip88_pool_key_registration(_bytes) IS NOT TRUE THEN
    RETURN;
  END IF;

  _payload := JSONB_PATH_QUERY_FIRST(
    JSONB_PATH_QUERY_FIRST(cardano.cbor_decode_jsonb_ext(_bytes), _field, '{"label": "867"}'),
    _field,
    '{"label": "1"}'
  );
  _scope := JSONB_PATH_QUERY_FIRST(_payload, _field, '{"label": "1"}');
  _nonce := JSONB_PATH_QUERY_FIRST(_payload, _field, '{"label": "4"}');
  _key := JSONB_PATH_QUERY_FIRST(_payload, _field, '{"label": "7"}');

  IF (_scope ->> 'type') = 'array' AND (_scope -> 'value' -> 1 ->> 'type') = 'bytes'
    AND (_nonce ->> 'type') = 'int' AND (_key ->> 'type') = 'bytes' THEN
    pool_id := DECODE(_scope -> 'value' -> 1 ->> 'value', 'hex');
    calidus_nonce := (_nonce ->> 'value')::numeric;
    calidus_key := DECODE(_key ->> 'value', 'hex');
    IF OCTET_LENGTH(pool_id) = 28 AND OCTET_LENGTH(calidus_key) = 32 AND calidus_nonce BETWEEN 0 AND 18446744073709551615 THEN
      RETURN NEXT;
    END IF;
  END IF;
EXCEPTION WHEN OTHERS THEN
  -- A registration that cannot be read is not served; it must never make the caller fail
  RETURN;
END;
$$;

COMMENT ON FUNCTION grest.cip88_pool_key_registration IS 'Verified pool id, nonce and calidus key of a CIP-0088 pool key registration, read from the bytes of the given tx_metadata row'; -- noqa: LT01
