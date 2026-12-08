-- An output in the form cardano.tx_output() returns it, read from db-sync's tables.
-- For outputs of transactions db-sync has no bytes of: the entries of the genesis block.

CREATE OR REPLACE FUNCTION grest.tx_output_from_tables(_tx_id bigint, _index integer, _include_bytes boolean DEFAULT FALSE)
RETURNS jsonb
LANGUAGE sql STABLE
AS $$
  SELECT
    JSONB_BUILD_OBJECT(
      'index', tx_out.index,
      'address', a.address,
      'value', tx_out.value::text
    )
    || CASE WHEN a.payment_cred IS NULL THEN '{}'::jsonb
      ELSE JSONB_BUILD_OBJECT('payment_credential', JSONB_BUILD_OBJECT('hash', ENCODE(a.payment_cred, 'hex')))
    END
    || CASE WHEN sa.id IS NULL THEN '{}'::jsonb
      ELSE JSONB_BUILD_OBJECT('stake_address', grest.cip5_hex_to_stake_addr(sa.hash_raw))
    END
    || CASE WHEN tx_out.data_hash IS NULL THEN '{}'::jsonb
      ELSE JSONB_BUILD_OBJECT('datum_hash', ENCODE(tx_out.data_hash, 'hex'))
    END
    || COALESCE((
      SELECT JSONB_BUILD_OBJECT('assets', JSONB_AGG(JSONB_BUILD_OBJECT(
        'policy_id', ENCODE(ma.policy, 'hex'),
        'asset_name', ENCODE(ma.name, 'hex'),
        'fingerprint', ma.fingerprint,
        'quantity', mto.quantity::text
      )))
      FROM ma_tx_out AS mto
        INNER JOIN multi_asset AS ma ON ma.id = mto.ident
      WHERE mto.tx_out_id = tx_out.id
      HAVING COUNT(1) > 0
    ), '{}'::jsonb)
    || CASE WHEN datum.id IS NULL THEN '{}'::jsonb
      ELSE JSONB_BUILD_OBJECT('inline_datum', JSONB_BUILD_OBJECT(
        'hash', ENCODE(datum.hash, 'hex'),
        'bytes', CASE WHEN _include_bytes THEN ENCODE(datum.bytes, 'hex') END,
        'value', datum.value
      ))
    END
    || CASE WHEN script.id IS NULL THEN '{}'::jsonb
      ELSE JSONB_BUILD_OBJECT('reference_script', JSONB_BUILD_OBJECT(
        'hash', ENCODE(script.hash, 'hex'),
        'type', CASE WHEN script.type IN ('timelock', 'multisig') THEN 'native' ELSE 'plutus_v' || SUBSTRING(script.type::text FROM 8) END,
        'bytes', CASE WHEN _include_bytes THEN ENCODE(script.bytes, 'hex') END,
        'size', script.serialised_size,
        'json', script.json
      ))
    END
  FROM tx_out
    INNER JOIN address AS a ON a.id = tx_out.address_id
    LEFT JOIN stake_address AS sa ON sa.id = tx_out.stake_address_id
    LEFT JOIN datum ON datum.id = tx_out.inline_datum_id
    LEFT JOIN script ON script.id = tx_out.reference_script_id
  WHERE tx_out.tx_id = _tx_id
    AND tx_out.index = _index;
$$;

COMMENT ON FUNCTION grest.tx_output_from_tables IS 'Returns an output from db-sync tables in the form cardano.tx_output() gives it, for transactions without stored bytes'; -- noqa: LT01
