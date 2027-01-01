CREATE OR REPLACE FUNCTION grest.block_tx_info(
  _block_hashes text [],
  _inputs boolean DEFAULT false,
  _metadata boolean DEFAULT false,
  _assets boolean DEFAULT false,
  _withdrawals boolean DEFAULT false,
  _certs boolean DEFAULT false,
  _scripts boolean DEFAULT false,
  _bytecode boolean DEFAULT false,
  _governance boolean DEFAULT false
)
RETURNS TABLE (
  tx_hash text,
  parent_tx_hash text,
  block_hash text,
  block_height word31type,
  epoch_no word31type,
  epoch_slot word31type,
  absolute_slot word63type,
  tx_timestamp integer,
  tx_block_index word31type,
  tx_size word31type,
  total_output numeric,
  fee numeric,
  treasury_donation numeric,
  deposit numeric,
  invalid_before text,
  invalid_after text,
  valid_contract boolean,
  sub_tx_hashes jsonb,
  collateral_inputs jsonb,
  collateral_output jsonb,
  reference_inputs jsonb,
  inputs jsonb,
  outputs jsonb,
  withdrawals jsonb,
  direct_deposits jsonb,
  account_balance_intervals jsonb,
  assets_minted jsonb,
  metadata jsonb,
  certificates jsonb,
  native_scripts jsonb,
  plutus_contracts jsonb,
  guards jsonb,
  required_guards jsonb,
  voting_procedures jsonb,
  proposal_procedures jsonb
)
LANGUAGE plpgsql
AS $$
BEGIN
  -- all tx ids
  RETURN QUERY
    SELECT *
    FROM grest.tx_info(
        (
          SELECT ARRAY_AGG(ENCODE(hash, 'hex'))
          FROM  tx
          WHERE tx.block_id = ANY(
            SELECT id
            FROM block
            WHERE hash = ANY(
              SELECT DISTINCT DECODE(hashes_hex, 'hex')
              FROM UNNEST(_block_hashes) AS hashes_hex
            )
          )
        ), _inputs, _metadata, _assets, _withdrawals, _certs, _scripts, _bytecode, _governance
      );
END;$$;

COMMENT ON FUNCTION grest.block_tx_info(text[], boolean, boolean, boolean, boolean, boolean, boolean, boolean, boolean) IS 'Get information about transactions for given block hashes.'; -- noqa: LT01

CREATE OR REPLACE FUNCTION grest.block_tx_info(
  _block_hash text,
  _inputs boolean DEFAULT false,
  _metadata boolean DEFAULT false,
  _assets boolean DEFAULT false,
  _withdrawals boolean DEFAULT false,
  _certs boolean DEFAULT false,
  _scripts boolean DEFAULT false,
  _bytecode boolean DEFAULT false,
  _governance boolean DEFAULT false
)
RETURNS TABLE (
  tx_hash text,
  parent_tx_hash text,
  block_hash text,
  block_height word31type,
  epoch_no word31type,
  epoch_slot word31type,
  absolute_slot word63type,
  tx_timestamp integer,
  tx_block_index word31type,
  tx_size word31type,
  total_output numeric,
  fee numeric,
  treasury_donation numeric,
  deposit numeric,
  invalid_before text,
  invalid_after text,
  valid_contract boolean,
  sub_tx_hashes jsonb,
  collateral_inputs jsonb,
  collateral_output jsonb,
  reference_inputs jsonb,
  inputs jsonb,
  outputs jsonb,
  withdrawals jsonb,
  direct_deposits jsonb,
  account_balance_intervals jsonb,
  assets_minted jsonb,
  metadata jsonb,
  certificates jsonb,
  native_scripts jsonb,
  plutus_contracts jsonb,
  guards jsonb,
  required_guards jsonb,
  voting_procedures jsonb,
  proposal_procedures jsonb
)
LANGUAGE sql STABLE
AS $$
  SELECT * FROM grest.block_tx_info(ARRAY[_block_hash], _inputs, _metadata, _assets, _withdrawals, _certs, _scripts, _bytecode, _governance);
$$;
