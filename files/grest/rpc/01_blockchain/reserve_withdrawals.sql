CREATE OR REPLACE FUNCTION grest.reserve_withdrawals()
RETURNS TABLE (
  epoch_no word31type,
  epoch_slot word31type,
  tx_hash text,
  block_hash text,
  block_height word31type,
  amount numeric,
  stake_address text,
  earned_epoch bigint,
  spendable_epoch bigint
)
LANGUAGE sql STABLE
AS $$
  SELECT
    b.epoch_no,
    b.epoch_slot_no,
    ENCODE(tx.hash,'hex'),
    ENCODE(b.hash,'hex'),
    b.block_no,
    r.amount::numeric,
    grest.cip5_hex_to_stake_addr(sa.hash_raw) AS stake_address,
    earned_epoch,
    spendable_epoch
  FROM reserve AS r
    LEFT JOIN tx ON r.tx_id = tx.id
    INNER JOIN block AS b ON tx.block_id = b.id
    LEFT JOIN stake_address AS sa ON sa.id = r.addr_id
    LEFT JOIN reward_rest AS ir ON ir.addr_id = r.addr_id AND ir.earned_epoch = b.epoch_no AND ir.type = 'reserves'
  ORDER BY b.block_no DESC, tx.id DESC, r.cert_index ASC, r.id ASC
  ;
$$;

COMMENT ON FUNCTION grest.reserve_withdrawals IS 'A list of withdrawals made from reserves (MIRs)'; --noqa: LT01
