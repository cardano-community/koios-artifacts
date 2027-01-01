CREATE OR REPLACE FUNCTION grest.treasury_withdrawals()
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
  WITH _mir AS (
    SELECT
      b.epoch_no,
      b.epoch_slot_no AS epoch_slot,
      ENCODE(tx.hash, 'hex') AS tx_hash,
      ENCODE(b.hash, 'hex') AS block_hash,
      b.block_no AS block_height,
      t.amount::numeric AS amount,
      grest.cip5_hex_to_stake_addr(sa.hash_raw) AS stake_address,
      ir.earned_epoch::bigint AS earned_epoch,
      ir.spendable_epoch::bigint AS spendable_epoch,
      b.block_no::bigint AS sort_block,
      tx.id AS sort_tx,
      t.cert_index::integer AS sort_cert,
      t.id AS sort_id
    FROM public.treasury AS t
      LEFT JOIN public.tx ON t.tx_id = tx.id
      INNER JOIN public.block AS b ON tx.block_id = b.id
      LEFT JOIN public.stake_address AS sa ON sa.id = t.addr_id
      LEFT JOIN public.reward_rest AS ir ON ir.addr_id = t.addr_id AND ir.earned_epoch = b.epoch_no AND ir.type = 'treasury'
  ),
  _gov AS (
    SELECT
      gap.enacted_epoch::word31type AS epoch_no,
      NULL::word31type AS epoch_slot,
      NULL::text AS tx_hash,
      NULL::text AS block_hash,
      NULL::word31type AS block_height,
      tw.amount::numeric AS amount,
      grest.cip5_hex_to_stake_addr(sa.hash_raw) AS stake_address,
      NULL::bigint AS earned_epoch,
      NULL::bigint AS spendable_epoch,
      NULL::bigint AS sort_block,
      NULL::bigint AS sort_tx,
      NULL::integer AS sort_cert,
      tw.id AS sort_id
    FROM public.gov_action_proposal AS gap
      INNER JOIN public.treasury_withdrawal AS tw ON tw.gov_action_proposal_id = gap.id
      INNER JOIN public.stake_address AS sa ON sa.id = tw.stake_address_id
    WHERE gap.type = 'TreasuryWithdrawals'
      AND gap.enacted_epoch IS NOT NULL
  )
  SELECT
    epoch_no,
    epoch_slot,
    tx_hash,
    block_hash,
    block_height,
    amount,
    stake_address,
    earned_epoch,
    spendable_epoch
  FROM (
    SELECT * FROM _mir
    UNION ALL
    SELECT * FROM _gov
  ) AS withdrawals
  ORDER BY epoch_no DESC, sort_block DESC NULLS LAST, sort_tx DESC NULLS LAST, sort_cert ASC NULLS LAST, sort_id ASC;
$$;

COMMENT ON FUNCTION grest.treasury_withdrawals IS 'A list of withdrawals made from treasury, including enacted governance treasury withdrawals'; --noqa: LT01
