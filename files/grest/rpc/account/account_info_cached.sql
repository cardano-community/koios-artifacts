CREATE OR REPLACE FUNCTION grest.account_info_cached(_stake_addresses text [])
RETURNS TABLE (
  stake_address varchar,
  status text,
  delegated_pool varchar,
  delegated_drep text,
  total_balance numeric,
  withdrawable_balance numeric,
  utxo numeric,
  rewards numeric,
  withdrawals numeric,
  rewards_available numeric,
  deposit numeric,
  direct_deposit numeric,
  reserves numeric,
  treasury numeric,
  proposal_refund numeric
)
LANGUAGE plpgsql
AS $$
DECLARE
  sa_id_list integer[] DEFAULT NULL;
BEGIN
  SELECT INTO sa_id_list
    array_agg(id)
  FROM
    stake_address
  WHERE
    stake_address.hash_raw = ANY(
      SELECT cardano.bech32_decode_data(n)
      FROM UNNEST(_stake_addresses) AS n
    );

  RETURN QUERY

    SELECT
      grest.cip5_hex_to_stake_addr(sa.hash_raw)::varchar,
      CASE  WHEN status_t.registered = TRUE THEN
        'registered'
      ELSE
        'not registered'
      END AS status,
      cardano.bech32_encode('pool', ph.hash_raw)::varchar AS delegated_pool,
      vote_t.delegated_drep,
      sdc.total_balance::numeric,
      sdc.withdrawable_balance::numeric,
      sdc.utxo::numeric,
      sdc.rewards::numeric,
      sdc.withdrawals::numeric,
      -- Deprecated: the same figure as withdrawable_balance, kept for one release
      sdc.withdrawable_balance::numeric AS rewards_available,
      COALESCE(status_t.deposit,0)::numeric AS deposit,
      COALESCE(dir_deposit.deposit, 0)::numeric AS direct_deposit,
      COALESCE(reserves_t.reserves, 0)::numeric AS reserves,
      COALESCE(treasury_t.treasury, 0)::numeric AS treasury,
      COALESCE(proposal_refund_t.proposal_refund, 0)::numeric AS proposal_refund
    FROM grest.stake_distribution_cache AS sdc
      INNER JOIN stake_address AS sa ON sa.id = sdc.stake_address_id
      INNER JOIN pool_hash AS ph ON sdc.pool_id = ph.id
      LEFT JOIN (
        SELECT
          sas.id,
          EXISTS (
            SELECT TRUE FROM stake_registration
            WHERE
              stake_registration.addr_id = sas.id
              AND NOT EXISTS (
                SELECT TRUE
                FROM stake_deregistration
                WHERE stake_deregistration.addr_id = stake_registration.addr_id
                  AND stake_deregistration.tx_id > stake_registration.tx_id
              )
          ) AS registered,
          (
            SELECT sr.deposit FROM stake_registration AS sr
            WHERE sr.addr_id = sas.id
              AND NOT EXISTS (
                SELECT TRUE
                FROM stake_deregistration AS sd
                WHERE
                  sd.addr_id = sr.addr_id
                  AND sd.tx_id > sr.tx_id
              )
          ) AS deposit
        FROM public.stake_address AS sas
        WHERE sas.id = ANY(sa_id_list)
        ) AS status_t ON sdc.stake_address_id = status_t.id
      LEFT JOIN (
        SELECT
          dv.addr_id,
          COALESCE(grest.cip129_hex_to_drep_id(dh.raw, dh.has_script), dh.view::text) AS delegated_drep
        FROM delegation_vote AS dv
          INNER JOIN drep_hash AS dh ON dh.id = dv.drep_hash_id
        WHERE dv.addr_id = ANY(sa_id_list)
          AND NOT EXISTS (
            SELECT TRUE
            FROM delegation_vote AS dv1
            WHERE dv1.addr_id = dv.addr_id
              AND dv1.id > dv.id
            LIMIT 1)
          AND NOT EXISTS (
            SELECT TRUE
            FROM stake_deregistration
            WHERE stake_deregistration.addr_id = dv.addr_id
              AND stake_deregistration.tx_id > dv.tx_id
            LIMIT 1)
          AND NOT EXISTS (
            SELECT TRUE
            FROM drep_registration
            WHERE drep_registration.drep_hash_id = dv.drep_hash_id
              AND drep_registration.tx_id > dv.tx_id
              AND drep_registration.deposit < 0
            LIMIT 1)
          AND NOT grest.is_drep_delegation_removed(dv.tx_id, dv.drep_hash_id, (SELECT grest.pv10_first_tx_id()))
      ) AS vote_t ON vote_t.addr_id = status_t.id
      LEFT JOIN (
        SELECT
          dd.addr_id,
          COALESCE(SUM(dd.amount), 0) AS deposit
        FROM direct_deposit AS dd
        WHERE dd.addr_id = ANY(sa_id_list)
        GROUP BY dd.addr_id
      ) AS dir_deposit ON dir_deposit.addr_id = status_t.id
      LEFT JOIN (
        SELECT
          r.addr_id,
          COALESCE(SUM(r.amount), 0) AS reserves
        FROM reward_rest AS r
        WHERE r.addr_id = ANY(sa_id_list)
          AND r.type = 'reserves'
          AND r.spendable_epoch <= (
            SELECT MAX(epoch_param.epoch_no)
            FROM public.epoch_param
          )
        GROUP BY
          r.addr_id
      ) AS reserves_t ON reserves_t.addr_id = status_t.id
      LEFT JOIN (
        SELECT
          t.addr_id,
          COALESCE(SUM(t.amount), 0) AS treasury
        FROM reward_rest AS t
        WHERE t.addr_id = ANY(sa_id_list)
          AND t.type = 'treasury'
          AND t.spendable_epoch <= (
            SELECT MAX(epoch_param.epoch_no)
            FROM public.epoch_param
          )
        GROUP BY
          t.addr_id
        ) AS treasury_t ON treasury_t.addr_id = status_t.id
      LEFT JOIN (
        SELECT
          pr.addr_id,
          COALESCE(SUM(pr.amount), 0) AS proposal_refund
        FROM reward_rest AS pr
        WHERE pr.addr_id = ANY(sa_id_list)
          AND pr.type = 'proposal_refund'
          AND pr.spendable_epoch <= (
            SELECT MAX(epoch_param.epoch_no)
            FROM public.epoch_param
          )
        GROUP BY
          pr.addr_id
        ) AS proposal_refund_t ON proposal_refund_t.addr_id = status_t.id
    WHERE sdc.stake_address_id = ANY(sa_id_list)

    UNION ALL

    SELECT
      z.stake_address,
      ai.status,
      ai.delegated_pool AS pool_id,
      ai.delegated_drep,
      ai.total_balance,
      ai.withdrawable_balance,
      ai.utxo,
      ai.rewards,
      ai.withdrawals,
      ai.rewards_available,
      ai.deposit,
      ai.direct_deposit,
      ai.reserves,
      ai.treasury,
      ai.proposal_refund
      FROM
        (
          SELECT
            grest.cip5_hex_to_stake_addr(sa.hash_raw)::varchar AS stake_address,
            sa.id AS addr_id
          FROM stake_address AS sa
          WHERE sa.id = ANY(sa_id_list)
           AND NOT EXISTS (SELECT null FROM grest.stake_distribution_cache AS sdc WHERE sdc.stake_address_id = sa.id)
        ) AS z
        , LATERAL grest.account_info(array[z.stake_address]) AS ai
    ;

END;
$$;

COMMENT ON FUNCTION grest.account_info_cached(text[]) IS 'Get the cached account information for given stake addresses'; -- noqa: LT01

CREATE OR REPLACE FUNCTION grest.account_info_cached(
  _stake_address text
)
RETURNS TABLE (
  stake_address varchar,
  status text,
  delegated_pool varchar,
  delegated_drep text,
  total_balance numeric,
  withdrawable_balance numeric,
  utxo numeric,
  rewards numeric,
  withdrawals numeric,
  rewards_available numeric,
  deposit numeric,
  direct_deposit numeric,
  reserves numeric,
  treasury numeric,
  proposal_refund numeric
)
LANGUAGE sql STABLE
AS $$
  SELECT * FROM grest.account_info_cached(ARRAY[_stake_address]);
$$;
