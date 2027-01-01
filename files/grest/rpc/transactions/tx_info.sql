-- What a transaction states is read from its stored bytes (tx_cbor) with pg_cardano's transaction decoder:
-- outputs, inputs, assets, withdrawals, metadata, certificates, votes and the native scripts it carries.
-- db-sync's tables give the rest: where the transaction is on the chain, and what only the chain or Koios knows
-- (asset decimals, the epoch a pool registration takes effect, deposits, what a pointer address points to,
-- which script a redeemer ran, proposal details).
-- The Dijkstra lists (direct deposits, account balance intervals, guards and required guards) are db-sync's rows
-- too: no chain has Dijkstra transactions yet to check a reading of them from the bytes against.

CREATE OR REPLACE FUNCTION grest.tx_info(
  _tx_hashes text [],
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
-- One plan for every call. Left to choose, PostgreSQL makes a new plan for the hashes of each call, because that
-- plan looks cheaper to it than the general one, and for a call of one or a few transactions the planning takes
-- longer than running the plan.
SET plan_cache_mode = force_generic_plan
AS $$
DECLARE
  _tx_hashes_bytea      bytea[];
  _tx_id_list           bigint[];
  -- bytes of datums and scripts are only returned when both flags ask for them
  _with_bytes           boolean := (_bytecode IS TRUE AND _scripts IS TRUE);
  -- first byte (hex) of a stake address on this network, for a key and for a script credential
  _key_header           text;
  _script_header        text;
  _without_bytes        text;
BEGIN
  -- convert input _tx_hashes array into bytea array
  SELECT INTO _tx_hashes_bytea ARRAY_AGG(hashes_bytea)
  FROM (
    SELECT DECODE(hashes_hex, 'hex') AS hashes_bytea
    FROM UNNEST(_tx_hashes) AS hashes_hex
  ) AS tmp;
  -- all tx ids
  SELECT INTO _tx_id_list ARRAY_AGG(id)
  FROM (
    SELECT id
    FROM  tx
    WHERE tx.hash = ANY(_tx_hashes_bytea)
  ) AS tmp;

  -- A certificate names a credential without a network; db-sync adds the network it runs on.
  SELECT INTO _key_header, _script_header
    'e' || net.id,
    'f' || net.id
  FROM (
    SELECT CASE WHEN g.networkid = 'Mainnet' THEN '1' ELSE '0' END AS id
    FROM grest.genesis AS g
    LIMIT 1
  ) AS net;
  IF _key_header IS NULL THEN
    RAISE EXCEPTION 'grest.genesis is empty: the network of this instance is not known';
  END IF;

  -- Only the entries of the genesis block have no bytes. Anything else without them cannot be answered.
  SELECT INTO _without_bytes ENCODE(tx.hash, 'hex')
  FROM tx
    INNER JOIN block AS b ON b.id = tx.block_id
  WHERE tx.id = ANY(_tx_id_list)
    AND b.block_no IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM tx_cbor AS tc WHERE tc.tx_id = tx.id)
  LIMIT 1;
  IF _without_bytes IS NOT NULL THEN
    RAISE EXCEPTION 'Transaction % has no stored bytes: tx_info needs tx_cbor enabled in db-sync for the whole chain', _without_bytes;
  END IF;

  RETURN QUERY (
    WITH
      -- limit by last known block, also join with block only once
      _all_tx AS MATERIALIZED (
        SELECT
          tx.id,
          ENCODE(tx.hash, 'hex') AS tx_hash_hex,
          parent_tx.hash        AS parent_tx_hash,
          b.hash                AS block_hash,
          b.block_no            AS block_height,
          b.epoch_no            AS epoch_no,
          b.epoch_slot_no       AS epoch_slot,
          b.slot_no             AS absolute_slot,
          b.time                AS tx_timestamp,
          tx.block_index        AS tx_block_index,
          tx.size               AS tx_size,
          tx.out_sum            AS total_output,
          tx.fee,
          tx.treasury_donation,
          tx.deposit,
          tx.invalid_before,
          tx.invalid_hereafter  AS invalid_after,
          tx.valid_contract,
          -- A transaction that failed phase-2 validation only spent its collateral inputs and created its
          -- collateral return. That is all db-sync records of it, so it is all that is shown of it.
          tx.valid_contract     AS applies,
          cardano.tx_decode(tc.bytes, _with_bytes) AS decoded
        FROM tx
          INNER JOIN block AS b ON tx.block_id = b.id
          LEFT JOIN tx_cbor AS tc ON tc.tx_id = tx.id
          -- Dijkstra sub-transactions (CIP-118) point at the top-level transaction that carries them
          LEFT JOIN tx AS parent_tx ON parent_tx.id = tx.parent_tx_id
        WHERE tx.id = ANY(_tx_id_list)
      ),

      -- Every output that is shown, in the decoder's form, with the transaction and place it is shown in.
      _all_utxos AS (
        -- outputs
        SELECT
          atx.id                          AS tx_id,
          'outputs'                       AS kind,
          o.pos,
          atx.id                          AS src_tx_id,
          atx.tx_hash_hex                 AS src_tx_hash,
          (o.j ->> 'index')::integer      AS src_index,
          o.j                             AS utxo
        FROM _all_tx AS atx
          CROSS JOIN LATERAL JSONB_ARRAY_ELEMENTS(
            CASE
              WHEN atx.applies THEN atx.decoded -> 'outputs'
              WHEN atx.decoded ? 'collateral_return' THEN JSONB_BUILD_ARRAY(atx.decoded -> 'collateral_return')
            END
          ) WITH ORDINALITY AS o (j, pos)
        --
        UNION ALL
        -- outputs of a transaction without bytes
        SELECT
          atx.id,
          'outputs',
          tx_out.index,
          atx.id,
          atx.tx_hash_hex,
          tx_out.index,
          grest.tx_output_from_tables(atx.id, tx_out.index, _with_bytes)
        FROM _all_tx AS atx
          INNER JOIN tx_out ON tx_out.tx_id = atx.id
        WHERE atx.decoded IS NULL
        --
        UNION ALL
        -- collateral output: what a valid transaction would have got back had it failed
        SELECT
          atx.id,
          'collateral_output',
          1,
          atx.id,
          atx.tx_hash_hex,
          (atx.decoded -> 'collateral_return' ->> 'index')::integer,
          atx.decoded -> 'collateral_return'
        FROM _all_tx AS atx
        WHERE atx.applies
          AND atx.decoded ? 'collateral_return'
        --
        UNION ALL
        -- inputs, collateral inputs and reference inputs: each is an output of an earlier transaction
        SELECT
          atx.id,
          l.kind,
          i.pos,
          ptx.id,
          i.j ->> 'tx_hash',
          (i.j ->> 'index')::integer,
          COALESCE(
            cardano.tx_output(ptc.bytes, (i.j ->> 'index')::integer, _with_bytes),
            grest.tx_output_from_tables(ptx.id, (i.j ->> 'index')::integer, _with_bytes)
          )
        FROM _all_tx AS atx
          CROSS JOIN LATERAL (
            VALUES
            ('inputs', CASE WHEN atx.applies THEN atx.decoded -> 'inputs' ELSE atx.decoded -> 'collateral_inputs' END),
            ('collateral_inputs', CASE WHEN atx.applies THEN atx.decoded -> 'collateral_inputs' END),
            ('reference_inputs', CASE WHEN atx.applies THEN atx.decoded -> 'reference_inputs' END)
          ) AS l (kind, list)
          CROSS JOIN LATERAL JSONB_ARRAY_ELEMENTS(l.list) WITH ORDINALITY AS i (j, pos)
          INNER JOIN tx AS ptx ON ptx.hash = DECODE(i.j ->> 'tx_hash', 'hex')
          LEFT JOIN tx_cbor AS ptc ON ptc.tx_id = ptx.id
        WHERE _inputs IS TRUE
      ),

      _all_utxos_shaped AS MATERIALIZED (
        SELECT
          au.tx_id,
          au.kind,
          au.pos,
          JSONB_BUILD_OBJECT(
            'payment_addr', JSONB_BUILD_OBJECT(
              'bech32', au.utxo ->> 'address',
              'cred', au.utxo -> 'payment_credential' ->> 'hash'
            ),
            'stake_addr', CASE
              -- a pointer address names a registration on the chain, which db-sync has looked up
              WHEN au.utxo ? 'stake_pointer' AND au.kind = 'collateral_output' THEN (
                SELECT grest.cip5_hex_to_stake_addr(sa.hash_raw)
                FROM collateral_tx_out AS cto
                  INNER JOIN stake_address AS sa ON sa.id = cto.stake_address_id
                WHERE cto.tx_id = au.src_tx_id
                  AND cto.index = au.src_index
              )
              WHEN au.utxo ? 'stake_pointer' THEN (
                SELECT grest.cip5_hex_to_stake_addr(sa.hash_raw)
                FROM tx_out AS pto
                  INNER JOIN stake_address AS sa ON sa.id = pto.stake_address_id
                WHERE pto.tx_id = au.src_tx_id
                  AND pto.index = au.src_index
              )
              ELSE au.utxo ->> 'stake_address'
            END,
            'tx_hash', au.src_tx_hash,
            'tx_index', au.src_index,
            'value', (au.utxo ->> 'value')::numeric,
            'datum_hash', au.utxo ->> 'datum_hash',
            'inline_datum', CASE WHEN au.utxo ? 'inline_datum' THEN
              JSONB_BUILD_OBJECT(
                'bytes', CASE WHEN _with_bytes THEN au.utxo -> 'inline_datum' ->> 'bytes' END,
                'value', CASE WHEN _scripts IS TRUE THEN au.utxo -> 'inline_datum' -> 'value' END
              )
            END,
            'reference_script', CASE WHEN au.utxo ? 'reference_script' THEN
              JSONB_BUILD_OBJECT(
                'hash', CASE WHEN _scripts IS TRUE THEN au.utxo -> 'reference_script' ->> 'hash' END,
                -- db-sync keeps no bytes of a native script
                'bytes', CASE WHEN _with_bytes AND au.utxo -> 'reference_script' ->> 'type' != 'native' THEN au.utxo -> 'reference_script' ->> 'bytes' END,
                'value', CASE WHEN _scripts IS TRUE THEN au.utxo -> 'reference_script' -> 'json' END,
                'type', CASE
                  WHEN _scripts IS NOT TRUE THEN NULL
                  WHEN au.utxo -> 'reference_script' ->> 'type' = 'native' THEN 'timelock'
                  ELSE 'plutusV' || SUBSTRING(au.utxo -> 'reference_script' ->> 'type' FROM 9)
                END,
                'size', CASE WHEN _scripts IS TRUE THEN au.utxo -> 'reference_script' -> 'size' END
              )
            END,
            'asset_list', CASE
              WHEN _assets IS TRUE THEN COALESCE((
                SELECT
                  JSONB_AGG(
                    JSONB_BUILD_OBJECT(
                      'policy_id', a.j ->> 'policy_id',
                      'asset_name', a.j ->> 'asset_name',
                      'fingerprint', a.j ->> 'fingerprint',
                      'decimals', aic.decimals,
                      'quantity', (a.j ->> 'quantity')::numeric
                    )
                    ORDER BY a.pos
                  )
                FROM JSONB_ARRAY_ELEMENTS(au.utxo -> 'assets') WITH ORDINALITY AS a (j, pos)
                  LEFT JOIN multi_asset AS ma ON ma.policy = DECODE(a.j ->> 'policy_id', 'hex') AND ma.name = DECODE(a.j ->> 'asset_name', 'hex')
                  LEFT JOIN grest.asset_info_cache AS aic ON aic.asset_id = ma.id
              ), JSONB_BUILD_ARRAY())
              ELSE JSONB_BUILD_ARRAY()
            END
          ) AS data
        FROM _all_utxos AS au
      ),

      _all_utxo_lists AS (
        SELECT
          aus.tx_id,
          JSONB_AGG(aus.data ORDER BY aus.pos) FILTER (WHERE aus.kind = 'collateral_inputs') AS collateral_inputs,
          (ARRAY_AGG(aus.data) FILTER (WHERE aus.kind = 'collateral_output'))[1] AS collateral_output,
          JSONB_AGG(aus.data ORDER BY aus.pos) FILTER (WHERE aus.kind = 'reference_inputs') AS reference_inputs,
          JSONB_AGG(aus.data ORDER BY aus.pos) FILTER (WHERE aus.kind = 'inputs') AS inputs,
          JSONB_AGG(aus.data ORDER BY aus.pos) FILTER (WHERE aus.kind = 'outputs') AS outputs
        FROM _all_utxos_shaped AS aus
        GROUP BY aus.tx_id
      ),

      -- Dijkstra (CIP-159): lovelace paid straight into an account, with no output
      _all_direct_deposits AS (
        SELECT
          dd.tx_id,
          JSONB_AGG(
            JSONB_BUILD_OBJECT(
              'amount', dd.amount,
              'stake_addr', grest.cip5_hex_to_stake_addr(sa.hash_raw)
            )
            ORDER BY dd.id
          ) AS list
        FROM direct_deposit AS dd
          INNER JOIN stake_address AS sa ON dd.addr_id = sa.id
        WHERE _withdrawals IS TRUE
          AND dd.tx_id = ANY(_tx_id_list)
        GROUP BY dd.tx_id
      ),

      -- Dijkstra (CIP-159): balance ranges an account had to be in for the transaction to be valid
      _all_account_balance_intervals AS (
        SELECT
          abi.tx_id,
          JSONB_AGG(
            JSONB_BUILD_OBJECT(
              'stake_addr', grest.cip5_hex_to_stake_addr(sa.hash_raw),
              'starting', abi.starting,
              'lower_bound', abi.lower_bound,
              'upper_bound', abi.upper_bound,
              'exact_value', abi.exact_value
            )
            ORDER BY abi.id
          ) AS list
        FROM tx_account_balance_interval AS abi
          INNER JOIN stake_address AS sa ON abi.addr_id = sa.id
        WHERE _withdrawals IS TRUE
          AND abi.tx_id = ANY(_tx_id_list)
        GROUP BY abi.tx_id
      ),

      _all_certs AS (
        SELECT
          atx.id AS tx_id,
          JSONB_AGG(r.data ORDER BY c.pos, r.part, r.pos) AS list
        FROM _all_tx AS atx
          CROSS JOIN LATERAL JSONB_ARRAY_ELEMENTS(atx.decoded -> 'certificates') WITH ORDINALITY AS c (j, pos)
          CROSS JOIN LATERAL (
            SELECT
              c.j ->> 'type' AS cert_type,
              (c.j ->> 'index')::integer AS cert_index,
              grest.cip5_hex_to_stake_addr(DECODE(
                CASE WHEN c.j -> 'stake_credential' ->> 'type' = 'script' THEN _script_header ELSE _key_header END || (c.j -> 'stake_credential' ->> 'hash'),
                'hex'
              )) AS stake_address
          ) AS cv
          -- The rows db-sync makes of one certificate. One that registers and delegates at once gives a row for each.
          CROSS JOIN LATERAL (
            SELECT
              1 AS part,
              1::bigint AS pos,
              JSONB_BUILD_OBJECT(
                'index', cv.cert_index,
                'type', 'stake_registration',
                'info', JSONB_BUILD_OBJECT(
                  'stake_address', cv.stake_address,
                  -- db-sync fills in the deposit where the certificate does not state it
                  'deposit', (
                    SELECT sr.deposit
                    FROM public.stake_registration AS sr
                    WHERE sr.tx_id = atx.id
                      AND sr.cert_index = cv.cert_index
                  )
                )
              ) AS data
            WHERE cv.cert_type IN ('stake_registration', 'stake_registration_delegation', 'vote_registration_delegation', 'stake_vote_registration_delegation')
            --
            UNION ALL
            --
            SELECT
              1,
              1,
              JSONB_BUILD_OBJECT(
                'index', cv.cert_index,
                'type', 'stake_deregistration',
                'info', JSONB_BUILD_OBJECT(
                  'stake_address', cv.stake_address
                )
              )
            WHERE cv.cert_type = 'stake_deregistration'
            --
            UNION ALL
            --
            SELECT
              2,
              1,
              JSONB_BUILD_OBJECT(
                'index', cv.cert_index,
                'type', 'pool_delegation',
                'info', JSONB_BUILD_OBJECT(
                  'stake_address', cv.stake_address,
                  'pool_id_bech32', c.j ->> 'pool_id',
                  'pool_id_hex', c.j ->> 'pool_id_hex'
                )
              )
            WHERE cv.cert_type IN ('stake_delegation', 'stake_vote_delegation', 'stake_registration_delegation', 'stake_vote_registration_delegation')
            --
            UNION ALL
            --
            SELECT
              3,
              1,
              JSONB_BUILD_OBJECT(
                'index', cv.cert_index,
                'type', 'vote_delegation',
                'info', JSONB_BUILD_OBJECT(
                  'stake_address', cv.stake_address,
                  'drep_id', COALESCE(c.j -> 'drep' ->> 'id', 'drep_' || (c.j -> 'drep' ->> 'type')),
                  'drep_hex', c.j -> 'drep' ->> 'hash'
                )
              )
            WHERE cv.cert_type IN ('vote_delegation', 'stake_vote_delegation', 'vote_registration_delegation', 'stake_vote_registration_delegation')
            --
            UNION ALL
            --
            SELECT
              1,
              m.pos,
              JSONB_BUILD_OBJECT(
                'index', cv.cert_index,
                'type', CASE WHEN c.j ->> 'pot' = 'reserves' THEN 'reserve_MIR' ELSE 'treasury_MIR' END,
                'info', JSONB_BUILD_OBJECT(
                  'stake_address', grest.cip5_hex_to_stake_addr(DECODE(
                    CASE WHEN m.j -> 'stake_credential' ->> 'type' = 'script' THEN _script_header ELSE _key_header END || (m.j -> 'stake_credential' ->> 'hash'),
                    'hex'
                  )),
                  'amount', (m.j ->> 'amount')::numeric
                )
              )
            FROM JSONB_ARRAY_ELEMENTS(c.j -> 'rewards') WITH ORDINALITY AS m (j, pos)
            WHERE cv.cert_type = 'move_instantaneous_rewards'
            --
            UNION ALL
            --
            SELECT
              1,
              1,
              JSONB_BUILD_OBJECT(
                'index', cv.cert_index,
                'type', 'pot_transfer',
                -- what leaves the pot the certificate names enters the other one
                'info', JSONB_BUILD_OBJECT(
                  'treasury', CASE WHEN c.j ->> 'pot' = 'treasury' THEN -1 ELSE 1 END * (c.j ->> 'to_other_pot')::numeric,
                  'reserves', CASE WHEN c.j ->> 'pot' = 'reserves' THEN -1 ELSE 1 END * (c.j ->> 'to_other_pot')::numeric
                )
              )
            WHERE cv.cert_type = 'move_instantaneous_rewards'
              AND c.j ? 'to_other_pot'
            --
            UNION ALL
            --
            SELECT
              1,
              1,
              JSONB_BUILD_OBJECT(
                'index', cv.cert_index,
                'type', 'pool_retire',
                'info', JSONB_BUILD_OBJECT(
                  'pool_id_bech32', c.j ->> 'pool_id',
                  'pool_id_hex', c.j ->> 'pool_id_hex',
                  'retiring_epoch', c.j -> 'epoch'
                )
              )
            WHERE cv.cert_type = 'pool_retirement'
            --
            UNION ALL
            --
            SELECT
              1,
              1,
              JSONB_BUILD_OBJECT(
                'index', cv.cert_index,
                'type', 'pool_update',
                'info', JSONB_BUILD_OBJECT(
                  'pool_id_bech32', c.j ->> 'pool_id',
                  'pool_id_hex', c.j ->> 'pool_id_hex',
                  -- depends on whether the pool was registered before
                  'active_epoch_no', (
                    SELECT pu.active_epoch_no
                    FROM public.pool_update AS pu
                    WHERE pu.registered_tx_id = atx.id
                      AND pu.cert_index = cv.cert_index
                  ),
                  'vrf_key_hash', c.j ->> 'vrf_key_hash',
                  -- divided with enough digits to give the same double precision value as db-sync
                  'margin', ((c.j -> 'margin' ->> 'numerator')::numeric(120, 80) / NULLIF((c.j -> 'margin' ->> 'denominator')::numeric, 0))::double precision,
                  'fixed_cost', (c.j ->> 'cost')::numeric,
                  'pledge', (c.j ->> 'pledge')::numeric,
                  -- db-sync gives the reward account the network it runs on, whatever the certificate says
                  'reward_addr', grest.cip5_hex_to_stake_addr(DECODE(
                    CASE WHEN LEFT(c.j ->> 'reward_account_hex', 1) = 'f' THEN _script_header ELSE _key_header END || SUBSTRING(c.j ->> 'reward_account_hex' FROM 3),
                    'hex'
                  )),
                  'owners', COALESCE((
                    SELECT JSONB_AGG(grest.cip5_hex_to_stake_addr(DECODE(_key_header || h.hash, 'hex')) ORDER BY h.pos)
                    FROM JSONB_ARRAY_ELEMENTS_TEXT(c.j -> 'owners') WITH ORDINALITY AS h (hash, pos)
                  ), JSONB_BUILD_ARRAY()),
                  'relays', COALESCE((
                    SELECT
                      JSONB_AGG(
                        JSONB_BUILD_OBJECT(
                          'ipv4', r.j ->> 'ipv4',
                          'ipv6', r.j ->> 'ipv6',
                          'dns', CASE WHEN r.j ->> 'type' = 'single_host_name' THEN r.j ->> 'dns_name' END,
                          'srv', CASE WHEN r.j ->> 'type' = 'multi_host_name' THEN r.j ->> 'dns_name' END,
                          'port', r.j -> 'port'
                        )
                        ORDER BY r.pos
                      )
                    FROM JSONB_ARRAY_ELEMENTS(c.j -> 'relays') WITH ORDINALITY AS r (j, pos)
                  ), JSONB_BUILD_ARRAY()),
                  'meta_url', c.j -> 'metadata' ->> 'url',
                  'meta_hash', c.j -> 'metadata' ->> 'hash',
                  -- Dijkstra: the BLS key a registration may declare, with its proof of possession
                  'bls_key', c.j -> 'bls_key' ->> 'public_key',
                  'bls_key_pop', c.j -> 'bls_key' ->> 'possession_proof'
                )
              )
            WHERE cv.cert_type = 'pool_registration'
            --
            UNION ALL
            --
            SELECT
              1,
              1,
              JSONB_BUILD_OBJECT(
                'index', cv.cert_index,
                'type', 'drep_registration',
                'info', JSONB_BUILD_OBJECT(
                  'drep_id', c.j -> 'drep_credential' ->> 'id',
                  'drep_hex', c.j -> 'drep_credential' ->> 'hash',
                  'deposit', (c.j ->> 'deposit')::numeric,
                  'meta_url', c.j -> 'anchor' ->> 'url',
                  'meta_hash', c.j -> 'anchor' ->> 'data_hash'
                )
              )
            WHERE cv.cert_type = 'drep_registration'
            --
            UNION ALL
            --
            SELECT
              1,
              1,
              JSONB_BUILD_OBJECT(
                'index', cv.cert_index,
                'type', 'drep_update',
                'info', JSONB_BUILD_OBJECT(
                  'drep_id', c.j -> 'drep_credential' ->> 'id',
                  'drep_hex', c.j -> 'drep_credential' ->> 'hash',
                  'meta_url', c.j -> 'anchor' ->> 'url',
                  'meta_hash', c.j -> 'anchor' ->> 'data_hash'
                )
              )
            WHERE cv.cert_type = 'drep_update'
            --
            UNION ALL
            --
            SELECT
              1,
              1,
              JSONB_BUILD_OBJECT(
                'index', cv.cert_index,
                'type', 'drep_retire',
                'info', JSONB_BUILD_OBJECT(
                  'drep_id', c.j -> 'drep_credential' ->> 'id',
                  'drep_hex', c.j -> 'drep_credential' ->> 'hash'
                )
              )
            WHERE cv.cert_type = 'drep_deregistration'
            --
            UNION ALL
            --
            SELECT
              1,
              1,
              JSONB_BUILD_OBJECT(
                'index', cv.cert_index,
                'type', 'committee_hot_auth',
                'info', JSONB_BUILD_OBJECT(
                  'cc_cold_hex', c.j -> 'cold_credential' ->> 'hash',
                  'cc_cold_has_script', c.j -> 'cold_credential' ->> 'type' = 'script',
                  'cc_hot_hex', c.j -> 'hot_credential' ->> 'hash',
                  'cc_hot_has_script', c.j -> 'hot_credential' ->> 'type' = 'script'
                )
              )
            WHERE cv.cert_type = 'committee_authorization'
            --
            UNION ALL
            --
            SELECT
              1,
              1,
              JSONB_BUILD_OBJECT(
                'index', cv.cert_index,
                'type', 'committee_resign',
                'info', JSONB_BUILD_OBJECT(
                  'cc_cold_hex', c.j -> 'cold_credential' ->> 'hash',
                  'cc_cold_has_script', c.j -> 'cold_credential' ->> 'type' = 'script',
                  'meta_url', c.j -> 'anchor' ->> 'url',
                  'meta_hash', c.j -> 'anchor' ->> 'data_hash'
                )
              )
            WHERE cv.cert_type = 'committee_resignation'
          ) AS r
        WHERE _certs IS TRUE
          AND atx.applies
        GROUP BY atx.id
      ),

      -- A protocol parameter update of before the Conway era, as db-sync stores it: one row for each genesis key
      -- it is proposed for. (A parameter change of the Conway era is a governance action: see proposal_procedures.)
      _all_param_proposals AS (
        SELECT
          pp.registered_tx_id AS tx_id,
          JSONB_AGG(
            JSONB_BUILD_OBJECT(
              'index', NULL, -- an update proposal is not a certificate and has no place among them
              'type', 'param_proposal',
              'info', JSONB_STRIP_NULLS(
                TO_JSONB(pp.*) - ARRAY['id', 'registered_tx_id', 'epoch_no', 'cost_model_id']
                || JSONB_BUILD_OBJECT(
                  'key', ENCODE(pp.key, 'hex'),
                  'entropy', ENCODE(pp.entropy, 'hex'),
                  'cost_model', cm.costs
                )
              )
            )
            ORDER BY pp.id
          ) AS list
        FROM public.param_proposal AS pp
          LEFT JOIN cost_model AS cm ON cm.id = pp.cost_model_id
        WHERE _certs IS TRUE
          AND pp.registered_tx_id = ANY(_tx_id_list)
          AND pp.key IS NOT NULL
        GROUP BY pp.registered_tx_id
      ),

      -- The native scripts a transaction carries: in its witnesses, in its auxiliary data, or as the reference
      -- script of an output it makes. (db-sync's script table names only the first transaction a script was seen in.)
      _all_native_scripts AS (
        SELECT
          ns.tx_id,
          JSONB_AGG(
            JSONB_BUILD_OBJECT(
              'script_hash', ns.script_hash,
              'script_json', ns.script_json
            )
            ORDER BY ns.part, ns.pos
          ) AS list
        FROM (
          SELECT DISTINCT ON (atx.id, n.j ->> 'hash')
            atx.id AS tx_id,
            n.j ->> 'hash' AS script_hash,
            n.j -> 'json' AS script_json,
            n.part,
            n.pos
          FROM _all_tx AS atx
            CROSS JOIN LATERAL (
              SELECT 1 AS part, w.pos, w.j
              FROM JSONB_ARRAY_ELEMENTS(atx.decoded -> 'witnesses' -> 'scripts') WITH ORDINALITY AS w (j, pos)
              --
              UNION ALL
              --
              SELECT 2, a.pos, a.j
              FROM JSONB_ARRAY_ELEMENTS(atx.decoded -> 'auxiliary_data' -> 'scripts') WITH ORDINALITY AS a (j, pos)
              --
              UNION ALL
              --
              SELECT 3, o.pos, o.j -> 'reference_script'
              FROM JSONB_ARRAY_ELEMENTS(atx.decoded -> 'outputs') WITH ORDINALITY AS o (j, pos)
              WHERE o.j ? 'reference_script'
            ) AS n
          WHERE _scripts IS TRUE
            AND atx.applies
            AND n.j ->> 'type' = 'native'
          ORDER BY
            atx.id,
            n.j ->> 'hash',
            n.part,
            n.pos
        ) AS ns
        GROUP BY ns.tx_id
      ),

      -- Which script a redeemer ran and what it cost is db-sync's reading of the chain.
      _all_plutus_contracts AS (
        SELECT
          tx_id,
          JSONB_AGG(data ORDER BY redeemer_id) AS list
        FROM (
          WITH
            all_redeemers AS (
              SELECT
                redeemer.id,
                redeemer.tx_id,
                redeemer.purpose,
                redeemer.fee,
                redeemer.unit_steps,
                redeemer.unit_mem,
                rd.hash AS rd_hash,
                rd.value AS rd_value,
                script.hash AS script_hash,
                CASE WHEN _bytecode IS TRUE THEN
                  script.bytes
                END AS script_bytes,
                script.serialised_size AS script_serialised_size,
                tx.valid_contract
              FROM redeemer
                INNER JOIN tx ON redeemer.tx_id = tx.id
                INNER JOIN redeemer_data AS rd ON rd.id = redeemer.redeemer_data_id
                INNER JOIN script ON redeemer.script_hash = script.hash
              WHERE _scripts IS TRUE
                AND redeemer.tx_id = ANY(_tx_id_list)
            ),

            -- A spending redeemer names its input by position among the inputs the transaction states, in
            -- ledger order. (db-sync stores no redeemers of a transaction that failed.)
            _all_inputs_sorted AS (
              SELECT
                atx.id AS tx_id,
                ROW_NUMBER() OVER (
                  PARTITION BY atx.id
                  ORDER BY (i.j ->> 'tx_hash') COLLATE "C", (i.j ->> 'index')::integer
                ) - 1 AS sorted_index,
                i.j ->> 'tx_hash' AS spent_tx_hash,
                (i.j ->> 'index')::integer AS spent_tx_index
              FROM _all_tx AS atx
                CROSS JOIN LATERAL JSONB_ARRAY_ELEMENTS(atx.decoded -> 'inputs') AS i (j)
              WHERE _scripts IS TRUE
            ),

            spend_redeemers AS (
              SELECT
                redeemer.id,
                su.utxo ->> 'address' AS address,
                ais.spent_tx_hash,
                ais.spent_tx_index,
                ind.hash AS ind_hash,
                ind.value AS ind_value
              FROM redeemer
                INNER JOIN _all_inputs_sorted AS ais ON ais.tx_id = redeemer.tx_id AND ais.sorted_index = redeemer.index
                -- the output it spends, read from the transaction that made it
                LEFT JOIN tx AS ptx ON ptx.hash = DECODE(ais.spent_tx_hash, 'hex')
                LEFT JOIN tx_cbor AS ptc ON ptc.tx_id = ptx.id
                CROSS JOIN LATERAL (
                  SELECT
                    COALESCE(
                      cardano.tx_output(ptc.bytes, ais.spent_tx_index),
                      grest.tx_output_from_tables(ptx.id, ais.spent_tx_index)
                    ) AS utxo
                ) AS su
                -- an output can be locked by a script without carrying a datum
                LEFT JOIN datum AS ind ON ind.hash = DECODE(su.utxo ->> 'datum_hash', 'hex')
              WHERE _scripts IS TRUE
                AND redeemer.tx_id = ANY(_tx_id_list)
                AND redeemer.purpose = 'spend'
            )

          SELECT
            ar.tx_id,
            ar.id AS redeemer_id,
            JSONB_BUILD_OBJECT(
              'address',
                CASE
                  WHEN ar.purpose = 'spend' THEN
                    (SELECT address FROM spend_redeemers AS sr WHERE sr.id = ar.id)
                END,
              'spends_input',
                CASE
                  WHEN ar.purpose = 'spend' THEN
                    (
                      SELECT JSONB_BUILD_OBJECT(
                        'tx_hash', sr.spent_tx_hash,
                        'tx_index', sr.spent_tx_index
                      )
                      FROM spend_redeemers AS sr
                      WHERE sr.id = ar.id
                    )
                END,
              'script_hash', ENCODE(ar.script_hash, 'hex'),
              'bytecode',
                CASE
                  WHEN _bytecode IS TRUE THEN
                    ENCODE(ar.script_bytes, 'hex')
                END,
              'size', ar.script_serialised_size,
              'valid_contract', ar.valid_contract,
              'input', JSONB_BUILD_OBJECT(
                'redeemer', JSONB_BUILD_OBJECT(
                  'purpose', ar.purpose,
                  'fee', ar.fee,
                  'unit', JSONB_BUILD_OBJECT(
                    'steps', ar.unit_steps::text,
                    'mem', ar.unit_mem::text
                  ),
                  'datum', JSONB_BUILD_OBJECT(
                    'hash', ENCODE(ar.rd_hash, 'hex'),
                    'value', ar.rd_value
                  )
                ),
                'datum', CASE WHEN ar.purpose = 'spend' THEN (
                    SELECT JSONB_BUILD_OBJECT(
                      'hash', ENCODE(sr.ind_hash, 'hex'),
                      'value', sr.ind_value
                    )
                    FROM spend_redeemers AS sr
                    WHERE sr.id = ar.id
                      AND sr.ind_hash IS NOT NULL
                  ) END
              )
            ) AS data
          FROM all_redeemers AS ar
          WHERE _scripts IS TRUE
        ) AS tmp
        GROUP BY tx_id
      ),

      -- Dijkstra (CIP-112): credentials that authorised this body, with the redeemer of a Plutus guard
      _all_guards AS (
        SELECT
          g.tx_id,
          JSONB_AGG(
            JSONB_BUILD_OBJECT(
              'index', g.index,
              'credential', ENCODE(g.credential, 'hex'),
              'has_script', g.has_script,
              'redeemer', CASE WHEN r.id IS NULL THEN NULL
                ELSE JSONB_BUILD_OBJECT(
                  'fee', r.fee,
                  'unit', JSONB_BUILD_OBJECT(
                    'steps', r.unit_steps::text,
                    'mem', r.unit_mem::text
                  ),
                  'datum', JSONB_BUILD_OBJECT(
                    'hash', ENCODE(rd.hash, 'hex'),
                    'value', rd.value
                  )
                )
              END
            )
            ORDER BY g.index
          ) AS list
        FROM tx_guard AS g
          -- compared as text, so that the function also runs where the purpose type has no such value
          LEFT JOIN redeemer AS r ON r.tx_id = g.tx_id
            AND r.purpose::text = 'guard'
            AND r.index = g.index
          LEFT JOIN redeemer_data AS rd ON rd.id = r.redeemer_data_id
        WHERE _scripts IS TRUE
          AND g.tx_id = ANY(_tx_id_list)
        GROUP BY g.tx_id
      ),

      -- Dijkstra (CIP-112): credentials this body requires among the top-level transaction's guards
      _all_required_guards AS (
        SELECT
          rg.tx_id,
          JSONB_AGG(
            JSONB_BUILD_OBJECT(
              'credential', ENCODE(rg.credential, 'hex'),
              'has_script', rg.has_script,
              'datum', CASE WHEN d.id IS NULL THEN NULL
                ELSE JSONB_BUILD_OBJECT(
                  'hash', ENCODE(d.hash, 'hex'),
                  'value', d.value
                )
              END
            )
            ORDER BY rg.id
          ) AS list
        FROM tx_required_guard AS rg
          LEFT JOIN datum AS d ON d.id = rg.data_id
        WHERE _scripts IS TRUE
          AND rg.tx_id = ANY(_tx_id_list)
        GROUP BY rg.tx_id
      ),

      -- What a proposal is described as, when it expires and its parameters are db-sync's own.
      _all_proposal_procedures AS (
        SELECT
          tx_id,
          JSONB_AGG(data ORDER BY proposal_index) AS list
        FROM (
          SELECT
            gap.tx_id,
            gap.index AS proposal_index,
            JSONB_BUILD_OBJECT(
              'index', gap.index,
              'type', gap.type,
              'description', gap.description,
              'deposit', gap.deposit,
              'return_address', grest.cip5_hex_to_stake_addr(sa.hash_raw),
              'expiration', gap.expiration,
              'meta_url', va.url,
              'meta_hash', ENCODE(va.data_hash, 'hex'),
              'withdrawal',
                  (SELECT COALESCE(JSON_AGG(JSONB_BUILD_OBJECT(
                    'stake_address', (
                      SELECT grest.cip5_hex_to_stake_addr(sa2.hash_raw)
                      FROM stake_address AS sa2
                      WHERE sa2.id = tw.stake_address_id
                    ),
                    'amount', tw.amount
                  ))::jsonb, '[]'::jsonb)
                  FROM public.treasury_withdrawal tw WHERE tw.gov_action_proposal_id = gap.id),
              -- db-sync's row without its row numbers: a proposed cost model is given itself, not by its id
              'param_proposal', CASE
                WHEN pp.id IS NULL THEN NULL
                ELSE JSONB_STRIP_NULLS(
                  TO_JSONB(pp.*) - ARRAY['id', 'registered_tx_id', 'epoch_no', 'cost_model_id']
                  || JSONB_BUILD_OBJECT('cost_model', cm.costs)
                )
              END
            ) AS data
          FROM gov_action_proposal AS gap
          INNER JOIN public.stake_address AS sa ON gap.return_address = sa.id
          LEFT JOIN public.param_proposal AS pp ON gap.param_proposal = pp.id
          LEFT JOIN public.cost_model AS cm ON cm.id = pp.cost_model_id
          LEFT JOIN public.voting_anchor AS va ON gap.voting_anchor_id = va.id
          WHERE _governance IS TRUE
            AND gap.tx_id = ANY(_tx_id_list)
        ) AS tmp
        GROUP BY tx_id
      )

    SELECT
      atx.tx_hash_hex,
      ENCODE(atx.parent_tx_hash, 'hex'),
      ENCODE(atx.block_hash, 'hex'),
      atx.block_height,
      atx.epoch_no,
      atx.epoch_slot,
      atx.absolute_slot,
      EXTRACT(EPOCH FROM atx.tx_timestamp)::integer,
      atx.tx_block_index,
      atx.tx_size,
      atx.total_output::numeric,
      atx.fee::numeric,
      atx.treasury_donation::numeric,
      atx.deposit::numeric,
      atx.invalid_before::text,
      atx.invalid_after::text,
      atx.valid_contract,
      -- in ledger order, which is also the order db-sync inserts them
      COALESCE((
        SELECT JSONB_AGG(ENCODE(stx.hash, 'hex') ORDER BY stx.id)
        FROM tx AS stx
        WHERE stx.parent_tx_id = atx.id
      ), JSONB_BUILD_ARRAY()),
      COALESCE(aul.collateral_inputs, JSONB_BUILD_ARRAY()),
      aul.collateral_output,
      COALESCE(aul.reference_inputs, JSONB_BUILD_ARRAY()),
      COALESCE(aul.inputs, JSONB_BUILD_ARRAY()),
      COALESCE(aul.outputs, JSONB_BUILD_ARRAY()),
      COALESCE((
        SELECT
          JSONB_AGG(
            JSONB_BUILD_OBJECT(
              'amount', (w.j ->> 'amount')::numeric,
              'stake_addr', w.j ->> 'reward_account'
            )
            ORDER BY w.pos
          )
        FROM JSONB_ARRAY_ELEMENTS(atx.decoded -> 'withdrawals') WITH ORDINALITY AS w (j, pos)
        WHERE _withdrawals IS TRUE
          AND atx.applies
      ), JSONB_BUILD_ARRAY()),
      COALESCE(adep.list, JSONB_BUILD_ARRAY()),
      COALESCE(aabi.list, JSONB_BUILD_ARRAY()),
      COALESCE((
        SELECT
          JSONB_AGG(
            JSONB_BUILD_OBJECT(
              'policy_id', m.j ->> 'policy_id',
              'asset_name', m.j ->> 'asset_name',
              'fingerprint', m.j ->> 'fingerprint',
              'decimals', COALESCE(aic.decimals, 0),
              'quantity', (m.j ->> 'quantity')::numeric
            )
            ORDER BY m.pos
          )
        FROM JSONB_ARRAY_ELEMENTS(atx.decoded -> 'mint') WITH ORDINALITY AS m (j, pos)
          LEFT JOIN multi_asset AS ma ON ma.policy = DECODE(m.j ->> 'policy_id', 'hex') AND ma.name = DECODE(m.j ->> 'asset_name', 'hex')
          LEFT JOIN grest.asset_info_cache AS aic ON aic.asset_id = ma.id
        WHERE _assets IS TRUE
          AND atx.applies
      ), JSONB_BUILD_ARRAY()),
      CASE WHEN _metadata IS TRUE AND atx.applies THEN NULLIF(atx.decoded -> 'auxiliary_data' -> 'metadata', '{}'::jsonb) END,
      COALESCE(ac.list, JSONB_BUILD_ARRAY()) || COALESCE(app.list, JSONB_BUILD_ARRAY()),
      COALESCE(ans.list, JSONB_BUILD_ARRAY()),
      COALESCE(apc.list, JSONB_BUILD_ARRAY()),
      COALESCE(ag.list, JSONB_BUILD_ARRAY()),
      COALESCE(arg.list, JSONB_BUILD_ARRAY()),
      COALESCE((
        SELECT
          JSONB_AGG(
            JSONB_BUILD_OBJECT(
              'proposal_tx_hash', v.j -> 'gov_action' ->> 'tx_hash',
              'proposal_index', v.j -> 'gov_action' -> 'index',
              'voter_role', CASE v.j -> 'voter' ->> 'role'
                WHEN 'constitutional_committee' THEN 'ConstitutionalCommittee'
                WHEN 'drep' THEN 'DRep'
                WHEN 'stake_pool' THEN 'SPO'
              END,
              'voter', v.j -> 'voter' ->> 'id',
              'voter_hex', v.j -> 'voter' ->> 'hash',
              'vote', INITCAP(v.j ->> 'vote'),
              'meta_url', v.j -> 'anchor' ->> 'url',
              'meta_hash', v.j -> 'anchor' ->> 'data_hash'
            )
            ORDER BY v.pos
          )
        FROM JSONB_ARRAY_ELEMENTS(atx.decoded -> 'voting_procedures') WITH ORDINALITY AS v (j, pos)
        WHERE _governance IS TRUE
          AND atx.applies
      ), JSONB_BUILD_ARRAY()),
      COALESCE(apr.list, JSONB_BUILD_ARRAY())
    FROM _all_tx AS atx
      LEFT JOIN _all_utxo_lists AS aul ON aul.tx_id = atx.id
      LEFT JOIN _all_direct_deposits AS adep ON adep.tx_id = atx.id
      LEFT JOIN _all_account_balance_intervals AS aabi ON aabi.tx_id = atx.id
      LEFT JOIN _all_certs AS ac ON ac.tx_id = atx.id
      LEFT JOIN _all_param_proposals AS app ON app.tx_id = atx.id
      LEFT JOIN _all_native_scripts AS ans ON ans.tx_id = atx.id
      LEFT JOIN _all_plutus_contracts AS apc ON apc.tx_id = atx.id
      LEFT JOIN _all_guards AS ag ON ag.tx_id = atx.id
      LEFT JOIN _all_required_guards AS arg ON arg.tx_id = atx.id
      LEFT JOIN _all_proposal_procedures AS apr ON apr.tx_id = atx.id
  );

END;
$$;

COMMENT ON FUNCTION grest.tx_info(text[], boolean, boolean, boolean, boolean, boolean, boolean, boolean, boolean) IS 'Get information about transactions.'; -- noqa: LT01

CREATE OR REPLACE FUNCTION grest.tx_info(
  _tx_hash text,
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
  SELECT * FROM grest.tx_info(ARRAY[_tx_hash], _inputs, _metadata, _assets, _withdrawals, _certs, _scripts, _bytecode, _governance);
$$;
