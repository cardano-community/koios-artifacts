CREATE OR REPLACE FUNCTION grest.committee_info()
RETURNS TABLE (
  proposal_id text,
  proposal_tx_hash text,
  proposal_index bigint,
  quorum_numerator word64type,
  quorum_denominator word64type,
  members jsonb
)
LANGUAGE plpgsql
AS $$
DECLARE
  gap_id            bigint;
  gap_index         bigint;
  gap_type          govactiontype;
  gap_tx_hash       bytea;
  gap_enacted_tx_id bigint;
BEGIN

  SELECT
    gap.id,
    gap.index,
    gap.type,
    tx.hash,
    CASE
      WHEN gap.id IS NULL THEN NULL
      ELSE (
        SELECT eic.i_last_tx_id
        FROM grest.epoch_info_cache AS eic
        WHERE eic.epoch_no = (gap.enacted_epoch - 1)
      )
    END
    INTO gap_id, gap_index, gap_type, gap_tx_hash, gap_enacted_tx_id
  FROM public.gov_action_proposal AS gap
    INNER JOIN tx ON tx.id = gap.tx_id
  WHERE gap.type = any(array['NewCommittee','NoConfidence']::govactiontype[])
    AND gap.enacted_epoch IS NOT NULL
  ORDER BY gap.enacted_epoch DESC
  LIMIT 1;

  IF gap_type = 'NoConfidence' THEN
    RETURN QUERY (
      SELECT
        (SELECT grest.cip129_to_gov_action_id(gap_tx_hash, gap_index)),
        ENCODE(gap_tx_hash, 'hex'),
        gap_index,
        NULL::word64type,
        NULL::word64type,
        NULL::jsonb
    );
  ELSE
    RETURN QUERY (
      SELECT
        CASE
          WHEN gap_id IS NULL THEN NULL
          ELSE (SELECT grest.cip129_to_gov_action_id(gap_tx_hash, gap_index))
        END,
        CASE
          WHEN gap_id IS NULL THEN NULL
          ELSE ENCODE(gap_tx_hash, 'hex')
        END,
        CASE
          WHEN gap_id IS NULL THEN NULL
          ELSE gap_index
        END,
        c.quorum_numerator::word64type,
        c.quorum_denominator::word64type,
        JSONB_AGG(
          JSONB_BUILD_OBJECT(
            'status',
              CASE
                WHEN EXISTS (
                  SELECT TRUE
                  FROM committee_de_registration AS cdr
                  WHERE cdr.cold_key_id = ch_cold.id
                    AND cdr.tx_id > (SELECT MAX(tx_id) FROM public.committee_registration WHERE cold_key_id = ch_cold.id)
                ) THEN 'resigned'
                WHEN hot_key.raw IS NULL THEN 'not_authorized'
              ELSE
                'authorized'
              END,
            'cc_cold_id', (SELECT grest.cip129_hex_to_cc_cold(ch_cold.raw, ch_cold.has_script)),
            'cc_cold_hex', ENCODE(ch_cold.raw, 'hex'),
            'cc_cold_has_script', ch_cold.has_script,
            'cc_hot_id', CASE WHEN hot_key.raw IS NULL THEN NULL ELSE (SELECT grest.cip129_hex_to_cc_hot(hot_key.raw, hot_key.has_script)) END,
            'cc_hot_hex', CASE WHEN hot_key.raw IS NULL THEN NULL ELSE ENCODE(hot_key.raw, 'hex') END,
            'cc_hot_has_script', CASE WHEN hot_key.has_script IS NULL THEN NULL ELSE hot_key.has_script END,
            'expiration_epoch', cm.expiration_epoch
          )
        ) AS members
      FROM public.committee AS c
      INNER JOIN public.committee_member AS cm ON c.id = cm.committee_id
      INNER JOIN public.committee_hash AS ch_cold ON ch_cold.id = cm.committee_hash_id
      LEFT JOIN LATERAL (
        SELECT
          ch_hot.raw,
          ch_hot.has_script
        FROM
          public.committee_registration AS cr
          INNER JOIN public.committee_hash AS ch_hot ON ch_hot.id = cr.hot_key_id
        WHERE
          cr.cold_key_id = ch_cold.id
          AND NOT EXISTS (
            SELECT TRUE
            FROM committee_de_registration AS cdr
            WHERE cdr.cold_key_id = cr.cold_key_id
              AND cdr.tx_id > cr.tx_id
          )
        ORDER BY cr.id DESC
        LIMIT 1
      ) AS hot_key ON TRUE
      WHERE
        CASE
          WHEN gap_id IS NULL THEN c.gov_action_proposal_id IS NULL
          ELSE c.gov_action_proposal_id = gap_id
        END
      GROUP BY c.gov_action_proposal_id, c.quorum_numerator, c.quorum_denominator
    );
  END IF;

END;
$$;

COMMENT ON FUNCTION grest.committee_info IS 'Get information about current governance committee'; --noqa: LT01
