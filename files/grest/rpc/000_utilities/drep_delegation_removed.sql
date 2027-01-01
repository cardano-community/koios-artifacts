CREATE OR REPLACE FUNCTION grest.pv10_first_tx_id()
RETURNS bigint
LANGUAGE sql STABLE
AS $$
  SELECT MIN(t.id)
  FROM public.block AS b
    INNER JOIN public.tx AS t ON t.block_id = b.id
  WHERE b.epoch_no = (
    SELECT MIN(epoch_no) FROM public.epoch_param WHERE protocol_major >= 10
  );
$$;

COMMENT ON FUNCTION grest.pv10_first_tx_id IS 'First transaction of the first epoch at protocol version 10 or later, used for ledger delegation state rebuild at protocol 10'; -- noqa: LT01

CREATE OR REPLACE FUNCTION grest.is_drep_delegation_removed(
  _delegation_tx_id bigint,
  _drep_hash_id bigint,
  _hf_tx_id bigint
)
RETURNS boolean
LANGUAGE sql STABLE
AS $$
  SELECT COALESCE(
    _hf_tx_id IS NOT NULL
    AND _delegation_tx_id < _hf_tx_id
    AND EXISTS (
      SELECT 1 FROM public.drep_hash AS dh
      WHERE dh.id = _drep_hash_id AND dh.raw IS NOT NULL
    )
    AND NOT EXISTS (
      SELECT 1
      FROM public.drep_registration AS r
      WHERE r.drep_hash_id = _drep_hash_id
        AND r.deposit > 0
        AND r.tx_id < _hf_tx_id
        AND NOT EXISTS (
          SELECT 1
          FROM public.drep_registration AS d
          WHERE d.drep_hash_id = r.drep_hash_id
            AND d.deposit < 0
            AND d.tx_id > r.tx_id
            AND d.tx_id < _hf_tx_id
        )
    ),
    FALSE
  );
$$;

COMMENT ON FUNCTION grest.is_drep_delegation_removed IS 'Whether a vote delegation was removed when the ledger rebuilt DRep delegations at protocol version 10'; -- noqa: LT01
