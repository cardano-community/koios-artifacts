CREATE INDEX IF NOT EXISTS idx_voting_procedure_drep_voter ON voting_procedure (drep_voter) WHERE drep_voter IS NOT NULL;

CREATE INDEX IF NOT EXISTS delegation_vote_addr_id_idx ON public.delegation_vote (addr_id, tx_id);

CREATE INDEX IF NOT EXISTS idx_tx_out_address_id_tx_id ON public.tx_out USING btree (address_id, tx_id);
CREATE INDEX IF NOT EXISTS idx_tx_out_address_id_consumed_by_tx_id ON public.tx_out USING btree (address_id, consumed_by_tx_id) WHERE consumed_by_tx_id IS NOT NULL;
DROP INDEX IF EXISTS idx_tx_out_address_id;
