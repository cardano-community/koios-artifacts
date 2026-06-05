#!/usr/bin/env python3
"""
Add numeric computed columns for lovelace fields returned as text across all RPC endpoints.

Each lovelace field in RETURNS TABLE gets a companion _num column with a default expression:
    fieldname text,
    fieldname_num numeric := fieldname::numeric,

Usage:
    python3 add_num_columns_sql.py [--dry-run]

The script is idempotent - running it multiple times produces the same result.
"""

import re, os

files_fields = {
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/01_blockchain/reserve_withdrawals.sql': [
        ('amount', 'amount_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/01_blockchain/treasury_withdrawals.sql': [
        ('amount', 'amount_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/01_blockchain/totals.sql': [
        ('circulation', 'circulation_num'), ('treasury', 'treasury_num'), ('reward', 'reward_num'),
        ('supply', 'supply_num'), ('reserves', 'reserves_num'), ('fees', 'fees_num'),
        ('deposits_stake', 'deposits_stake_num'), ('deposits_drep', 'deposits_drep_num'),
        ('deposits_proposal', 'deposits_proposal_num'), ('treasury_donation', 'treasury_donation_num'),
        ('treasury_withdrawal', 'treasury_withdrawal_num'), ('reserves_withdrawal', 'reserves_withdrawal_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/account/account_info.sql': [
        ('total_balance', 'total_balance_num'), ('utxo', 'utxo_num'), ('rewards', 'rewards_num'),
        ('withdrawals', 'withdrawals_num'), ('rewards_available', 'rewards_available_num'),
        ('deposit', 'deposit_num'), ('reserves', 'reserves_num'), ('treasury', 'treasury_num'),
        ('proposal_refund', 'proposal_refund_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/account/account_info_cached.sql': [
        ('total_balance', 'total_balance_num'), ('utxo', 'utxo_num'), ('rewards', 'rewards_num'),
        ('withdrawals', 'withdrawals_num'), ('rewards_available', 'rewards_available_num'),
        ('deposit', 'deposit_num'), ('reserves', 'reserves_num'), ('treasury', 'treasury_num'),
        ('proposal_refund', 'proposal_refund_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/account/account_utxos.sql': [
        ('value', 'value_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/account/account_reward_history.sql': [
        ('amount', 'amount_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/account/account_stake_history.sql': [
        ('active_stake', 'active_stake_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/address/address_info.sql': [
        ('balance', 'balance_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/address/address_utxos.sql': [
        ('value', 'value_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/address/address_outputs.sql': [
        ('value', 'value_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/blocks/block_info.sql': [
        ('total_output', 'total_output_num'), ('total_fees', 'total_fees_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/epoch/epoch_info.sql': [
        ('out_sum', 'out_sum_num'), ('fees', 'fees_num'), ('active_stake', 'active_stake_num'),
        ('total_rewards', 'total_rewards_num'), ('avg_blk_reward', 'avg_blk_reward_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/epoch/epoch_params.sql': [
        ('key_deposit', 'key_deposit_num'), ('pool_deposit', 'pool_deposit_num'),
        ('min_utxo_value', 'min_utxo_value_num'), ('min_pool_cost', 'min_pool_cost_num'),
        ('coins_per_utxo_size', 'coins_per_utxo_size_num'),
        ('gov_action_deposit', 'gov_action_deposit_num'), ('drep_deposit', 'drep_deposit_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/governance/drep_info.sql': [
        ('deposit', 'deposit_num'), ('amount', 'amount_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/governance/drep_delegators.sql': [
        ('amount', 'amount_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/governance/drep_epoch_summary.sql': [
        ('amount', 'amount_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/governance/drep_voting_power_history.sql': [
        ('amount', 'amount_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/governance/pool_voting_power_history.sql': [
        ('amount', 'amount_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/governance/proposal_list.sql': [
        ('deposit', 'deposit_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/governance/proposal_voting_summary.sql': [
        ('drep_active_yes_vote_power', 'drep_active_yes_vote_power_num'),
        ('drep_yes_vote_power', 'drep_yes_vote_power_num'),
        ('drep_active_no_vote_power', 'drep_active_no_vote_power_num'),
        ('drep_no_vote_power', 'drep_no_vote_power_num'),
        ('drep_active_abstain_vote_power', 'drep_active_abstain_vote_power_num'),
        ('drep_always_no_confidence_vote_power', 'drep_always_no_confidence_vote_power_num'),
        ('drep_always_abstain_vote_power', 'drep_always_abstain_vote_power_num'),
        ('pool_active_yes_vote_power', 'pool_active_yes_vote_power_num'),
        ('pool_yes_vote_power', 'pool_yes_vote_power_num'),
        ('pool_active_no_vote_power', 'pool_active_no_vote_power_num'),
        ('pool_no_vote_power', 'pool_no_vote_power_num'),
        ('pool_active_abstain_vote_power', 'pool_active_abstain_vote_power_num'),
        ('pool_passive_always_abstain_vote_power', 'pool_passive_always_abstain_vote_power_num'),
        ('pool_passive_always_no_confidence_vote_power', 'pool_passive_always_no_confidence_vote_power_num'),
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/governance/voter_proposal_list.sql': [
        ('deposit', 'deposit_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/pool/pool_delegators.sql': [
        ('amount', 'amount_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/pool/pool_delegators_history.sql': [
        ('amount', 'amount_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/pool/pool_history.sql': [
        ('active_stake', 'active_stake_num'), ('fixed_cost', 'fixed_cost_num'),
        ('pool_fees', 'pool_fees_num'), ('deleg_rewards', 'deleg_rewards_num'),
        ('member_rewards', 'member_rewards_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/pool/pool_info.sql': [
        ('fixed_cost', 'fixed_cost_num'), ('pledge', 'pledge_num'), ('deposit', 'deposit_num'),
        ('active_stake', 'active_stake_num'), ('live_pledge', 'live_pledge_num'),
        ('live_stake', 'live_stake_num'), ('voting_power', 'voting_power_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/pool/pool_list.sql': [
        ('fixed_cost', 'fixed_cost_num'), ('pledge', 'pledge_num'), ('deposit', 'deposit_num'),
        ('active_stake', 'active_stake_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/pool/pool_owner_history.sql': [
        ('declared_pledge', 'declared_pledge_num'), ('active_stake', 'active_stake_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/pool/pool_stake_snapshot.sql': [
        ('pool_stake', 'pool_stake_num'), ('active_stake', 'active_stake_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/transactions/utxo_info.sql': [
        ('value', 'value_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/transactions/tx_outs_epoch.sql': [
        ('value', 'value_num')
    ],
    '/home/rdlrt/Apps/git/koios-artifacts/files/grest/rpc/transactions/tx_treasury_donations_epoch.sql': [
        ('treasury_donation', 'treasury_donation_num')
    ],
}

dry_run = '--dry-run' in os.sys.argv

for filepath, fields in files_fields.items():
    if not os.path.exists(filepath):
        print(f"SKIP (not found): {filepath}")
        continue

    with open(filepath, 'r') as f:
        content = f.read()

    original = content

    for text_field, num_field in fields:
        # Match "fieldname text,\n" and insert the computed column after it
        # Two cases: field has trailing comma, or field is last in RETURNS TABLE (no comma)
        pattern_comma = rf'(\b{re.escape(text_field)}\s+text,)(\n)'
        pattern_last = rf'(\b{re.escape(text_field)}\s+text)(\n\s*\))'

        def replacer_comma(m, tf=text_field, nf=num_field):
            return f'{m.group(1)}\n  {nf} numeric := {tf}::numeric,{m.group(2)}  '

        def replacer_last(m, tf=text_field, nf=num_field):
            return f'{m.group(1)}\n  {nf} numeric := {tf}::numeric,{m.group(2)}'

        content, n = re.subn(pattern_comma, replacer_comma, content)
        if n == 0:
            content, n = re.subn(pattern_last, replacer_last, content)
        if n > 0:
            print(f"Updated {filepath}: added {num_field} after {text_field}")
        else:
            print(f"WARN: Could not find '{text_field} text' in {filepath}")

    if content != original and not dry_run:
        with open(filepath, 'w') as f:
            f.write(content)

if dry_run:
    print("\nDry run - no files written.")
print("\nDone.")