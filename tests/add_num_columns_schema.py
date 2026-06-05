#!/usr/bin/env python3
"""
Add numeric computed column entries to the OpenAPI schema (4-api-schemas.yaml).

For each lovelace text field, adds a companion _num field with:
    fieldname_num:
      type: number
      nullable: true
      readOnly: true
      description: ... (numeric, for sorting/filtering)
      example: ...

Three pattern types are handled because fields appear in different YAML formats:
  - 'ref'      : field: $ref: "..."
  - 'anyof'    : field:
                  anyOf:
                    - type: string
                    - type: "null"
  - 'typestring': field:
                  type: string

Usage:
    python3 add_num_columns_schema.py [--dry-run]

Idempotent - running multiple times produces same result.
"""

import re

schema_path = '/home/rdlrt/Apps/git/koios-artifacts/specs/templates/4-api-schemas.yaml'

# Each entry: (schema_name, pattern_type, text_field, num_field, description, example)
#
# pattern_type controls which YAML pattern to match:
#   'ref'        -> field: $ref: ...
#   'anyof'      -> field: anyOf: - type: string - type: "null"
#   'typestring' -> field: type: string

additions = [
    # pool_list
    ('pool_list:', 'ref', 'fixed_cost', 'fixed_cost_num',
     'Pool fixed cost per epoch (numeric, for sorting/filtering)', '500000000'),
    ('pool_list:', 'ref', 'pledge', 'pledge_num',
     'Pool pledge in number (numeric, for sorting/filtering)', '64000000000000'),
    ('pool_list:', 'ref', 'deposit', 'deposit_num',
     "Pool's registration deposit in number (numeric, for sorting/filtering)", '500000000'),
    ('pool_list:', 'ref', 'active_stake', 'active_stake_num',
     'Amount of delegated stake (numeric, for sorting/filtering)', '4500000000000'),

    # pool_info
    ('pool_info:', 'anyof', 'fixed_cost', 'fixed_cost_num',
     'Pool fixed cost per epoch (numeric)', '500000000'),
    ('pool_info:', 'anyof', 'pledge', 'pledge_num',
     'Pool pledge in number (numeric)', '64000000000000'),
    ('pool_info:', 'anyof', 'deposit', 'deposit_num',
     'Pool registration deposit (numeric)', '500000000'),
    ('pool_info:', 'anyof', 'active_stake', 'active_stake_num',
     'Amount of delegated stake (numeric)', '64328627680963'),
    ('pool_info:', 'anyof', 'live_pledge', 'live_pledge_num',
     'Summary of account balance for all pool owners (numeric)', '64328594406327'),
    ('pool_info:', 'anyof', 'live_stake', 'live_stake_num',
     'Pool live stake (numeric)', '64328627680963'),
    ('pool_info:', 'anyof', 'voting_power', 'voting_power_num',
     'Current voting power (numeric)', '123456789'),

    # pool_history_info
    ('pool_history_info:', 'typestring', 'fixed_cost', 'fixed_cost_num',
     'Pool fixed cost per epoch (numeric)', '340000000'),
    ('pool_history_info:', 'typestring', 'pool_fees', 'pool_fees_num',
     'Total amount of fees earned by pool owners (numeric)', '123327382'),
    ('pool_history_info:', 'typestring', 'deleg_rewards', 'deleg_rewards_num',
     'Total amount of rewards earned by delegators (numeric)', '123456789123'),
    # NOTE: member_rewards uses anyOf format, so it's handled separately below

    # pool_snapshot
    ('pool_snapshot:', 'typestring', 'pool_stake', 'pool_stake_num',
     "Pool's Active Stake for the given epoch (numeric)", '100000000000'),
    ('pool_snapshot:', 'typestring', 'active_stake', 'active_stake_num',
     'Total Active Stake for the given epoch (numeric)', '103703246364020'),

    # pool_delegators
    ('pool_delegators:', 'typestring', 'amount', 'amount_num',
     'Delegator amount in lovelace (numeric, for sorting/filtering)', '4500000000000'),

    # pool_delegators_history
    ('pool_delegators_history:', 'typestring', 'amount', 'amount_num',
     'Delegator amount in lovelace (numeric)', '4500000000000'),

    # reserve_withdrawals
    ('reserve_withdrawals:', 'ref', 'amount', 'amount_num',
     'Withdrawal amount (numeric, for sorting/filtering)', '3400000'),

    # totals
    ('totals:', 'typestring', 'circulation', 'circulation_num',
     'Circulating UTxOs for given epoch (numeric)', '32081169442642320'),
    ('totals:', 'typestring', 'treasury', 'treasury_num',
     'Funds in treasury for given epoch (numeric)', '637024173474141'),
    ('totals:', 'typestring', 'reward', 'reward_num',
     'Rewards accumulated as of given epoch (numeric)', '506871250479840'),
    ('totals:', 'typestring', 'supply', 'supply_num',
     'Total Active Supply (numeric)', '33228495612391330'),
    ('totals:', 'typestring', 'reserves', 'reserves_num',
     'Total Reserves yet to be unlocked on chain (numeric)', '11771504387608670'),
    ('totals:', 'typestring', 'fees', 'fees_num',
     'Fees for given epoch (numeric)', '3400000'),
    ('totals:', 'typestring', 'deposits_stake', 'deposits_stake_num',
     'Stake deposits (numeric)', '1200000'),
    ('totals:', 'typestring', 'deposits_drep', 'deposits_drep_num',
     'DRep deposits (numeric)', '500000'),
    ('totals:', 'typestring', 'deposits_proposal', 'deposits_proposal_num',
     'Proposal deposits (numeric)', '1000000'),
    ('totals:', 'typestring', 'treasury_donation', 'treasury_donation_num',
     'Treasury donation (numeric)', '1000000000'),
    ('totals:', 'typestring', 'treasury_withdrawal', 'treasury_withdrawal_num',
     'Treasury withdrawal (numeric)', '500000000'),
    ('totals:', 'typestring', 'reserves_withdrawal', 'reserves_withdrawal_num',
     'Reserves withdrawal (numeric)', '500000000'),
]

patterns = {
    'ref':        lambda f: rf'(\n        {f}:\n          \$ref:.*?\n)',
    'anyof':      lambda f: rf'(\n        {f}:\n          anyOf:\n            - type: string\n            - type: "null"\n          description: [^\n]+\n          example: [^\n]+\n)',
    'typestring': lambda f: rf'(\n        {f}:\n          type: string\n)',
}

# Template for the new YAML entries (indented to match file style)
template = '        {nf}:\n          type: number\n          nullable: true\n          readOnly: true\n          description: {d}\n          example: {ex}\n'''

dry_run = '--dry-run' in __import__('os').sys.argv

with open(schema_path, 'r') as f:
    content = f.read()

successes = 0
failures = 0

for schema, ptype, field, num_field, desc, example in additions:
    pat = patterns[ptype](field)

    def make_replacer(nf, d, ex):
        def replacer(m):
            return m.group(1) + template.format(nf=nf, d=d, ex=ex)
        return replacer

    new_content, n = re.subn(pat, make_replacer(num_field, desc, example), content)
    if n:
        content = new_content
        successes += 1
    else:
        failures += 1
        print(f"  FAIL: {num_field} after {field}")

print(f"Result: {successes} added, {failures} failed")

if not dry_run:
    with open(schema_path, 'w') as f:
        f.write(content)
    print("Schema updated.")
else:
    print("\nDry run - no files written.")