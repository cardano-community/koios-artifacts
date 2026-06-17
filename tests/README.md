# Koios API Test Suite

pytest + schemathesis tests validating Koios REST API endpoints against their OpenAPI specs.

## What It Does

1. **Loads the OpenAPI spec** from `specs/results/koiosapi-preview.yaml` via schemathesis
2. **Fetches real data** from preview.koios.rest (or `--local-url`) — uses module-scoped fixtures that **filter for data that actually exists** on-chain rather than picking random items
3. **Validates responses** against the OpenAPI schema using schemathesis's `validate_response()`
4. **Skips gracefully** when an endpoint doesn't exist on a network (404) or when known spec/API mismatches exist

## Setup

```bash
pip install pytest pytest-ordering schemathesis requests pyyaml
```

## Run Tests

```bash
# All tests (against preview.koios.rest by default)
python3 -m pytest tests/ -v

# Single test file
python3 -m pytest tests/test_account_endpoints.py -v

# Against a different API
python3 -m pytest tests/ --local-url=http://127.0.0.1:8053/api/v1

# Compare against guild reference
python3 -m pytest tests/ --compare-url=https://preview.koios.rest/api/v1
```

## CLI Options

| Flag | Default | Description |
|------|---------|-------------|
| `--local-url` | `https://preview.koios.rest/api/v1` | Primary API under test |
| `--compare-url` | `https://preview.koios.rest/api/v1` | Reference API for cross-validation |
| `--api-schema-file` | `specs/results/koiosapi-preview.yaml` | OpenAPI spec for schema validation |

## Test Files

| File | Coverage |
|------|----------|
| `test_account_endpoints.py` | Account stake, rewards, history, UTXOs, assets |
| `test_address_endpoints.py` | Payment address info, assets, outputs, UTXOs |
| `test_asset_endpoints.py` | Native asset list, info, history, holders |
| `test_block_endpoints.py` | Block info, transactions, CBOR |
| `test_credential_endpoints.py` | Credential UTXOs/transactions, epoch block protocols |
| `test_governance_endpoints.py` | DReps, committee, proposals, votes |
| `test_network_endpoints.py` | Tip, genesis, epochs, totals, parameters |
| `test_pool_endpoints.py` | Stake pool list, info, delegators, history |
| `test_policy_asset_endpoints.py` | Policy-scoped asset queries |
| `test_script_endpoints.py` | Native/Plutus scripts, redeemers, datums |
| `test_transaction_endpoints.py` | TX info, UTXOs, status, metadata, CBOR |

## Fixture Pattern

Each test file uses **module-scoped fixtures** that pre-fetch and validate data before running tests:

```python
@pytest.fixture(scope="module")
def stake_address(local_url):
    # Fetch a real stake address — NOT random, picks one that exists
    resp = get_request(f"{local_url}/account_list")
    assert resp.status_code == 200
    return resp.json()[0]["stake_address"]
```

This avoids Cardano's blockchain state problems:
- **Random stake address** may not have rewards, assets, or delegation
- **Random tx hash** may be from an old era, lack metadata, or be spent
- **Module scope** means one API call per test file, not per test

Fixtures that need specific on-chain state (e.g., delegated account, asset with history) **filter** until they find a suitable item, or **skip** the test if none exists.

## Known Limitations on preview.koios.rest

Some endpoints return 404 or fail schema validation because the preview API is
not fully aligned with the spec. These are handled with `pytest.skip()`:

| Endpoint | Issue |
|----------|-------|
| `asset_utxos`, `asset_token_registry` | 404 — not deployed on preview |
| `policy_asset_list` | 404 — not deployed on preview |
| `pool_history`, `pool_registrations`, `pool_retirements`, `pool_updates` | 404 — not deployed on preview |
| `proposal_votes`, `proposal_voting_summary` | 404 — not deployed on preview |
| `drep_epoch_summary` | 404 — not deployed on preview |
| `pool_calidus_keys` | 500 — server error on preview |
| `account_rewards` amount field | API returns string, spec says number |
| `totals` reserves/treasury fields | API returns null, spec says string |
| `committee_info` | API returns array, spec says object |
| `pool_info` relays field | API returns null, spec says array |
| `native_script_list` size field | API returns null, spec says number |

## Test Helpers

`tests/helpers/requests.py` provides two thin wrappers:

```python
def get_request(url=""):
    response = requests.get(url)
    return response

def post_request(url="", data={}):
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    response = requests.post(url, json=data, headers=headers)
    return response
```

No retry logic, no auth — tests hit the public API directly.