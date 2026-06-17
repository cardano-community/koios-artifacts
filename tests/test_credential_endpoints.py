import pytest
from tests.helpers.requests import get_request, post_request


@pytest.fixture(scope="module")
def active_credential(local_url):
    """Fetch a staking credential with at least one UTXO."""
    resp = get_request(f"{local_url}/account_list")
    assert resp.status_code == 200
    for acct in resp.json():
        stake_addr = acct.get("stake_address", "")
        if not stake_addr or len(stake_addr) < 56:
            continue
        # Extract hex credential from bech32 stake address
        cred = stake_addr[-56:]
        utxos_resp = post_request(f"{local_url}/credential_utxos", {"_credential": cred})
        if utxos_resp.status_code == 200 and len(utxos_resp.json()) > 0:
            return cred
    pytest.skip("No credential with UTXOs found")


def test_credential_utxos_endpoint(api_schema, local_url, active_credential):
    """Test POST /credential_utxos - UTXOs at a credential"""
    response = post_request(f"{local_url}/credential_utxos", {"_credential": active_credential})
    api_schema["/credential_utxos"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_credential_txs_endpoint(api_schema, local_url, active_credential):
    """Test POST /credential_txs - transactions involving a credential"""
    response = post_request(f"{local_url}/credential_txs", {"_credential": active_credential})
    api_schema["/credential_txs"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_epoch_block_protocols_endpoint(api_schema, local_url):
    """Test GET /epoch_block_protocols - block protocol distribution per epoch.
    No prior data needed - queries current state."""
    response = get_request(f"{local_url}/epoch_block_protocols")
    api_schema["/epoch_block_protocols"]["GET"].validate_response(response)
    assert response.status_code == 200