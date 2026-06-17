import pytest
from tests.helpers.requests import get_request


@pytest.fixture(scope="module")
def active_policy(local_url):
    """Fetch a policy_id that has associated assets (minting policy, not empty).
    Skips if policy_asset_list endpoint is not available (404 on some networks)."""
    resp = get_request(f"{local_url}/policy_asset_list")
    if resp.status_code == 404:
        pytest.skip("policy_asset_list endpoint not available on this network")
    assert resp.status_code == 200, f"policy_asset_list failed: {resp.status_code}"
    data = resp.json()
    assert len(data) > 0, "policy_asset_list returned no data"
    # Filter to policies that actually have assets minted
    for item in data:
        policy_id = item.get("policy_id", "")
        if not policy_id:
            continue
        # Check if it has any minting activity
        mints_resp = get_request(f"{local_url}/policy_asset_mints?_asset_policy={policy_id}")
        if mints_resp.status_code == 200 and len(mints_resp.json()) > 0:
            return policy_id
    # Fallback to first if none have mints (schema validation still useful)
    return data[0].get("policy_id", "")


def test_policy_asset_list_endpoint(api_schema, local_url):
    """Test GET /policy_asset_list - list assets by policy"""
    response = get_request(f"{local_url}/policy_asset_list")
    api_schema["/policy_asset_list"]["GET"].validate_response(response)
    assert response.status_code == 200
    assert len(response.json()) > 0


def test_policy_asset_info_endpoint(api_schema, local_url, active_policy):
    """Test GET /policy_asset_info - asset info by policy"""
    response = get_request(f"{local_url}/policy_asset_info?_asset_policy={active_policy}")
    api_schema["/policy_asset_info"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_policy_asset_addresses_endpoint(api_schema, local_url, active_policy):
    """Test GET /policy_asset_addresses - addresses holding policy assets"""
    response = get_request(f"{local_url}/policy_asset_addresses?_asset_policy={active_policy}")
    api_schema["/policy_asset_addresses"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_policy_asset_mints_endpoint(api_schema, local_url, active_policy):
    """Test GET /policy_asset_mints - minting transactions for policy assets"""
    response = get_request(f"{local_url}/policy_asset_mints?_asset_policy={active_policy}")
    api_schema["/policy_asset_mints"]["GET"].validate_response(response)
    assert response.status_code == 200