import pytest
from tests.helpers.requests import get_request, post_request


@pytest.fixture(scope="module")
def asset_with_history(local_url):
    """Fetch an asset that has transaction history."""
    resp = get_request(f"{local_url}/asset_list")
    assert resp.status_code == 200, f"asset_list failed: {resp.status_code}"
    data = resp.json()
    assert len(data) > 0, "asset_list returned no data"
    for item in data:
        policy_id = item.get("policy_id", "")
        asset_name = item.get("asset_name", "")  # flat string, not nested
        if not policy_id or not asset_name:
            continue
        hist_resp = get_request(
            f"{local_url}/asset_history?_asset_policy={policy_id}&_asset_name={asset_name}"
        )
        if hist_resp.status_code == 200 and len(hist_resp.json()) > 0:
            return {"policy_id": policy_id, "asset_name": asset_name}
    # Fallback to first asset for schema validation
    first = data[0]
    return {"policy_id": first["policy_id"], "asset_name": first.get("asset_name", "")}


def test_asset_list_endpoint(api_schema, local_url):
    """Test GET /asset_list - list all native assets"""
    response = get_request(f"{local_url}/asset_list")
    api_schema["/asset_list"]["GET"].validate_response(response)
    assert response.status_code == 200
    assert len(response.json()) > 0


def test_asset_info_endpoint(api_schema, local_url, asset_with_history):
    """Test POST /asset_info - detailed asset info"""
    response = post_request(f"{local_url}/asset_info", {
        "_asset_policy": asset_with_history["policy_id"],
        "_asset_name": asset_with_history["asset_name"]
    })
    api_schema["/asset_info"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_asset_history_endpoint(api_schema, local_url, asset_with_history):
    """Test GET /asset_history - asset transaction history"""
    response = get_request(
        f"{local_url}/asset_history?_asset_policy={asset_with_history['policy_id']}&_asset_name={asset_with_history['asset_name']}"
    )
    api_schema["/asset_history"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_asset_summary_endpoint(api_schema, local_url, asset_with_history):
    """Test GET /asset_summary - asset supply summary"""
    response = get_request(
        f"{local_url}/asset_summary?_asset_policy={asset_with_history['policy_id']}&_asset_name={asset_with_history['asset_name']}"
    )
    api_schema["/asset_summary"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_asset_addresses_endpoint(api_schema, local_url, asset_with_history):
    """Test GET /asset_addresses - addresses holding the asset"""
    response = get_request(
        f"{local_url}/asset_addresses?_asset_policy={asset_with_history['policy_id']}&_asset_name={asset_with_history['asset_name']}"
    )
    api_schema["/asset_addresses"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_asset_nft_address_endpoint(api_schema, local_url, asset_with_history):
    """Test GET /asset_nft_address - NFT-specific holder address"""
    response = get_request(
        f"{local_url}/asset_nft_address?_asset_policy={asset_with_history['policy_id']}&_asset_name={asset_with_history['asset_name']}"
    )
    api_schema["/asset_nft_address"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_asset_utxos_endpoint(api_schema, local_url, asset_with_history):
    """Test POST /asset_utxos - UTXOs containing the asset.
    Skips if endpoint returns 404 (may not be available on all networks)."""
    response = post_request(f"{local_url}/asset_utxos", {
        "_asset_policy": asset_with_history["policy_id"],
        "_asset_name": asset_with_history["asset_name"]
    })
    if response.status_code == 404:
        pytest.skip("asset_utxos endpoint not available on this network")
    api_schema["/asset_utxos"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_asset_txs_endpoint(api_schema, local_url, asset_with_history):
    """Test GET /asset_txs - asset transactions"""
    response = get_request(
        f"{local_url}/asset_txs?_asset_policy={asset_with_history['policy_id']}&_asset_name={asset_with_history['asset_name']}"
    )
    api_schema["/asset_txs"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_asset_token_registry_endpoint(api_schema, local_url, asset_with_history):
    """Test GET /asset_token_registry - token metadata registry lookup.
    Skips if endpoint returns 404 (may not be available on all networks)."""
    response = get_request(
        f"{local_url}/asset_token_registry?_asset_policy={asset_with_history['policy_id']}&_asset_name={asset_with_history['asset_name']}"
    )
    if response.status_code == 404:
        pytest.skip("asset_token_registry endpoint not available on this network")
    api_schema["/asset_token_registry"]["GET"].validate_response(response)
    assert response.status_code == 200