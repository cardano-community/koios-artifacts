import pytest
from tests.helpers.requests import get_request, post_request


@pytest.fixture(scope="module")
def payment_address(local_url):
    """Fetch a real payment address from the API."""
    resp = get_request(f"{local_url}/address_list")
    assert resp.status_code == 200, f"address_list failed: {resp.status_code}"
    data = resp.json()
    assert len(data) > 0, "address_list returned no data"
    return data[0]["address"]


def test_address_list_endpoint(api_schema, local_url):
    """Test GET /address_list - list known payment addresses"""
    response = get_request(f"{local_url}/address_list")
    api_schema["/address_list"]["GET"].validate_response(response)
    assert response.status_code == 200
    assert len(response.json()) > 0


def test_address_info_endpoint(api_schema, local_url, payment_address):
    """Test POST /address_info - detailed address info"""
    response = post_request(f"{local_url}/address_info", {"_addresses": [payment_address]})
    api_schema["/address_info"]["POST"].validate_response(response)
    assert response.status_code == 200
    data = response.json()
    assert len(data) > 0
    assert data[0]["address"] == payment_address


def test_address_assets_endpoint(api_schema, local_url, payment_address):
    """Test POST /address_assets - assets at address"""
    response = post_request(f"{local_url}/address_assets", {"_addresses": [payment_address]})
    api_schema["/address_assets"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_address_outputs_endpoint(api_schema, local_url, payment_address):
    """Test POST /address_outputs - transaction outputs to address"""
    response = post_request(f"{local_url}/address_outputs", {"_addresses": [payment_address]})
    api_schema["/address_outputs"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_address_txs_endpoint(api_schema, local_url, payment_address):
    """Test POST /address_txs - transactions involving address"""
    response = post_request(f"{local_url}/address_txs", {"_addresses": [payment_address]})
    api_schema["/address_txs"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_address_utxos_endpoint(api_schema, local_url, payment_address):
    """Test POST /address_utxos - UTXOs at address"""
    response = post_request(f"{local_url}/address_utxos", {"_addresses": [payment_address]})
    api_schema["/address_utxos"]["POST"].validate_response(response)
    assert response.status_code == 200