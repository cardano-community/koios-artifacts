import pytest
from tests.helpers.requests import get_request, post_request


@pytest.fixture(scope="module")
def recent_block(local_url):
    """Fetch a recent block hash from /blocks (returns up to 1000 blocks)."""
    resp = get_request(f"{local_url}/blocks")
    if resp.status_code != 200 or not resp.json():
        pytest.skip("Cannot fetch blocks")
    # Use the most recent block (first in list)
    return resp.json()[0]["hash"]


def test_blocks_endpoint(api_schema, local_url):
    """Test GET /blocks - list recent blocks.
    Note: preview API returns first 1000 blocks by default; _limit param not supported."""
    response = get_request(f"{local_url}/blocks")
    api_schema["/blocks"]["GET"].validate_response(response)
    assert response.status_code == 200
    assert len(response.json()) > 0


def test_block_info_endpoint(api_schema, local_url, recent_block):
    """Test POST /block_info - detailed block info"""
    response = post_request(f"{local_url}/block_info", {"_block_hashes": [recent_block]})
    api_schema["/block_info"]["POST"].validate_response(response)
    assert response.status_code == 200
    data = response.json()
    assert len(data) > 0
    assert data[0]["hash"] == recent_block


def test_block_txs_endpoint(api_schema, local_url, recent_block):
    """Test POST /block_txs - transactions in block"""
    response = post_request(f"{local_url}/block_txs", {"_block_hashes": [recent_block]})
    api_schema["/block_txs"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_block_tx_info_endpoint(api_schema, local_url, recent_block):
    """Test POST /block_tx_info - detailed transaction info for block"""
    response = post_request(f"{local_url}/block_tx_info", {"_block_hashes": [recent_block]})
    api_schema["/block_tx_info"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_block_tx_cbor_endpoint(api_schema, local_url, recent_block):
    """Test POST /block_tx_cbor - CBOR for transactions in block"""
    response = post_request(f"{local_url}/block_tx_cbor", {"_block_hashes": [recent_block]})
    api_schema["/block_tx_cbor"]["POST"].validate_response(response)
    assert response.status_code == 200