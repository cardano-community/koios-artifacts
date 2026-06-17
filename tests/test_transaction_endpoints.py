import pytest
from tests.helpers.requests import get_request, post_request


@pytest.fixture(scope="module")
def confirmed_tx(local_url):
    """Find a confirmed (finalized) transaction that won't change.
    Gets a tx hash from account_txs for a known stake address — historical
    txs (epochs in the past) are finalized and immutable on Cardano."""
    list_resp = get_request(f"{local_url}/account_list")
    if list_resp.status_code != 200 or not list_resp.json():
        pytest.skip("Cannot fetch account_list")
    stake_addr = list_resp.json()[0].get("stake_address", "")
    if not stake_addr:
        pytest.skip("No stake address in account_list")

    txs_resp = get_request(f"{local_url}/account_txs?_stake_address={stake_addr}")
    if txs_resp.status_code != 200 or not txs_resp.json():
        pytest.skip("Cannot fetch account_txs")
    tx_hash = txs_resp.json()[0].get("tx_hash", "")
    if not tx_hash:
        pytest.skip("No tx_hash in account_txs response")
    return tx_hash


@pytest.fixture(scope="module")
def current_epoch(local_url):
    """Get current epoch number."""
    tip_resp = get_request(f"{local_url}/tip")
    if tip_resp.status_code == 200:
        return tip_resp.json()[0].get("epoch_no", 0)
    return 0


def test_tx_info_endpoint(api_schema, local_url, confirmed_tx):
    """Test POST /tx_info - detailed transaction info"""
    response = post_request(f"{local_url}/tx_info", {"_tx_hashes": [confirmed_tx]})
    api_schema["/tx_info"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_tx_utxos_endpoint(api_schema, local_url, confirmed_tx):
    """Test POST /tx_utxos - transaction UTXOs"""
    response = post_request(f"{local_url}/tx_utxos", {"_tx_hashes": [confirmed_tx]})
    api_schema["/tx_utxos"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_tx_status_endpoint(api_schema, local_url, confirmed_tx):
    """Test POST /tx_status - transaction status"""
    response = post_request(f"{local_url}/tx_status", {"_tx_hashes": [confirmed_tx]})
    api_schema["/tx_status"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_tx_cbor_endpoint(api_schema, local_url, confirmed_tx):
    """Test POST /tx_cbor - transaction CBOR"""
    response = post_request(f"{local_url}/tx_cbor", {"_tx_hashes": [confirmed_tx]})
    api_schema["/tx_cbor"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_tx_metadata_endpoint(api_schema, local_url, confirmed_tx):
    """Test POST /tx_metadata - transaction metadata"""
    response = post_request(f"{local_url}/tx_metadata", {"_tx_hashes": [confirmed_tx]})
    api_schema["/tx_metadata"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_tx_metalabels_endpoint(api_schema, local_url):
    """Test GET /tx_metalabels - transaction metadata labels"""
    response = get_request(f"{local_url}/tx_metalabels")
    api_schema["/tx_metalabels"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_tx_by_metalabel_endpoint(api_schema, local_url):
    """Test GET /tx_by_metalabel - transactions by metadata label"""
    response = get_request(f"{local_url}/tx_by_metalabel?_label=1")
    api_schema["/tx_by_metalabel"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_utxo_info_endpoint(api_schema, local_url, confirmed_tx):
    """Test POST /utxo_info - UTXO information for a known tx output."""
    # Get the UTXOs from the confirmed tx to use as reference
    utxos_resp = post_request(f"{local_url}/tx_utxos", {"_tx_hashes": [confirmed_tx]})
    if utxos_resp.status_code != 200 or not utxos_resp.json():
        pytest.skip("Cannot get UTXOs from confirmed tx for reference")
    utxo = utxos_resp.json()[0]
    # Use first output's tx_hash + tx_index as the UTXO reference
    outputs = utxo.get("outputs", [])
    if not outputs:
        pytest.skip("No outputs in tx_utxos response")
    out = outputs[0]
    response = post_request(f"{local_url}/utxo_info", {
        "_utxo_refs": [f"{out['tx_hash']}#{out['tx_index']}"]
    })
    api_schema["/utxo_info"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_tx_outs_epoch_endpoint(api_schema, local_url, current_epoch):
    """Test GET /tx_outs_epoch - transaction outputs per epoch"""
    response = get_request(f"{local_url}/tx_outs_epoch?_epoch_no={current_epoch}")
    api_schema["/tx_outs_epoch"]["GET"].validate_response(response)
    assert response.status_code == 200