import pytest
from tests.helpers.requests import get_request


def test_tip_endpoint(api_schema, local_url):
    """Test GET /tip - blockchain tip"""
    response = get_request(f"{local_url}/tip")
    api_schema["/tip"]["GET"].validate_response(response)
    assert response.status_code == 200
    data = response.json()
    assert len(data) == 1
    assert "epoch_no" in data[0]
    assert "block_no" in data[0]


def test_genesis_endpoint(api_schema, local_url):
    """Test GET /genesis - genesis block parameters"""
    response = get_request(f"{local_url}/genesis")
    api_schema["/genesis"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_totals_endpoint(api_schema, local_url):
    """Test GET /totals - epoch totals"""
    response = get_request(f"{local_url}/totals")
    api_schema["/totals"]["GET"].validate_response(response)
    assert response.status_code == 200
    assert len(response.json()) > 0


def test_epoch_info_endpoint(api_schema, local_url):
    """Test GET /epoch_info - epoch information"""
    response = get_request(f"{local_url}/epoch_info")
    api_schema["/epoch_info"]["GET"].validate_response(response)
    assert response.status_code == 200
    assert len(response.json()) > 0


def test_epoch_params_endpoint(api_schema, local_url):
    """Test GET /epoch_params - epoch protocol parameters"""
    response = get_request(f"{local_url}/epoch_params")
    api_schema["/epoch_params"]["GET"].validate_response(response)
    assert response.status_code == 200
    assert len(response.json()) > 0


def test_era_summaries_endpoint(api_schema, local_url):
    """Test GET /era_summaries - blockchain era summaries"""
    response = get_request(f"{local_url}/era_summaries")
    api_schema["/era_summaries"]["GET"].validate_response(response)
    assert response.status_code == 200
    assert len(response.json()) == 1


def test_blocks_endpoint(api_schema, local_url):
    """Test GET /blocks - recent blocks"""
    response = get_request(f"{local_url}/blocks?_limit=5")
    api_schema["/blocks"]["GET"].validate_response(response)
    assert response.status_code == 200
    assert len(response.json()) > 0


def test_cli_protocol_params_endpoint(api_schema, local_url):
    """Test GET /cli_protocol_params - CLI-friendly protocol params"""
    response = get_request(f"{local_url}/cli_protocol_params")
    api_schema["/cli_protocol_params"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_param_updates_endpoint(api_schema, local_url):
    """Test GET /param_updates - protocol parameter updates"""
    response = get_request(f"{local_url}/param_updates")
    api_schema["/param_updates"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_reserve_withdrawals_endpoint(api_schema, local_url):
    """Test GET /reserve_withdrawals - reserve withdrawals"""
    response = get_request(f"{local_url}/reserve_withdrawals")
    api_schema["/reserve_withdrawals"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_treasury_withdrawals_endpoint(api_schema, local_url):
    """Test GET /treasury_withdrawals - treasury withdrawals"""
    response = get_request(f"{local_url}/treasury_withdrawals")
    api_schema["/treasury_withdrawals"]["GET"].validate_response(response)
    assert response.status_code == 200