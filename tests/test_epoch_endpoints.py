import pytest
from tests.helpers.requests import get_request


@pytest.fixture(scope="module")
def current_epoch(local_url):
    """Fetch the current epoch number."""
    resp = get_request(f"{local_url}/tip")
    if resp.status_code == 200:
        return resp.json()[0].get("epoch_no", 0)
    return 0


def test_epoch_params_endpoint(api_schema, local_url, current_epoch):
    """Test GET /epoch_params - protocol params at specific epoch"""
    response = get_request(f"{local_url}/epoch_params?_epoch_no={current_epoch}")
    api_schema["/epoch_params"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_epoch_block_protocols_endpoint(api_schema, local_url):
    """Test GET /epoch_block_protocols - block distribution by protocol"""
    response = get_request(f"{local_url}/epoch_block_protocols")
    api_schema["/epoch_block_protocols"]["GET"].validate_response(response)
    assert response.status_code == 200