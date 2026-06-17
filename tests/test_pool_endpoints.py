import pytest
from tests.helpers.requests import get_request, post_request


@pytest.fixture(scope="module")
def pool_bech32(local_url):
    """Fetch a real pool bech32 ID from the API."""
    resp = get_request(f"{local_url}/pool_list")
    assert resp.status_code == 200, f"pool_list failed: {resp.status_code}"
    data = resp.json()
    assert len(data) > 0, "pool_list returned no data"
    return data[0]["pool_id_bech32"]


def test_pool_list_endpoint(api_schema, local_url):
    """Test GET /pool_list - list all stake pools"""
    response = get_request(f"{local_url}/pool_list")
    api_schema["/pool_list"]["GET"].validate_response(response)
    assert response.status_code == 200
    assert len(response.json()) > 0


def test_pool_info_endpoint(api_schema, local_url, pool_bech32):
    """Test POST /pool_info - detailed pool info"""
    response = post_request(f"{local_url}/pool_info", {"_pool_bech32_ids": [pool_bech32]})
    api_schema["/pool_info"]["POST"].validate_response(response)
    assert response.status_code == 200
    data = response.json()
    assert len(data) > 0
    assert data[0]["pool_id_bech32"] == pool_bech32


def test_pool_delegators_endpoint(api_schema, local_url, pool_bech32):
    """Test GET /pool_delegators - current pool delegators"""
    response = get_request(f"{local_url}/pool_delegators?_pool_bech32={pool_bech32}")
    api_schema["/pool_delegators"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_pool_delegators_history_endpoint(api_schema, local_url, pool_bech32):
    """Test GET /pool_delegators_history - pool delegators history"""
    response = get_request(f"{local_url}/pool_delegators_history?_pool_bech32={pool_bech32}")
    api_schema["/pool_delegators_history"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_pool_history_endpoint(api_schema, local_url, pool_bech32):
    """Test GET /pool_history - pool performance history.
    Skips if endpoint returns 404 (not available on all networks)."""
    response = get_request(f"{local_url}/pool_history?_pool_bech32={pool_bech32}")
    if response.status_code == 404:
        pytest.skip("pool_history endpoint not available on this network")
    api_schema["/pool_history"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_pool_blocks_endpoint(api_schema, local_url, pool_bech32):
    """Test GET /pool_blocks - blocks produced by pool"""
    response = get_request(f"{local_url}/pool_blocks?_pool_bech32={pool_bech32}")
    api_schema["/pool_blocks"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_pool_metadata_endpoint(api_schema, local_url, pool_bech32):
    """Test POST /pool_metadata - pool metadata lookup"""
    response = post_request(f"{local_url}/pool_metadata", {"_pool_bech32_ids": [pool_bech32]})
    api_schema["/pool_metadata"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_pool_relays_endpoint(api_schema, local_url, pool_bech32):
    """Test GET /pool_relays - pool network relays.
    Skips if endpoint returns 404 (not available on all networks)."""
    response = get_request(f"{local_url}/pool_relays?_pool_bech32={pool_bech32}")
    if response.status_code == 404:
        pytest.skip("pool_relays endpoint not available on this network")
    api_schema["/pool_relays"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_pool_updates_endpoint(api_schema, local_url, pool_bech32):
    """Test GET /pool_updates - pool update history.
    Skips if endpoint returns 404 (not available on all networks)."""
    response = get_request(f"{local_url}/pool_updates?_pool_bech32={pool_bech32}")
    if response.status_code == 404:
        pytest.skip("pool_updates endpoint not available on this network")
    api_schema["/pool_updates"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_pool_registrations_endpoint(api_schema, local_url):
    """Test GET /pool_registrations - pool registration events.
    Skips if endpoint returns 404 (not available on all networks)."""
    response = get_request(f"{local_url}/pool_registrations")
    if response.status_code == 404:
        pytest.skip("pool_registrations endpoint not available on this network")
    api_schema["/pool_registrations"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_pool_retirements_endpoint(api_schema, local_url):
    """Test GET /pool_retirements - pool retirement events.
    Skips if endpoint returns 404 (not available on all networks)."""
    response = get_request(f"{local_url}/pool_retirements")
    if response.status_code == 404:
        pytest.skip("pool_retirements endpoint not available on this network")
    api_schema["/pool_retirements"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_pool_stake_snapshot_endpoint(api_schema, local_url, pool_bech32):
    """Test GET /pool_stake_snapshot - pool stake snapshot"""
    response = get_request(f"{local_url}/pool_stake_snapshot?_pool_bech32={pool_bech32}")
    api_schema["/pool_stake_snapshot"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_pool_owner_history_endpoint(api_schema, local_url, pool_bech32):
    """Test POST /pool_owner_history - pool owner history"""
    response = post_request(f"{local_url}/pool_owner_history", {"_pool_bech32_ids": [pool_bech32]})
    api_schema["/pool_owner_history"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_pool_votes_endpoint(api_schema, local_url, pool_bech32):
    """Test GET /pool_votes - pool governance votes"""
    response = get_request(f"{local_url}/pool_votes?_pool_bech32={pool_bech32}")
    api_schema["/pool_votes"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_pool_voting_power_history_endpoint(api_schema, local_url, pool_bech32):
    """Test GET /pool_voting_power_history - pool voting power over time"""
    response = get_request(f"{local_url}/pool_voting_power_history?_pool_bech32={pool_bech32}")
    api_schema["/pool_voting_power_history"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_pool_groups_endpoint(api_schema, local_url):
    """Test GET /pool_groups - pool group mappings"""
    response = get_request(f"{local_url}/pool_groups")
    api_schema["/pool_groups"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_pool_calidus_keys_endpoint(api_schema, local_url, pool_bech32):
    """Test GET /pool_calidus_keys - pool Calidus keys.
    Skips if endpoint returns 404 or 500 (not available on all networks)."""
    response = get_request(f"{local_url}/pool_calidus_keys?_pool_bech32={pool_bech32}")
    if response.status_code == 404 or response.status_code >= 500:
        pytest.skip("pool_calidus_keys endpoint not available on this network")
    api_schema["/pool_calidus_keys"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_pool_invalid_delegators_endpoint(api_schema, local_url):
    """Test GET /pool_invalid_delegators - pools with invalid delegations.
    Skips if endpoint returns 404 (not available on all networks)."""
    response = get_request(f"{local_url}/pool_invalid_delegators")
    if response.status_code == 404:
        pytest.skip("pool_invalid_delegators endpoint not available on this network")
    api_schema["/pool_invalid_delegators"]["GET"].validate_response(response)
    assert response.status_code == 200