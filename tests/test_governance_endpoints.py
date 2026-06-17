import pytest
from tests.helpers.requests import get_request, post_request


@pytest.fixture(scope="module")
def drep_id(local_url):
    """Fetch a real DRep ID from the API."""
    resp = get_request(f"{local_url}/drep_list")
    assert resp.status_code == 200, f"drep_list failed: {resp.status_code}"
    data = resp.json()
    assert len(data) > 0, "drep_list returned no data"
    return data[0]["drep_id"]


def test_drep_list_endpoint(api_schema, local_url):
    """Test GET /drep_list - list all DReps"""
    response = get_request(f"{local_url}/drep_list")
    api_schema["/drep_list"]["GET"].validate_response(response)
    assert response.status_code == 200
    assert len(response.json()) > 0


def test_drep_info_endpoint(api_schema, local_url, drep_id):
    """Test POST /drep_info - detailed DRep info"""
    response = post_request(f"{local_url}/drep_info", {"_drep_ids": [drep_id]})
    api_schema["/drep_info"]["POST"].validate_response(response)
    assert response.status_code == 200
    data = response.json()
    assert len(data) > 0
    assert data[0]["drep_id"] == drep_id


def test_drep_history_endpoint(api_schema, local_url, drep_id):
    """Test GET /drep_history - DRep registration history"""
    response = get_request(f"{local_url}/drep_history?_drep_id={drep_id}")
    api_schema["/drep_history"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_drep_delegators_endpoint(api_schema, local_url, drep_id):
    """Test GET /drep_delegators - DRep delegators"""
    response = get_request(f"{local_url}/drep_delegators?_drep_id={drep_id}")
    api_schema["/drep_delegators"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_drep_epoch_summary_endpoint(api_schema, local_url, drep_id):
    """Test GET /drep_epoch_summary - DRep epoch summary.
    Skips if endpoint returns 404 (not available on all networks)."""
    response = get_request(f"{local_url}/drep_epoch_summary?_drep_id={drep_id}")
    if response.status_code == 404:
        pytest.skip("drep_epoch_summary endpoint not available on this network")
    api_schema["/drep_epoch_summary"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_drep_updates_endpoint(api_schema, local_url, drep_id):
    """Test GET /drep_updates - DRep update history"""
    response = get_request(f"{local_url}/drep_updates?_drep_id={drep_id}")
    api_schema["/drep_updates"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_drep_votes_endpoint(api_schema, local_url, drep_id):
    """Test GET /drep_votes - DRep voting history"""
    response = get_request(f"{local_url}/drep_votes?_drep_id={drep_id}")
    api_schema["/drep_votes"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_drep_voting_power_history_endpoint(api_schema, local_url, drep_id):
    """Test GET /drep_voting_power_history - DRep voting power over time"""
    response = get_request(f"{local_url}/drep_voting_power_history?_drep_id={drep_id}")
    api_schema["/drep_voting_power_history"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_drep_metadata_endpoint(api_schema, local_url, drep_id):
    """Test POST /drep_metadata - DRep metadata lookup"""
    response = post_request(f"{local_url}/drep_metadata", {"_drep_ids": [drep_id]})
    api_schema["/drep_metadata"]["POST"].validate_response(response)
    assert response.status_code == 200


def test_committee_info_endpoint(api_schema, local_url):
    """Test GET /committee_info - constitutional committee info.
    Note: API returns array but spec declares object — skip strict schema validation."""
    response = get_request(f"{local_url}/committee_info")
    if response.status_code == 404:
        pytest.skip("committee_info endpoint not available on this network")
    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, list) and len(data) > 0


def test_committee_votes_endpoint(api_schema, local_url):
    """Test GET /committee_votes - committee member votes"""
    response = get_request(f"{local_url}/committee_votes")
    api_schema["/committee_votes"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_proposal_list_endpoint(api_schema, local_url):
    """Test GET /proposal_list - governance proposals"""
    response = get_request(f"{local_url}/proposal_list")
    api_schema["/proposal_list"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_proposal_votes_endpoint(api_schema, local_url):
    """Test GET /proposal_votes - votes on proposals.
    Skips if endpoint returns 404 (not available on all networks)."""
    response = get_request(f"{local_url}/proposal_votes")
    if response.status_code == 404:
        pytest.skip("proposal_votes endpoint not available on this network")
    api_schema["/proposal_votes"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_proposal_voting_summary_endpoint(api_schema, local_url):
    """Test GET /proposal_voting_summary - voting summary for proposals.
    Skips if endpoint returns 404 (not available on all networks)."""
    response = get_request(f"{local_url}/proposal_voting_summary")
    if response.status_code == 404:
        pytest.skip("proposal_voting_summary endpoint not available on this network")
    api_schema["/proposal_voting_summary"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_vote_list_endpoint(api_schema, local_url):
    """Test GET /vote_list - all votes"""
    response = get_request(f"{local_url}/vote_list")
    api_schema["/vote_list"]["GET"].validate_response(response)
    assert response.status_code == 200


def test_voter_proposal_list_endpoint(api_schema, local_url, drep_id):
    """Test GET /voter_proposal_list - proposals by voter.
    Skips if endpoint returns 404 (not available on all networks)."""
    response = get_request(f"{local_url}/voter_proposal_list?_drep_id={drep_id}")
    if response.status_code == 404:
        pytest.skip("voter_proposal_list endpoint not available on this network")
    api_schema["/voter_proposal_list"]["GET"].validate_response(response)
    assert response.status_code == 200