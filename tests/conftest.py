#!/usr/bin/env python3
import os
import pytest
import schemathesis

# Absolute path to the repo root (parent of tests/)
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def pytest_addoption(parser):
    parser.addoption(
        "--local-url", action="store", default="http://127.0.0.1:8053/api/v1"
    )
    parser.addoption(
        "--compare-url", action="store", default="https://preview.koios.rest/api/v1"
    )
    parser.addoption(
        "--api-schema-file",
        action="store",
        default=os.path.join(REPO_ROOT, "specs/results/koiosapi-preview.yaml"),
    )


@pytest.fixture(scope="session")
def local_url(request):
    return request.config.getoption("--local-url")


@pytest.fixture(scope="session")
def compare_url(request):
    return request.config.getoption("--compare-url")


@pytest.fixture(scope="session")
def api_schema(request):
    schema = schemathesis.openapi.from_path(request.config.getoption("--api-schema-file"))
    return schema