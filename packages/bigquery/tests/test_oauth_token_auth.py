"""A BigQuery source can connect with a user's OAuth access token ("Sign in with Google"),
not only a service-account key or the machine's default login."""

import asyncio
from unittest.mock import patch

from datalic_bigquery.connector import BigQueryConnector


def test_access_token_builds_oauth_credentials():
    seen = {}

    class FakeClient:
        def __init__(self, project=None, credentials=None, location=None):
            seen["project"], seen["credentials"] = project, credentials

    with patch("datalic_bigquery.connector.bigquery.Client", FakeClient):
        c = BigQueryConnector({"project": "p1", "access_token": " ya29.token "})
        asyncio.run(c.connect())
    assert seen["project"] == "p1"
    assert seen["credentials"].token == "ya29.token"


def test_no_credentials_means_default_login():
    seen = {}

    class FakeClient:
        def __init__(self, project=None, credentials=None, location=None):
            seen["credentials"] = credentials

    with patch("datalic_bigquery.connector.bigquery.Client", FakeClient):
        asyncio.run(BigQueryConnector({"project": "p1"}).connect())
    assert seen["credentials"] is None
