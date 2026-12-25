"""A Firestore source can connect with a user's OAuth access token ("Sign in with
Google"), not only a service-account key or the machine's default login."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from datalic_firestore import FirestoreConnector


class _FakeAsyncClient:
    seen: dict = {}

    def __init__(self, project=None, credentials=None, database=None):
        _FakeAsyncClient.seen = {"project": project, "credentials": credentials, "database": database}


def test_access_token_builds_oauth_credentials():
    with patch("google.cloud.firestore_v1.async_client.AsyncClient", _FakeAsyncClient):
        FirestoreConnector({"project_id": "p1", "access_token": " ya29.tok "})._build_client()
    seen = _FakeAsyncClient.seen
    assert seen["project"] == "p1" and seen["database"] == "(default)"
    assert seen["credentials"].token == "ya29.tok"


def test_access_token_without_project_is_refused():
    """A bare user token carries no project; failing early beats an opaque API error."""
    with pytest.raises(ValueError, match="project_id"):
        FirestoreConnector({"access_token": "ya29.tok"})._build_client()


def test_no_credentials_means_default_login():
    with patch("google.cloud.firestore_v1.async_client.AsyncClient", _FakeAsyncClient):
        FirestoreConnector({"project_id": "p1"})._build_client()
    assert _FakeAsyncClient.seen["credentials"] is None
