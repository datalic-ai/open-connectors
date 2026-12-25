"""DDB-1 — DynamoDB enforce_read_only tests."""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_dynamodb import DynamoDBConnector


def _conn():
    return DynamoDBConnector({"region": "us-east-1", "access_key_id": "k", "secret_access_key": "s"})


class TestWriteMethods:
    @pytest.mark.parametrize("method", [
        "PutItem", "UpdateItem", "DeleteItem",
        "BatchWriteItem", "TransactWriteItems",
    ])
    def test_blocked(self, method: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only({"method": method, "args": {}})


class TestAdminDDL:
    @pytest.mark.parametrize("method", [
        "CreateTable", "DeleteTable", "UpdateTable",
        "RestoreTableFromBackup", "RestoreTableToPointInTime",
        "UpdateTimeToLive", "UpdateContinuousBackups",
        "TagResource", "UntagResource",
    ])
    def test_blocked(self, method: str) -> None:
        """Admin DDL always blocked."""
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only({"method": method, "args": {}})


class TestPartiQL:
    @pytest.mark.parametrize("stmt", [
        "INSERT INTO Music VALUE {'Artist': 'Acme'}",
        "UPDATE Music SET Year = 2024 WHERE Artist = 'Acme'",
        "DELETE FROM Music WHERE Artist = 'Acme'",
    ])
    def test_partiql_destructive_blocked(self, stmt: str) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only({"statement": stmt})

    def test_partiql_string_input_blocked(self) -> None:
        with pytest.raises(ReadOnlyViolationError):
            _conn().enforce_read_only("DELETE FROM t WHERE id = 1")


class TestAllowedReads:
    @pytest.mark.parametrize("method", [
        "GetItem", "BatchGetItem", "Query", "Scan",
        "DescribeTable", "ListTables",
        "DescribeContinuousBackups", "DescribeTimeToLive",
    ])
    def test_allowed(self, method: str) -> None:
        _conn().enforce_read_only({"method": method, "args": {}})

    def test_partiql_select_allowed(self) -> None:
        _conn().enforce_read_only("SELECT * FROM Music WHERE Artist = 'Acme'")
