"""Pin chart-axis classification — uses the SQL default verbatim.

Exhaustive matrix lives in `datalic-db-core/tests/test_charting.py`;
this file pins the connector exposes the method so a refactor that
drops it fails the contract.
"""

from __future__ import annotations

import pytest

from datalic_db_core import ColumnRole
from datalic_clickhouse.connector import ClickHouseConnector


@pytest.fixture
def connector():
    # `__new__` skips `__init__` — we don't want to open a connection
    # for a pure-function classification test.
    return ClickHouseConnector.__new__(ClickHouseConnector)


def test_method_present_and_delegates_to_sql_default(connector):
    cols = [
        {"name": "id", "type": "integer"},
        {"name": "status", "type": "string"},
        {"name": "total", "type": "decimal"},
    ]
    roles = connector.classify_result_columns(cols, rows=[])
    assert roles == [ColumnRole.IDENTIFIER, ColumnRole.AXIS, ColumnRole.METRIC]


def test_grouped_query_status_plus_total(connector):
    cols = [
        {"name": "status", "type": "string"},
        {"name": "total_revenue", "type": "decimal"},
    ]
    roles = connector.classify_result_columns(cols, rows=[])
    assert roles == [ColumnRole.AXIS, ColumnRole.METRIC]
