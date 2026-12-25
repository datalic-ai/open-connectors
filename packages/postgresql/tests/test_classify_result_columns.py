"""Pin Postgres's chart-axis classification — uses the SQL default verbatim.

The exhaustive matrix lives in `datalic-db-core/tests/test_charting.py`.
This file just confirms the PG connector exposes the method and that it
delegates correctly, so a future PG-specific override (e.g. hiding
`tableoid` / `xmin` / `ctid`) won't accidentally bypass the contract.
"""

from __future__ import annotations

import pytest

from datalic_db_core import ColumnRole
from datalic_postgresql.connector import PostgreSQLConnector


@pytest.fixture
def connector() -> PostgreSQLConnector:
    return PostgreSQLConnector(config={"host": "localhost", "database": "test"})


def test_method_present_and_delegates_to_sql_default(connector):
    """`SELECT id, status, total FROM orders` → IDENTIFIER + AXIS + METRIC.
    Same answer the SQL default produces; pinned here so a refactor
    that drops the method on PG fails this test."""
    cols = [
        {"name": "id", "type": "integer"},
        {"name": "status", "type": "string"},
        {"name": "total", "type": "decimal"},
    ]
    roles = connector.classify_result_columns(cols, rows=[])
    assert roles == [ColumnRole.IDENTIFIER, ColumnRole.AXIS, ColumnRole.METRIC]


def test_grouped_query_status_plus_total(connector):
    """`SELECT status, SUM(amount) FROM orders GROUP BY status` — the
    GROUP BY column keeps its original name (not `_id`), so the SQL
    default classifies it as AXIS without any PG-specific tweak."""
    cols = [
        {"name": "status", "type": "string"},
        {"name": "total_revenue", "type": "decimal"},
    ]
    roles = connector.classify_result_columns(cols, rows=[])
    assert roles == [ColumnRole.AXIS, ColumnRole.METRIC]
