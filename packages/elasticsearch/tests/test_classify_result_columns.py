"""Pin Elasticsearch/OpenSearch chart-axis classification.

The connector demotes synthetic metadata columns (`_score`, `_index`,
`_type`) to IDENTIFIER on top of the SQL default — these are emitted
alongside `_source.*` fields and would otherwise sneak into chart axes
(numeric `_score` would peg as a metric).
"""

from __future__ import annotations

import pytest

from datalic_db_core import ColumnRole
from datalic_elasticsearch.connector import ElasticsearchConnector


@pytest.fixture
def connector():
    return ElasticsearchConnector.__new__(ElasticsearchConnector)


def test_score_demoted_to_identifier(connector):
    cols = [
        {"name": "name", "type": "string"},
        {"name": "_score", "type": "float"},
        {"name": "total", "type": "decimal"},
    ]
    roles = connector.classify_result_columns(cols, rows=[])
    assert roles == [ColumnRole.AXIS, ColumnRole.IDENTIFIER, ColumnRole.METRIC]


def test_index_and_type_demoted_to_identifier(connector):
    cols = [
        {"name": "_index", "type": "string"},
        {"name": "_type", "type": "string"},
        {"name": "name", "type": "string"},
    ]
    roles = connector.classify_result_columns(cols, rows=[])
    assert roles == [ColumnRole.IDENTIFIER, ColumnRole.IDENTIFIER, ColumnRole.AXIS]


def test_underscore_id_still_identifier_via_sql_default(connector):
    cols = [
        {"name": "_id", "type": "string"},
        {"name": "total", "type": "decimal"},
    ]
    roles = connector.classify_result_columns(cols, rows=[])
    assert roles == [ColumnRole.IDENTIFIER, ColumnRole.METRIC]
