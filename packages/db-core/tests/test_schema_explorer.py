"""Tests for SchemaExplorer.explore().

Pins the contract that ``list_tables`` items — which connectors return as
``{name, schema, fully_qualified}`` mappings (or bare strings on older
drivers) — are normalized to the bare name before being stored on
``TableInfo.name`` and before being passed to ``describe_table``.
"""

import pytest

from datalic_db_core.models import ColumnInfo, SchemaResponse
from datalic_db_core.registry import ConnectorRegistry
from datalic_db_core.schema_explorer import SchemaExplorer


class _MappingListTablesConnector:
    """Fake connector mimicking the search/per-DB drivers whose
    ``list_tables`` returns ``{name, schema, fully_qualified}`` mappings
    (Elasticsearch, the SQL drivers post-contract-change).

    Records every value ``describe_table`` is called with so a test can
    assert it received a bare name string, never a mapping.
    """

    database_type = "fake_mapping_lt"

    def __init__(self, config=None):
        self.config = config or {}
        self.described_with: list = []

    async def connect(self) -> None:
        pass

    async def disconnect(self) -> None:
        pass

    async def test_connection(self) -> bool:
        return True

    async def list_tables(self, schema=None):
        return [
            {"name": "orders", "schema": None, "fully_qualified": "orders"},
            {"name": "users", "schema": None, "fully_qualified": "users"},
        ]

    async def describe_table(self, table, schema=None) -> SchemaResponse:
        # Capture the argument so the test can prove it's a bare string.
        self.described_with.append(table)
        return SchemaResponse(
            name=table,
            columns=[ColumnInfo(name="id", data_type="integer")],
            row_count=7,
            table_type="TABLE",
        )


@pytest.fixture
def register_fake():
    ConnectorRegistry.register(
        _MappingListTablesConnector.database_type, _MappingListTablesConnector
    )
    yield
    ConnectorRegistry._connectors.pop(_MappingListTablesConnector.database_type, None)


@pytest.mark.asyncio
async def test_explore_normalizes_mapping_table_names(register_fake):
    """A driver whose list_tables returns {name, schema, fully_qualified}
    mappings must yield TableInfo.name as the bare string, not the mapping.

    Symptom that motivated this test: an Elasticsearch connection stored
    ``name`` as the whole mapping in schema_json, which crashed the React
    schema browser ("Objects are not valid as a React child, found object
    with keys {name, schema, fully_qualified}"). Fixed by routing list_tables
    items through table_ref_name in SchemaExplorer.explore.
    """
    explorer = SchemaExplorer()
    result = await explorer.explore(
        database_type=_MappingListTablesConnector.database_type,
        connection_config={},
        include_columns=True,
        include_row_counts=True,
    )

    names = [t.name for t in result.tables]
    assert names == ["orders", "users"]
    for t in result.tables:
        assert isinstance(t.name, str), f"name leaked a non-string: {t.name!r}"


@pytest.mark.asyncio
async def test_explore_passes_bare_name_to_describe_table(register_fake):
    """describe_table must be handed a bare name string. Passing the raw
    mapping made per-driver describe_table fail (it called the client with a
    dict), so every table came back with no columns and a zero row count.
    """
    explorer = SchemaExplorer()
    result = await explorer.explore(
        database_type=_MappingListTablesConnector.database_type,
        connection_config={},
        include_columns=True,
        include_row_counts=True,
    )

    # Columns + row counts populate now that describe_table got a real name.
    assert all(len(t.columns) == 1 for t in result.tables)
    assert all(t.row_count == 7 for t in result.tables)
