"""
Schema explorer service.

High-level service that uses ConnectorRegistry to explore database schemas.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from datalic_db_core.interfaces import table_ref_name
from datalic_db_core.models import ColumnInfo, SchemaResponse
from datalic_db_core.registry import ConnectorRegistry

logger = logging.getLogger(__name__)


@dataclass
class TableInfo:
    """Table with columns — used in SchemaExploreResponse."""

    name: str = ""
    schema_name: str | None = None
    type: str = "TABLE"
    row_count: int | None = None
    size_bytes: int | None = None
    description: str | None = None
    columns: list[ColumnInfo] = field(default_factory=list)


@dataclass
class SchemaExploreResponse:
    """Response from schema exploration."""

    database_type: str = ""
    connection_name: str | None = None
    schemas: list[str] = field(default_factory=list)
    tables: list[TableInfo] = field(default_factory=list)
    total_tables: int = 0
    total_columns: int = 0
    explored_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class SchemaExplorer:
    """
    Explore database schemas using ConnectorRegistry.

    Usage:
        explorer = SchemaExplorer()
        result = await explorer.explore(
            database_type="postgresql",
            connection_config={"host": "localhost", ...},
            include_columns=True,
        )
        for table in result.tables:
            print(table.name, [c.name for c in table.columns])
    """

    async def explore(
        self,
        database_type: str,
        connection_config: dict[str, Any],
        connection_name: str | None = None,
        include_columns: bool = True,
        include_row_counts: bool = False,
        table_filter: list[str] | None = None,
        schema_filter: list[str] | None = None,
    ) -> SchemaExploreResponse:
        """
        Explore database schema.

        Args:
            database_type: Type of database (e.g., "postgresql", "mongodb")
            connection_config: Connection parameters dict
            connection_name: Optional display name
            include_columns: Whether to fetch column details per table
            include_row_counts: Whether to fetch row counts (may be slow)
            table_filter: Only include these table names
            schema_filter: Only include these schema names

        Returns:
            SchemaExploreResponse with tables and columns
        """
        ConnectorRegistry.discover()
        connector = ConnectorRegistry.create(database_type, connection_config)

        await connector.connect()
        try:
            # Get schemas if connector supports it
            schemas: list[str] = []
            if hasattr(connector, "list_schemas"):
                try:
                    schemas = await connector.list_schemas()
                except Exception:
                    pass

            if schema_filter:
                schemas = [s for s in schemas if s in schema_filter]

            # Get tables — iterate over schemas or use None (default)
            tables: list[TableInfo] = []
            iterate_schemas = schemas or [None]

            for schema_name in iterate_schemas:
                table_items = await connector.list_tables(schema_name)

                # list_tables items are {name, schema, fully_qualified} mappings
                # (bare strings on older drivers) — normalize to the bare name
                # before filtering, describing, or persisting. Without this the
                # whole mapping was stored as TableInfo.name, which crashed the
                # schema browser's render and made describe_table fail (it was
                # handed a dict instead of a table/index name, so every table
                # came back with no columns and a zero row count).
                table_names = [table_ref_name(t) for t in table_items]

                if table_filter:
                    table_names = [t for t in table_names if t in table_filter]

                for table_name in table_names:
                    table = TableInfo(
                        name=table_name,
                        schema_name=schema_name,
                        type="TABLE",
                    )

                    if include_columns:
                        try:
                            schema_resp: SchemaResponse = await connector.describe_table(
                                table_name, schema_name
                            )
                            table.columns = schema_resp.columns
                            table.type = schema_resp.table_type
                            if include_row_counts and schema_resp.row_count is not None:
                                table.row_count = schema_resp.row_count
                        except Exception as e:
                            logger.warning(
                                "Failed to describe table %s: %s", table_name, e
                            )

                    if include_row_counts and table.row_count is None:
                        # Try getting row count separately if describe_table didn't provide it
                        if hasattr(connector, "count_rows"):
                            try:
                                table.row_count = await connector.count_rows(
                                    table_name, schema_name
                                )
                            except Exception:
                                pass

                    tables.append(table)

            total_columns = sum(len(t.columns) for t in tables)

            return SchemaExploreResponse(
                database_type=database_type,
                connection_name=connection_name,
                schemas=schemas or [],
                tables=tables,
                total_tables=len(tables),
                total_columns=total_columns,
            )

        finally:
            await connector.disconnect()
