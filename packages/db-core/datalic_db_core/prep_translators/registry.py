"""Prep translator registry — maps database_type to translator class."""

from __future__ import annotations

from datalic_db_core.prep_translators.base import BasePrepTranslator

from datalic_db_core.prep_translators.postgresql import PostgresPrepTranslator
from datalic_db_core.prep_translators.mysql import MysqlPrepTranslator
from datalic_db_core.prep_translators.sqlite import SqlitePrepTranslator
from datalic_db_core.prep_translators.oracle import OraclePrepTranslator
from datalic_db_core.prep_translators.sqlserver import SqlServerPrepTranslator
from datalic_db_core.prep_translators.bigquery import BigQueryPrepTranslator
from datalic_db_core.prep_translators.clickhouse import ClickHousePrepTranslator
from datalic_db_core.prep_translators.databricks import DatabricksPrepTranslator
from datalic_db_core.prep_translators.mongodb import MongoPrepTranslator
from datalic_db_core.prep_translators.elasticsearch import ElasticsearchPrepTranslator
from datalic_db_core.prep_translators.pandas_translator import PandasPrepTranslator


_TRANSLATORS: dict[str, type[BasePrepTranslator]] = {
    "postgresql": PostgresPrepTranslator,
    "mysql": MysqlPrepTranslator,
    "sqlite": SqlitePrepTranslator,
    "mongodb": MongoPrepTranslator,
    "elasticsearch": ElasticsearchPrepTranslator,
    "opensearch": ElasticsearchPrepTranslator,
    "redshift": PostgresPrepTranslator,
    "snowflake": PostgresPrepTranslator,
    "trino": PostgresPrepTranslator,
    # DuckDB's SQL dialect sits closest to PostgreSQL — CTEs, window
    # functions, double-quoted identifiers, same generated-SQL shape the
    # existing translator emits. Reuse rather than clone.
    "duckdb": PostgresPrepTranslator,
    "oracle": OraclePrepTranslator,
    "sqlserver": SqlServerPrepTranslator,
    "bigquery": BigQueryPrepTranslator,
    "clickhouse": ClickHousePrepTranslator,
    "databricks": DatabricksPrepTranslator,
    "pandas": PandasPrepTranslator,
    "file": PandasPrepTranslator,
}


def get_prep_translator(database_type: str) -> BasePrepTranslator:
    """Get a prep translator for the given database type."""
    cls = _TRANSLATORS.get(database_type.lower())
    if cls is None:
        raise ValueError(
            f"No prep translator for database type {database_type!r}. "
            f"Available: {sorted(_TRANSLATORS.keys())}"
        )
    return cls()
