"""SQL identifier quote fixer — converts between quoting styles per database dialect.

This is the authoritative, shared implementation used by all Datalic apps:
local-engine, CLI, Pro, MCP server, cross-db engine.

Only fixes SQL databases. Non-SQL databases (MongoDB, Elasticsearch, Neo4j,
Redis, InfluxDB, etc.) are passed through unchanged.
"""

import re

from .enums import DatabaseType, QueryLanguage, DATABASE_QUERY_LANGUAGE


# Quoting style per SQL database type
BACKTICK_DBS = {
    DatabaseType.MYSQL, DatabaseType.MARIADB, DatabaseType.SINGLESTORE,
    DatabaseType.CLICKHOUSE, DatabaseType.BIGQUERY,
}

DOUBLE_QUOTE_DBS = {
    DatabaseType.POSTGRESQL, DatabaseType.COCKROACHDB, DatabaseType.TIMESCALEDB,
    DatabaseType.SQLITE, DatabaseType.SNOWFLAKE, DatabaseType.REDSHIFT,
    DatabaseType.ORACLE, DatabaseType.PRESTO, DatabaseType.TRINO,
    DatabaseType.DATABRICKS, DatabaseType.ATHENA,
    # PG-based platforms
    DatabaseType.SUPABASE, DatabaseType.NEON,
}

BRACKET_DBS = {
    DatabaseType.SQLSERVER, DatabaseType.SYNAPSE,
}


def fix_identifier_quotes(query: str, database_type: str) -> str:
    """Fix identifier quoting in a query for the target database.

    Args:
        query: The query string (SQL or other)
        database_type: Database type string (e.g., "mysql", "postgresql", "mongodb")

    Returns:
        Query with correct identifier quoting. Non-SQL queries returned unchanged.
    """
    # Resolve database type
    try:
        db_type = DatabaseType(database_type.lower())
    except ValueError:
        return query  # Unknown database type — return as-is

    # Check if this is a SQL database
    lang = DATABASE_QUERY_LANGUAGE.get(db_type)
    if lang and lang != QueryLanguage.SQL:
        return query  # Non-SQL — don't touch

    # Apply quoting fix
    if db_type in BACKTICK_DBS:
        # Convert double quotes → backticks
        return re.sub(r'"([a-zA-Z_][a-zA-Z0-9_]*)"', r'`\1`', query)
    elif db_type in DOUBLE_QUOTE_DBS:
        # Convert backticks → double quotes
        return re.sub(r'`([^`]+)`', r'"\1"', query)
    elif db_type in BRACKET_DBS:
        # Convert both backticks and double quotes → brackets
        query = re.sub(r'`([^`]+)`', r'[\1]', query)
        query = re.sub(r'"([a-zA-Z_][a-zA-Z0-9_]*)"', r'[\1]', query)
        return query

    return query  # SQL but not in any specific group — return as-is


def get_quote_char(database_type: str) -> str:
    """Get the identifier quote character for a database type.

    Returns: '`' for backtick, '"' for double-quote, '[' for bracket, '' for non-SQL.
    """
    try:
        db_type = DatabaseType(database_type.lower())
    except ValueError:
        return ''

    if db_type in BACKTICK_DBS:
        return '`'
    elif db_type in DOUBLE_QUOTE_DBS:
        return '"'
    elif db_type in BRACKET_DBS:
        return '['
    return ''
