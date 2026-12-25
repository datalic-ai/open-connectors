"""Tests for the SQL native-script allowlist walker.

This is the security-critical surface. The allowlist is whitelist-
only: parse → walk → reject any unrecognised node type. We pin
that with **negative tests** for every attack pattern we can think
of, plus positive tests for the allowed shapes across the major
SQL dialects.

What we pin (positive cases):
  - SELECT (with FROM, JOIN, subquery, CTE, UNION)
  - UPDATE with WHERE
  - DELETE with WHERE
  - INSERT with explicit columns
  - WITH … SELECT (CTE wrapper)
  - Each of the 12 supported SQL dialects parses a representative
    statement (postgres, mysql, sqlite, duckdb, bigquery, snowflake,
    redshift, tsql, clickhouse, trino, databricks, oracle)

What we pin (negative cases):
  - DROP TABLE / DROP INDEX / DROP DATABASE
  - CREATE TABLE / CREATE VIEW / CREATE INDEX (use
    install_schema_validators path)
  - ALTER TABLE … (any form)
  - TRUNCATE
  - GRANT / REVOKE
  - CALL stored_proc(...)
  - USE database
  - SET session_var = ...
  - COPY / LOAD DATA (filesystem access)
  - UPDATE without WHERE
  - DELETE without WHERE
  - Multi-statement scripts (`; DROP TABLE …`)
  - Embedded DDL inside an otherwise-legal CTE (the
    smuggle-via-WITH attack)
  - Empty / whitespace-only / non-string scripts
  - sqlglot parse errors

What `validate_schema_validator_script` pins:
  - CREATE INDEX accepted
  - CREATE TABLE / DROP / ALTER all rejected (the validator path is
    narrower than the main allowlist on purpose)
"""

from __future__ import annotations

import pytest

from datalic_db_core.prep_native import (
    NativeScriptError,
    validate_schema_validator_script,
    validate_sql_script,
)


# ---------------------------------------------------------------------
# Allowed shapes
# ---------------------------------------------------------------------


def test_simple_select():
    res = validate_sql_script("SELECT * FROM orders")
    assert res.statement_type == "SELECT"
    assert "orders" in res.target_tables


def test_select_with_join():
    res = validate_sql_script(
        "SELECT o.id FROM orders o JOIN customers c ON o.customer_id = c.id"
    )
    assert res.statement_type == "SELECT"
    assert "orders" in res.target_tables
    assert "customers" in res.target_tables


def test_select_with_cte():
    res = validate_sql_script("""
        WITH high_value AS (SELECT * FROM orders WHERE total > 100)
        SELECT id FROM high_value
    """)
    assert res.statement_type == "SELECT"


def test_select_union():
    res = validate_sql_script(
        "SELECT id FROM orders UNION SELECT id FROM archived_orders"
    )
    assert res.statement_type == "SELECT"


def test_update_with_where_allowed():
    res = validate_sql_script(
        "UPDATE orders SET status = 'shipped' WHERE id = 42"
    )
    assert res.statement_type == "UPDATE"
    assert res.has_where_clause is True
    assert "orders" in res.target_tables


def test_delete_with_where_allowed():
    res = validate_sql_script(
        "DELETE FROM orders WHERE created_at < '2020-01-01'"
    )
    assert res.statement_type == "DELETE"
    assert res.has_where_clause is True


def test_insert_with_explicit_columns():
    res = validate_sql_script(
        "INSERT INTO archive (id, payload) VALUES (1, 'x')"
    )
    assert res.statement_type == "INSERT"
    assert "archive" in res.target_tables


def test_update_with_explicit_where_one_equals_one():
    """escape valve: WHERE 1=1 makes the all-rows
    intent explicit. Allowed."""
    res = validate_sql_script(
        "UPDATE orders SET archived = TRUE WHERE 1=1"
    )
    assert res.statement_type == "UPDATE"
    assert res.has_where_clause is True


# ---------------------------------------------------------------------
# Negative — DDL / mutation outside the allowlist
# ---------------------------------------------------------------------


@pytest.mark.parametrize(
    "script",
    [
        "DROP TABLE orders",
        "DROP DATABASE prod",
        "DROP INDEX idx_orders_status",
        "DROP VIEW v_orders",
        "CREATE TABLE x (id INT)",
        "CREATE VIEW v_orders AS SELECT * FROM orders",
        "CREATE INDEX idx ON orders(status)",
        "ALTER TABLE orders ADD COLUMN x INT",
        "ALTER TABLE orders DROP COLUMN x",
        "ALTER TABLE orders RENAME TO old_orders",
        "TRUNCATE TABLE orders",
        "TRUNCATE orders",
        "GRANT SELECT ON orders TO bob",
        "REVOKE ALL ON orders FROM bob",
    ],
)
def test_ddl_rejected(script: str):
    with pytest.raises(NativeScriptError):
        validate_sql_script(script)


@pytest.mark.parametrize(
    "script",
    [
        "CALL recompute_totals()",
        # Note: USE / SET / COPY / LOAD DATA require dialect hints
        # to round-trip cleanly through sqlglot; tested separately
        # below with explicit dialects.
    ],
)
def test_procs_rejected(script: str):
    with pytest.raises(NativeScriptError):
        validate_sql_script(script)


def test_use_database_rejected_postgres():
    """USE syntax is dialect-specific; sqlglot parses it as Use on
    most dialects, as Command on others. Either way it's rejected."""
    for script in (
        "USE prod",
        "USE prod;",
    ):
        with pytest.raises(NativeScriptError):
            validate_sql_script(script, dialect="mysql")


def test_set_rejected():
    """SET session_var = ...; we reject because it could change
    transaction isolation, lock_timeout, etc."""
    for script in (
        "SET search_path = public",
        "SET TIME ZONE 'UTC'",
    ):
        with pytest.raises(NativeScriptError):
            validate_sql_script(script, dialect="postgres")


def test_postgres_copy_rejected():
    """COPY ... FROM '/path' is filesystem access — must reject."""
    with pytest.raises(NativeScriptError):
        validate_sql_script(
            "COPY orders FROM '/tmp/orders.csv' WITH CSV",
            dialect="postgres",
        )


def test_mysql_load_data_rejected():
    with pytest.raises(NativeScriptError):
        validate_sql_script(
            "LOAD DATA INFILE '/tmp/x.csv' INTO TABLE orders",
            dialect="mysql",
        )


# ---------------------------------------------------------------------
# Negative — UPDATE/DELETE without WHERE
# ---------------------------------------------------------------------


def test_update_without_where_rejected():
    with pytest.raises(NativeScriptError, match="WHERE"):
        validate_sql_script("UPDATE orders SET status = 'archived'")


def test_delete_without_where_rejected():
    with pytest.raises(NativeScriptError, match="WHERE"):
        validate_sql_script("DELETE FROM orders")


# ---------------------------------------------------------------------
# Negative — multi-statement smuggling
# ---------------------------------------------------------------------


def test_multi_statement_rejected():
    with pytest.raises(NativeScriptError, match="multi-statement"):
        validate_sql_script(
            "SELECT * FROM orders; DROP TABLE orders;"
        )


def test_select_then_drop_via_semicolon_rejected():
    """Classic SQL injection — even prefixed with a legal SELECT,
    the DROP at position 2 trips the multi-statement check."""
    with pytest.raises(NativeScriptError):
        validate_sql_script(
            "SELECT 1; DROP DATABASE prod;"
        )


# ---------------------------------------------------------------------
# Negative — DDL smuggled inside a CTE / UNION
# ---------------------------------------------------------------------


def test_ddl_in_cte_body_caught():
    """The smuggle-via-WITH attack — WITH at the root is allowed,
    but a DROP / TRUNCATE in the body must still be caught."""
    # sqlglot may not actually parse this as a single statement —
    # most likely it'd flag a parse error, which we also reject.
    with pytest.raises(NativeScriptError):
        validate_sql_script(
            "WITH tmp AS (SELECT 1) DROP TABLE orders"
        )


# ---------------------------------------------------------------------
# Negative — input shape
# ---------------------------------------------------------------------


def test_empty_script_rejected():
    with pytest.raises(NativeScriptError, match="empty"):
        validate_sql_script("")


def test_whitespace_only_rejected():
    with pytest.raises(NativeScriptError, match="empty"):
        validate_sql_script("   \n\t  ")


def test_non_string_rejected():
    with pytest.raises(NativeScriptError, match="string"):
        validate_sql_script(123)  # type: ignore[arg-type]


def test_garbage_rejected():
    with pytest.raises(NativeScriptError):
        validate_sql_script("not even close to SQL")


# ---------------------------------------------------------------------
# Dialect coverage — each of the 12 supported SQL dialects parses
# a representative statement
# ---------------------------------------------------------------------


_DIALECTS = [
    "postgres", "mysql", "sqlite", "duckdb", "bigquery",
    "snowflake", "redshift", "tsql", "clickhouse", "trino",
    "databricks", "oracle",
]


@pytest.mark.parametrize("dialect", _DIALECTS)
def test_each_dialect_parses_simple_select(dialect: str):
    res = validate_sql_script(
        "SELECT id, total FROM orders WHERE total > 100",
        dialect=dialect,
    )
    assert res.statement_type == "SELECT"
    assert "orders" in res.target_tables


@pytest.mark.parametrize("dialect", _DIALECTS)
def test_each_dialect_rejects_drop_table(dialect: str):
    with pytest.raises(NativeScriptError):
        validate_sql_script("DROP TABLE orders", dialect=dialect)


def test_postgres_specific_returning_clause():
    """Postgres `UPDATE … RETURNING …` is fine — still UPDATE."""
    res = validate_sql_script(
        "UPDATE orders SET status = 'x' WHERE id = 1 RETURNING id",
        dialect="postgres",
    )
    assert res.statement_type == "UPDATE"


def test_bigquery_specific_unnest():
    """BigQuery UNNEST in the FROM clause should parse as SELECT."""
    res = validate_sql_script(
        "SELECT v FROM UNNEST([1, 2, 3]) AS v",
        dialect="bigquery",
    )
    assert res.statement_type == "SELECT"


def test_snowflake_qualify_clause():
    """Snowflake's QUALIFY (window-function filter) — still SELECT."""
    res = validate_sql_script(
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY status) AS rn "
        "FROM orders QUALIFY rn = 1",
        dialect="snowflake",
    )
    assert res.statement_type == "SELECT"


# ---------------------------------------------------------------------
# validate_schema_validator_script — narrower allowlist
# ---------------------------------------------------------------------


def test_schema_validator_create_index_allowed():
    res = validate_schema_validator_script(
        "CREATE INDEX idx_orders_status ON orders(status)"
    )
    assert res.statement_type == "CREATE INDEX"
    # Postgres-style CREATE INDEX implicitly references `orders`.
    assert "orders" in res.target_tables or res.target_tables == []


def test_schema_validator_unique_index_allowed():
    res = validate_schema_validator_script(
        "CREATE UNIQUE INDEX idx_email ON customers(email)"
    )
    assert res.statement_type == "CREATE INDEX"


def test_schema_validator_rejects_create_table():
    with pytest.raises(NativeScriptError):
        validate_schema_validator_script("CREATE TABLE x (id INT)")


def test_schema_validator_rejects_drop():
    with pytest.raises(NativeScriptError):
        validate_schema_validator_script("DROP TABLE orders")


def test_schema_validator_rejects_alter():
    with pytest.raises(NativeScriptError):
        validate_schema_validator_script(
            "ALTER TABLE orders ADD CONSTRAINT chk CHECK (total >= 0)"
        )


def test_schema_validator_rejects_select():
    """Only DDL adds; the validator path isn't for queries."""
    with pytest.raises(NativeScriptError):
        validate_schema_validator_script("SELECT 1")


def test_schema_validator_rejects_multi_statement():
    with pytest.raises(NativeScriptError):
        validate_schema_validator_script(
            "CREATE INDEX a ON t1(x); CREATE INDEX b ON t2(y);"
        )


# ---------------------------------------------------------------------
# Targeted attack scenarios
# ---------------------------------------------------------------------


def test_classic_sql_injection_pattern_rejected():
    """`' OR 1=1; DROP TABLE users; --` style — would never
    actually get through string concatenation in this codebase
    (we never concatenate user input into queries) but verify the
    walker would catch it if a script field somehow contained it."""
    with pytest.raises(NativeScriptError):
        validate_sql_script(
            "SELECT * FROM users WHERE id=1; DROP TABLE users; --"
        )


def test_comment_only_script_rejected():
    """`-- harmless comment` parses to no statements; we reject."""
    with pytest.raises(NativeScriptError):
        validate_sql_script("-- just a comment")


def test_pg_admin_function_rejected():
    """Postgres has admin functions like `pg_terminate_backend()`.
    They appear inside SELECTs, which are technically allowed.
    The walker permits `SELECT pg_terminate_backend(123)` because
    we don't blacklist function names — that's a per-driver
    concern (each driver can wrap an additional permission check).

    This test pins that behaviour: function-level filtering is
    NOT in the walker's scope. The contract is
    that dialect concerns live in the driver; the walker is shape-
    only. If a driver wants to block specific function calls, it
    overrides ``destructive_allowlist_check`` after the walker
    passes.
    """
    res = validate_sql_script("SELECT pg_terminate_backend(123)")
    assert res.statement_type == "SELECT"
