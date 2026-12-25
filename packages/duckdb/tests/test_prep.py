"""DuckDBPrepMixin tests — copy → execute → diff → commit / rollback.

Covers the in-database workflow that lets `datalic-dataprep` route
uploaded DuckDB sources through the native prep path instead of the
"materialize out → local DuckDB → re-load" fallback.
"""

import asyncio

import duckdb

from datalic_duckdb import DuckDBConnector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _prime(path: str, schema: str = "user_data"):
    db = duckdb.connect(path)
    try:
        db.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
        db.execute(
            f'CREATE OR REPLACE TABLE "{schema}".employees '
            "(id INTEGER, name VARCHAR, email VARCHAR)"
        )
        db.execute(
            f'INSERT INTO "{schema}".employees VALUES '
            "(1, '  Alice  ', 'alice@Example.com'), "
            "(2, 'Bob',     'BOB@example.com'), "
            "(3, 'Carol ',  'carol@EXAMPLE.COM')"
        )
    finally:
        db.close()


def _connector(path: str, schema: str = "user_data") -> DuckDBConnector:
    c = DuckDBConnector({"path": path, "schema": schema})
    _run(c.connect())
    return c


# ─── supports_prep + supported_ops ─────────────────────────────────────────


def test_supports_prep_reports_true():
    c = DuckDBConnector({"path": ":memory:", "schema": "main"})
    assert c.supports_prep() is True


def test_supported_ops_includes_core_sql_ops():
    c = DuckDBConnector({"path": ":memory:", "schema": "main"})
    ops = c.supported_prep_ops()
    # SQL family — PG translator reuse means PG ops apply.
    assert {"trim", "change_case", "drop_empty_rows"} <= ops


# ─── prep_copy / prep_execute / prep_commit (happy path) ──────────────────


def test_prep_copy_creates_temp_identical_to_source(tmp_path):
    path = str(tmp_path / "t.duckdb")
    _prime(path)
    c = _connector(path)

    _run(c.prep_copy("employees", "employees_tmp", schema="user_data"))

    # Row + column parity
    verify = duckdb.connect(path)
    try:
        orig = verify.execute(
            'SELECT COUNT(*) FROM "user_data"."employees"'
        ).fetchone()[0]
        copy = verify.execute(
            'SELECT COUNT(*) FROM "user_data"."employees_tmp"'
        ).fetchone()[0]
        assert orig == copy == 3
    finally:
        verify.close()
    _run(c.disconnect())


def test_prep_execute_runs_translator_sql(tmp_path):
    """Regression: uploaded DuckDB sources need to run translator-generated
    `UPDATE`/`DELETE` SQL directly — no round-trip through another DB.
    """
    path = str(tmp_path / "t.duckdb")
    _prime(path)
    c = _connector(path)

    _run(c.prep_copy("employees", "employees_tmp", schema="user_data"))

    # Translator-shaped SQL (what PostgresPrepTranslator emits for DuckDB):
    queries = [
        'UPDATE "user_data"."employees_tmp" '
        'SET "name" = TRIM("name"), "email" = LOWER("email")',
    ]
    result = _run(c.prep_execute("employees_tmp", queries, schema="user_data"))
    assert result.ops_applied == 1

    # Temp table should have the cleaned values; original should be untouched.
    verify = duckdb.connect(path)
    try:
        cleaned = verify.execute(
            'SELECT "name", "email" FROM "user_data"."employees_tmp" ORDER BY "id"'
        ).fetchall()
        original = verify.execute(
            'SELECT "name", "email" FROM "user_data"."employees" ORDER BY "id"'
        ).fetchall()
    finally:
        verify.close()

    assert cleaned == [
        ("Alice", "alice@example.com"),
        ("Bob",   "bob@example.com"),
        ("Carol", "carol@example.com"),
    ]
    assert original[0][0] == "  Alice  ", "original must stay dirty"
    _run(c.disconnect())


def test_prep_diff_counts_changed_rows_and_columns(tmp_path):
    path = str(tmp_path / "t.duckdb")
    _prime(path)
    c = _connector(path)

    _run(c.prep_copy("employees", "employees_tmp", schema="user_data"))
    _run(c.prep_execute(
        "employees_tmp",
        ['UPDATE "user_data"."employees_tmp" SET "name" = TRIM("name")'],
        schema="user_data",
    ))
    diff = _run(c.prep_diff(
        "employees", "employees_tmp", schema="user_data", limit=50,
    ))
    assert diff.sample_size == 3
    # Alice and Carol had leading/trailing whitespace — 2 row changes.
    assert diff.rows_changed == 2
    assert diff.columns_changed == ["name"]
    _run(c.disconnect())


def test_prep_commit_swaps_with_backup(tmp_path):
    path = str(tmp_path / "t.duckdb")
    _prime(path)
    c = _connector(path)

    _run(c.prep_copy("employees", "employees_tmp", schema="user_data"))
    _run(c.prep_execute(
        "employees_tmp",
        ['UPDATE "user_data"."employees_tmp" SET "name" = TRIM("name")'],
        schema="user_data",
    ))
    commit = _run(c.prep_commit(
        "employees", "employees_tmp", schema="user_data", backup=True,
    ))
    assert commit.backup_table is not None
    assert commit.backup_table.startswith("employees_bak_")

    verify = duckdb.connect(path)
    try:
        # New "employees" holds the cleaned data.
        live = verify.execute(
            'SELECT "name" FROM "user_data"."employees" ORDER BY "id"'
        ).fetchall()
        assert live == [("Alice",), ("Bob",), ("Carol",)]
        # The backup still has the dirty original.
        bak_live = verify.execute(
            f'SELECT "name" FROM "user_data"."{commit.backup_table}" ORDER BY "id"'
        ).fetchall()
        assert bak_live[0][0] == "  Alice  "
    finally:
        verify.close()
    _run(c.disconnect())


def test_prep_rollback_drops_temp_only(tmp_path):
    path = str(tmp_path / "t.duckdb")
    _prime(path)
    c = _connector(path)

    _run(c.prep_copy("employees", "employees_tmp", schema="user_data"))
    _run(c.prep_rollback("employees_tmp", schema="user_data"))

    verify = duckdb.connect(path)
    try:
        rows = verify.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'user_data' ORDER BY table_name"
        ).fetchall()
    finally:
        verify.close()
    names = {r[0] for r in rows}
    assert names == {"employees"}, f"temp must be gone, original kept: {names}"
    _run(c.disconnect())


def test_prep_rollback_is_idempotent_on_missing_temp(tmp_path):
    path = str(tmp_path / "t.duckdb")
    _prime(path)
    c = _connector(path)
    # Never copied — rollback on a nonexistent temp must not raise.
    _run(c.prep_rollback("nope_tmp", schema="user_data"))
    _run(c.disconnect())
