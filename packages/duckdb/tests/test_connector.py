"""DuckDBConnector unit tests — in-memory DB, no filesystem deps."""

import asyncio

from datalic_duckdb import (
    DuckDBConnector,
    describe_table,
    drop_table,
    ensure_schema,
    ingest_csv,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _prime(path: str, schema: str = "user_data"):
    """Create a DuckDB file with one table in `schema` for tests to query."""
    import duckdb

    db = duckdb.connect(path)
    try:
        ensure_schema(db, schema)
        db.execute(
            f'CREATE OR REPLACE TABLE "{schema}".sales '
            "(product VARCHAR, qty INTEGER, price DOUBLE)"
        )
        db.execute(
            f'INSERT INTO "{schema}".sales VALUES '
            "('apple', 10, 1.5), ('banana', 20, 0.75), ('cherry', 5, 3.0)"
        )
    finally:
        db.close()


def test_execute_returns_query_response(tmp_path):
    path = str(tmp_path / "t.duckdb")
    _prime(path)

    c = DuckDBConnector({"path": path, "schema": "user_data"})
    qr = _run(c.execute(
        'SELECT product, qty FROM user_data.sales WHERE qty >= 10 ORDER BY qty DESC',
        max_rows=10,
    ))

    assert qr.database_type == "duckdb"
    assert qr.columns == ["product", "qty"]
    assert qr.row_count == 2
    assert qr.rows[0] == {"product": "banana", "qty": 20}
    _run(c.disconnect())


def test_list_tables_filters_by_schema(tmp_path):
    path = str(tmp_path / "t.duckdb")
    _prime(path)

    # Noise in another schema should not leak into the listing.
    import duckdb
    extra = duckdb.connect(path)
    extra.execute("CREATE TABLE main.noise (x INTEGER)")
    extra.close()

    c = DuckDBConnector({"path": path, "schema": "user_data"})
    items = _run(c.list_tables())
    # Single table from the user_data schema, surfaced with the
    # dialect-quoted canonical form so callers don't have to guess.
    assert items == [
        {
            "name": "sales",
            "schema": "user_data",
            "fully_qualified": '"user_data"."sales"',
        }
    ]
    _run(c.disconnect())


def test_list_tables_returns_schema_quoted_name_ready_for_execute(tmp_path):
    """Symptom this pins: the agent kept issuing ``exec_duckdb`` with
    ``FROM sales`` against a connection whose tables live in schema
    ``user_data``. DuckDB returned a ``Did you mean "user_data.sales"?``
    hint, but the agent didn't reliably pick it up across turns.
    ``list_tables`` now returns the dialect-quoted
    ``"user_data"."sales"`` so the qualified form is in the tool
    result directly — and round-trips through ``execute`` without
    further quoting work."""
    path = str(tmp_path / "t.duckdb")
    _prime(path)

    c = DuckDBConnector({"path": path, "schema": "user_data"})
    items = _run(c.list_tables())
    fq = items[0]["fully_qualified"]
    resp = _run(c.execute(f"SELECT COUNT(*) AS n FROM {fq}"))
    assert resp.row_count == 1
    _run(c.disconnect())


def test_list_tables_honours_explicit_schema_arg(tmp_path):
    """When the caller asks for a specific schema, qualification
    follows that scope — not the connector's default schema."""
    path = str(tmp_path / "t.duckdb")
    _prime(path)
    import duckdb
    extra = duckdb.connect(path)
    extra.execute("CREATE TABLE main.noise (x INTEGER)")
    extra.close()

    c = DuckDBConnector({"path": path, "schema": "user_data"})
    items = _run(c.list_tables(schema="main"))
    fqs = {it["fully_qualified"] for it in items}
    assert '"main"."noise"' in fqs
    # The connector default (user_data) is NOT mixed in.
    assert not any(it["schema"] == "user_data" for it in items)
    _run(c.disconnect())


def test_describe_table_normalizes_types(tmp_path):
    path = str(tmp_path / "t.duckdb")
    _prime(path)

    c = DuckDBConnector({"path": path, "schema": "user_data"})
    sr = _run(c.describe_table("sales"))

    assert sr.name == "sales"
    assert sr.row_count == 3
    assert len(sr.columns) == 3
    # Column types should come back populated (native + normalized).
    for col in sr.columns:
        assert col.native_type
        assert col.data_type
    _run(c.disconnect())


def test_ingest_csv_via_helper(tmp_path):
    path = str(tmp_path / "t.duckdb")
    csv = tmp_path / "in.csv"
    csv.write_text("a,b\n1,hi\n2,hello\n3,world\n")

    import duckdb
    db = duckdb.connect(path)
    try:
        ensure_schema(db, "user_data")
        ingest_csv(db, "user_data", "strings", str(csv))
        info = describe_table(db, "user_data", "strings")
        assert info["row_count"] == 3
        assert {c["name"] for c in info["columns"]} == {"a", "b"}
    finally:
        db.close()


def test_drop_table_is_idempotent(tmp_path):
    path = str(tmp_path / "t.duckdb")
    _prime(path)

    import duckdb
    db = duckdb.connect(path)
    try:
        drop_table(db, "user_data", "sales")
        drop_table(db, "user_data", "sales")  # second time: no-op, no error
        drop_table(db, "user_data", "does_not_exist")  # also no-op
    finally:
        db.close()


def test_unqualified_table_resolves_via_search_path(tmp_path):
    """Regression: LLM-generated SQL sometimes omits the schema prefix
    (e.g. `FROM customers_abc` instead of `FROM user_data.customers_abc`).
    search_path is set on connect so both variants work — otherwise
    queries fail with 'Table with name X does not exist'. See engine log
    crash on 2026-04-19 where the autofix tripped on this.
    """
    path = str(tmp_path / "t.duckdb")
    _prime(path, schema="user_data")

    c = DuckDBConnector({"path": path, "schema": "user_data"})

    # Unqualified: resolves via search_path.
    qr = _run(c.execute("SELECT COUNT(*) AS n FROM sales"))
    assert qr.rows[0]["n"] == 3

    # Still qualified works too.
    qr2 = _run(c.execute("SELECT COUNT(*) AS n FROM user_data.sales"))
    assert qr2.rows[0]["n"] == 3

    _run(c.disconnect())


def test_main_schema_does_not_set_search_path(tmp_path):
    """When schema='main' (DuckDB default), we skip the SET — no need."""
    path = str(tmp_path / "t.duckdb")
    import duckdb as _d
    db = _d.connect(path)
    db.execute("CREATE TABLE main.foo (x INTEGER)")
    db.execute("INSERT INTO foo VALUES (1), (2)")
    db.close()

    c = DuckDBConnector({"path": path, "schema": "main"})
    qr = _run(c.execute("SELECT COUNT(*) AS n FROM foo"))
    assert qr.rows[0]["n"] == 2
    _run(c.disconnect())


def test_entry_point_registered():
    """The datalic.connectors entry point should resolve to DuckDBConnector."""
    from importlib.metadata import entry_points

    eps = list(entry_points(group="datalic.connectors"))
    duckdb_eps = [e for e in eps if e.name == "duckdb"]
    assert duckdb_eps, "datalic-duckdb entry point not installed"
    assert duckdb_eps[0].load() is DuckDBConnector
