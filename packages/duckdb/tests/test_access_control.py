"""Connection access control tests.

Pins the per-dialect destructive surface and the introspect_scope
taxonomy.

NOTE: DuckDB powers the file-upload path,
where access_mode defaults to read_write. These tests verify the
gate when access_mode IS read_only — which applies to remote-source
attaches and explicit read_only DuckDB connections.
"""

from __future__ import annotations


import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_duckdb import DuckDBConnector


# ─── enforce_read_only — destructive SQL blocked ─────────────


class TestEnforceReadOnlyKeywords:
    """Cross-dialect SQL keyword regex (layer 1)."""

    @pytest.mark.parametrize(
        "sql",
        [
            "INSERT INTO t VALUES (1)",
            "DELETE FROM users",
            "DROP TABLE foo",
            "TRUNCATE TABLE foo",
            "UPDATE t SET x = 1",
            "ALTER TABLE t ADD COLUMN c INT",
            "CREATE TABLE t (id INT)",
            "CREATE INDEX ix ON t(id)",
            "GRANT SELECT ON t TO u",
            "MERGE INTO t USING s ON ...",
        ],
    )
    def test_keyword_blocked(self, sql: str) -> None:
        c = DuckDBConnector({"path": ":memory:"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(sql)


class TestEnforceReadOnlyCopyTo:
    """COPY ... TO writeback to disk (layer 2)."""

    @pytest.mark.parametrize(
        "sql",
        [
            "COPY t TO 'out.parquet'",
            "COPY (SELECT * FROM t) TO 'out.csv'",
            "copy t to 's3://bucket/file.parquet'",  # case-insensitive
            "COPY t TO 'out.parquet' (FORMAT PARQUET)",
        ],
    )
    def test_copy_to_blocked(self, sql: str) -> None:
        """COPY ... TO writes data to disk/object
        storage; must be blocked on read-only."""
        c = DuckDBConnector({"path": ":memory:"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(sql)

    @pytest.mark.parametrize("sql", ["COPY t FROM 'in.parquet'"])
    def test_copy_from_is_refused(self, sql: str) -> None:
        """COPY FROM loads rows into a table. The keyword layer never
        caught it (it only looked for COPY ... TO); the AST guard refuses
        every COPY statement."""
        c = DuckDBConnector({"path": ":memory:"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(sql)


class TestEnforceReadOnlyExtensions:
    """INSTALL / LOAD extensions — arbitrary code (layer 4)."""

    @pytest.mark.parametrize(
        "sql",
        [
            "INSTALL httpfs",
            "LOAD httpfs",
            "INSTALL spatial",
            "load json",  # case-insensitive
        ],
    )
    def test_extension_blocked(self, sql: str) -> None:
        """INSTALL/LOAD load arbitrary native code
        from a DuckDB extension; always block on read-only."""
        c = DuckDBConnector({"path": ":memory:"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(sql)


class TestEnforceReadOnlyAttach:
    def test_attach_is_refused(self) -> None:
        """ATTACH used to be logged and let through. It opens another
        database (possibly a remote, writable one) under this
        connection, so a read-only connection refuses it."""
        c = DuckDBConnector({"path": ":memory:"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only("ATTACH 'remote.db' AS r")


class TestEnforceReadOnlyAllowed:
    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM users",
            "SELECT count(*) FROM orders",
            "SELECT 'don''t INSERT' FROM t",  # literal-string false-positive
            "WITH cte AS (SELECT 1) SELECT * FROM cte",
            "EXPLAIN SELECT * FROM t",
            "SHOW TABLES",
            "DESCRIBE t",
        ],
    )
    def test_allowed(self, sql: str) -> None:
        c = DuckDBConnector({"path": ":memory:"})
        c.enforce_read_only(sql)  # must not raise


# ─── introspect_scope ────────────────────────────────────────────────


class TestIntrospectScopeShape:
    @pytest.mark.asyncio
    async def test_returns_databases_and_objects_keys(self) -> None:
        c = DuckDBConnector({"path": ":memory:"})
        await c.connect()
        try:
            result = await c.introspect_scope()
            assert "databases" in result
            assert "objects" in result
            assert isinstance(result["databases"], list)
            assert isinstance(result["objects"], list)
        finally:
            await c.disconnect()

    @pytest.mark.asyncio
    async def test_table_appears(self) -> None:
        c = DuckDBConnector({"path": ":memory:"})
        await c.connect()
        try:
            await _aexec(c, "CREATE TABLE main.orders (id INTEGER)")
            result = await c.introspect_scope()
            tables = [
                o for o in result["objects"]
                if o["object_type"] == "table" and o["name"] == "orders"
            ]
            assert tables, "orders table missing from introspect_scope"
            assert tables[0]["is_writable_target"] is True
        finally:
            await c.disconnect()

    @pytest.mark.asyncio
    async def test_view_tagged_not_writable(self) -> None:
        c = DuckDBConnector({"path": ":memory:"})
        await c.connect()
        try:
            await _aexec(c, "CREATE TABLE main.t (id INTEGER)")
            await _aexec(c, "CREATE VIEW main.v AS SELECT * FROM main.t")
            result = await c.introspect_scope()
            views = [o for o in result["objects"] if o["object_type"] == "view"]
            assert any(o["name"] == "v" for o in views)
            for o in views:
                assert o["is_writable_target"] is False
        finally:
            await c.disconnect()

    @pytest.mark.asyncio
    async def test_main_database_not_federation_route(self) -> None:
        """The default in-process DB is not a federation route."""
        c = DuckDBConnector({"path": ":memory:"})
        await c.connect()
        try:
            await _aexec(c, "CREATE TABLE main.t (id INTEGER)")
            result = await c.introspect_scope()
            for o in result["objects"]:
                if o["database"] in ("memory", "main"):
                    assert o["is_federation_route"] is False
        finally:
            await c.disconnect()


# ─── helpers ─────────────────────────────────────────────────────────


async def _aexec(c: DuckDBConnector, sql: str) -> None:
    """Run a DDL via the connector's underlying connection (sync DuckDB
    API wrapped in to_thread)."""
    import asyncio
    assert c._conn is not None
    await asyncio.to_thread(c._conn.execute, sql)
