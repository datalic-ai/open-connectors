"""Connection access control tests.

Pins the per-dialect destructive surface and the introspect_scope
taxonomy for connection access control.
"""

from __future__ import annotations


import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_sqlite import SQLiteConnector


@pytest.fixture
async def connector():
    """In-memory SQLite connector for isolation."""
    c = SQLiteConnector({"database": ":memory:"})
    await c.connect()
    yield c
    await c.disconnect()


# ─── enforce_read_only — destructive SQL blocked ───────────


class TestEnforceReadOnlyDestructiveSQL:
    """Cross-dialect SQL keyword regex (layer 1)."""

    @pytest.mark.parametrize(
        "sql",
        [
            "INSERT INTO t VALUES (1)",
            "insert into t values (1)",  # case-insensitive
            "DELETE FROM users",
            "DROP TABLE foo",
            "TRUNCATE TABLE foo",
            "UPDATE t SET x = 1",
            "ALTER TABLE t ADD COLUMN c INT",
            "CREATE TABLE t (id INTEGER)",
            "CREATE INDEX ix_t ON t(id)",
            "CREATE VIEW v AS SELECT 1",
            "GRANT SELECT ON t TO u",       # no-op on SQLite but keyword still mutates intent
            "REVOKE ALL FROM u",
            "REPLACE INTO t VALUES (1)",
            "MERGE INTO t USING s ON ...",  # not SQLite syntax, but keyword regex catches it
        ],
    )
    def test_keyword_blocked(self, sql: str) -> None:
        c = SQLiteConnector({"database": ":memory:"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(sql)


class TestEnforceReadOnlySQLiteSpecific:
    """SQLite-specific destructive verbs the cross-dialect regex misses (layer 2)."""

    @pytest.mark.parametrize(
        "sql",
        [
            "REINDEX",
            "REINDEX t",
            "VACUUM",
            "VACUUM main",
            "ANALYZE",
            "ANALYZE t",
            "vacuum",  # case-insensitive
        ],
    )
    def test_sqlite_extra_blocked(self, sql: str) -> None:
        """Storage-reorg + stats-update operations
        mutate the database file and must be blocked on read-only."""
        c = SQLiteConnector({"database": ":memory:"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(sql)


class TestEnforceReadOnlyPragmaWrites:
    """State-mutating PRAGMA writes (layer 3)."""

    @pytest.mark.parametrize(
        "sql",
        [
            "PRAGMA journal_mode = WAL",
            "PRAGMA synchronous = OFF",
            "PRAGMA foreign_keys = ON",
            "PRAGMA cache_size(1000)",   # function-call form
            "pragma busy_timeout = 5000",  # case-insensitive
        ],
    )
    def test_pragma_write_blocked(self, sql: str) -> None:
        """Layer 3: PRAGMA name = value mutates connection
        state — best-effort detection."""
        c = SQLiteConnector({"database": ":memory:"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(sql)

    @pytest.mark.parametrize(
        "sql",
        [
            "PRAGMA journal_mode",
            "PRAGMA database_list",
            "PRAGMA table_info(t)",
            "PRAGMA wal_checkpoint",
            "PRAGMA optimize",
            "PRAGMA incremental_vacuum",
        ],
    )
    def test_every_pragma_is_refused(self, sql: str) -> None:
        """PRAGMA is refused in every form on a read-only connection.

        Telling a read PRAGMA from a write by looking for ``=`` missed
        the ones that act without an assignment (``wal_checkpoint``,
        ``optimize``, ``incremental_vacuum``). The connector's own
        introspection reads PRAGMAs on its connection directly, not
        through this gate, so nothing legitimate depends on them here.
        """
        c = SQLiteConnector({"database": ":memory:"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(sql)


class TestEnforceReadOnlyExtensionLoad:
    """Extension loading — arbitrary code execution (layer 4)."""

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT load_extension('mylib.so')",
            "SELECT load_extension('mylib.so', 'init')",
            "select LOAD_EXTENSION('foo')",
        ],
    )
    def test_extension_load_blocked(self, sql: str) -> None:
        """load_extension(...) loads arbitrary code
        from a shared library. Always block on read-only."""
        c = SQLiteConnector({"database": ":memory:"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only(sql)


class TestEnforceReadOnlyAttach:
    """ATTACH DATABASE — refused on a read-only connection."""

    def test_attach_is_refused(self) -> None:
        """ATTACH used to be logged and let through as "configuration".
        It opens (or creates) another database file under the
        connection's credentials, so a read-only connection refuses it."""
        c = SQLiteConnector({"database": ":memory:"})
        with pytest.raises(ReadOnlyViolationError):
            c.enforce_read_only("ATTACH DATABASE 'other.db' AS o")


class TestEnforceReadOnlyAllowed:
    """Read-only queries pass through unchanged."""

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM users",
            "SELECT count(*) FROM orders",
            "SELECT * FROM t WHERE id IN (1, 2, 3)",
            "WITH cte AS (SELECT 1 AS x) SELECT * FROM cte",
            "SELECT 'don''t INSERT' FROM t",  # literal-string false-positive
            "SELECT 'DELETE FROM users' AS warning",
            "EXPLAIN SELECT * FROM t",
            "EXPLAIN QUERY PLAN SELECT * FROM t",
        ],
    )
    def test_allowed(self, sql: str) -> None:
        """Read-only SQL must pass through — including the literal-string
        false-positive case (regex is command-position aware)."""
        c = SQLiteConnector({"database": ":memory:"})
        c.enforce_read_only(sql)  # must not raise


# ─── introspect_scope returns DB list ───────────────────────


class TestIntrospectScopeDatabases:
    @pytest.mark.asyncio
    async def test_main_database_listed(self) -> None:
        """PRAGMA database_list returns 'main' for any
        opened DB; introspect_scope must surface it."""
        c = SQLiteConnector({"database": ":memory:"})
        await c.connect()
        try:
            result = await c.introspect_scope()
            db_names = [d["name"] for d in result["databases"]]
            assert "main" in db_names
        finally:
            await c.disconnect()

    @pytest.mark.asyncio
    async def test_temp_database_filtered(self) -> None:
        """'temp' is per-connection scratch — not user data,
        must be filtered from the wizard's DB list."""
        c = SQLiteConnector({"database": ":memory:"})
        await c.connect()
        try:
            # Force a temp object so 'temp' would appear if not filtered.
            await c._conn.execute("CREATE TEMP TABLE tt (id INTEGER)")
            result = await c.introspect_scope()
            db_names = [d["name"] for d in result["databases"]]
            assert "temp" not in db_names
        finally:
            await c.disconnect()

    @pytest.mark.asyncio
    async def test_table_count_excludes_sqlite_internal(self) -> None:
        """sqlite_* internal tables (autoindex, sequence) must not
        inflate the wizard's table_count or appear as user objects."""
        c = SQLiteConnector({"database": ":memory:"})
        await c.connect()
        try:
            # autoincrement creates sqlite_sequence behind the scenes
            await c._conn.execute(
                "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT)"
            )
            await c._conn.execute("INSERT INTO t DEFAULT VALUES")
            result = await c.introspect_scope()
            main_db = next(d for d in result["databases"] if d["name"] == "main")
            assert main_db["table_count"] == 1  # 't', not 't' + 'sqlite_sequence'
        finally:
            await c.disconnect()


# ─── introspect_scope returns leaf objects ──────────────────


class TestIntrospectScopeObjects:
    @pytest.mark.asyncio
    async def test_table_object(self) -> None:
        """Tables → object_type='table', is_writable_target=True."""
        c = SQLiteConnector({"database": ":memory:"})
        await c.connect()
        try:
            await c._conn.execute("CREATE TABLE orders (id INTEGER)")
            result = await c.introspect_scope()
            tables = [o for o in result["objects"] if o["object_type"] == "table"]
            assert any(o["name"] == "orders" for o in tables)
            for o in tables:
                assert o["is_writable_target"] is True
                assert o["is_federation_route"] is False
        finally:
            await c.disconnect()

    @pytest.mark.asyncio
    async def test_view_object(self) -> None:
        """Views → object_type='view', is_writable_target=False
        (most SQLite views aren't updatable)."""
        c = SQLiteConnector({"database": ":memory:"})
        await c.connect()
        try:
            await c._conn.execute("CREATE TABLE t (id INTEGER)")
            await c._conn.execute("CREATE VIEW v AS SELECT * FROM t")
            result = await c.introspect_scope()
            views = [o for o in result["objects"] if o["object_type"] == "view"]
            assert any(o["name"] == "v" for o in views)
            for o in views:
                assert o["is_writable_target"] is False
        finally:
            await c.disconnect()

    @pytest.mark.asyncio
    async def test_trigger_object(self) -> None:
        """Triggers advertised but is_writable_target=False — they
        execute side-effects on writes, they don't return data."""
        c = SQLiteConnector({"database": ":memory:"})
        await c.connect()
        try:
            await c._conn.execute("CREATE TABLE t (id INTEGER, n INTEGER)")
            await c._conn.execute(
                "CREATE TRIGGER trg AFTER INSERT ON t "
                "BEGIN UPDATE t SET n = n + 1; END"
            )
            result = await c.introspect_scope()
            triggers = [o for o in result["objects"] if o["object_type"] == "trigger"]
            assert any(o["name"] == "trg" for o in triggers)
            for o in triggers:
                assert o["is_writable_target"] is False
        finally:
            await c.disconnect()

    @pytest.mark.asyncio
    async def test_sqlite_internal_objects_filtered(self) -> None:
        """sqlite_* internal objects must not appear in the
        IntrospectedObject list — they're implementation detail."""
        c = SQLiteConnector({"database": ":memory:"})
        await c.connect()
        try:
            await c._conn.execute(
                "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT)"
            )
            await c._conn.execute("INSERT INTO t DEFAULT VALUES")
            result = await c.introspect_scope()
            for o in result["objects"]:
                assert not o["name"].startswith("sqlite_"), (
                    f"sqlite_* internal object leaked: {o['name']}"
                )
        finally:
            await c.disconnect()
