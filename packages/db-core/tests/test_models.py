"""Tests for shared response models."""

from datalic_db_core.models import (
    ColumnInfo,
    DatabaseStats,
    ExplainResult,
    IndexInfo,
    QueryResponse,
    RunningQuery,
    SchemaResponse,
    SlowQuery,
    TableStats,
)


class TestQueryResponse:
    def test_default_values(self):
        r = QueryResponse()
        assert r.columns == []
        assert r.rows == []
        assert r.row_count == 0
        assert r.execution_time_ms == 0
        assert r.truncated is False

    def test_with_data(self):
        r = QueryResponse(
            columns=["id", "name"],
            rows=[{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}],
            row_count=2,
            execution_time_ms=15,
            database_type="postgresql",
            query="SELECT id, name FROM users",
        )
        assert r.row_count == 2
        assert r.rows[0]["name"] == "Alice"
        assert r.database_type == "postgresql"

    def test_truncated(self):
        r = QueryResponse(
            rows=[{"id": i} for i in range(100)],
            row_count=100,
            truncated=True,
            total_row_count=10000,
        )
        assert r.truncated is True
        assert r.total_row_count == 10000

    def test_next_cursor_defaults_none(self):
        # Offset-paged and single-page results carry no continuation token, so
        # a caller never mistakes an absent cursor for "page from start".
        assert QueryResponse().next_cursor is None

    def test_next_cursor_carries_opaque_token(self):
        # Cursor-paged stores (Redis SCAN, DynamoDB LastEvaluatedKey) hand back
        # an opaque string the caller echoes into the next execute(cursor=…).
        r = QueryResponse(rows=[{"key": "user:1"}], row_count=1, next_cursor="42")
        assert r.next_cursor == "42"


class TestColumnInfo:
    def test_defaults(self):
        c = ColumnInfo(name="email", data_type="string", native_type="varchar(255)")
        assert c.nullable is True
        assert c.primary_key is False
        assert c.foreign_key is None

    def test_primary_key(self):
        c = ColumnInfo(name="id", data_type="integer", native_type="int4", primary_key=True, nullable=False)
        assert c.primary_key is True
        assert c.nullable is False

    def test_foreign_key(self):
        c = ColumnInfo(name="user_id", data_type="integer", native_type="int4", foreign_key="users.id")
        assert c.foreign_key == "users.id"


class TestSchemaResponse:
    def test_with_columns(self):
        s = SchemaResponse(
            name="users",
            database_type="postgresql",
            columns=[
                ColumnInfo(name="id", data_type="integer", native_type="int4"),
                ColumnInfo(name="email", data_type="string", native_type="varchar"),
            ],
            row_count=1000,
        )
        assert len(s.columns) == 2
        assert s.row_count == 1000


class TestDatabaseStats:
    def test_all_fields(self):
        s = DatabaseStats(
            database_name="mydb",
            database_type="postgresql",
            version="PostgreSQL 16.2",
            total_size="2.4 GB",
            total_size_bytes=2400000000,
            table_count=42,
            active_connections=12,
        )
        assert s.table_count == 42
        assert s.active_connections == 12


class TestTableStats:
    def test_with_extra(self):
        s = TableStats(
            name="orders",
            row_count=50000,
            total_size="128 MB",
            total_size_bytes=128000000,
            extra={"dead_tuples": 150, "last_vacuum": "2026-03-30"},
        )
        assert s.extra["dead_tuples"] == 150


class TestIndexInfo:
    def test_unique_index(self):
        i = IndexInfo(
            name="users_email_key",
            table="users",
            columns=["email"],
            index_type="btree",
            unique=True,
            size="4 MB",
        )
        assert i.unique is True
        assert i.columns == ["email"]


class TestExplainResult:
    def test_with_analyze(self):
        e = ExplainResult(
            plan_text="Seq Scan on users",
            estimated_cost=100.5,
            estimated_rows=1000,
            actual_time_ms=12.3,
        )
        assert e.actual_time_ms == 12.3
        assert e.estimated_rows == 1000


class TestSlowQuery:
    def test_fields(self):
        q = SlowQuery(
            query="SELECT * FROM orders WHERE status = 'pending'",
            avg_time_ms=450.5,
            total_time_ms=9010.0,
            calls=20,
        )
        assert q.calls == 20
        assert q.avg_time_ms == 450.5


class TestRunningQuery:
    def test_fields(self):
        q = RunningQuery(
            pid="12345",
            query="SELECT * FROM big_table",
            state="active",
            duration_ms=5000,
            user="admin",
        )
        assert q.state == "active"
        assert q.duration_ms == 5000
