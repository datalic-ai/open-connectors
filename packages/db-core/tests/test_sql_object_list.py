"""BaseSQLObjectListMixin — the shared ANSI/information_schema object-list base.

Pins the dispatch skeleton (category set drives the tree, unknown category
raises, ANSI handlers compose information_schema SQL with the schema inlined as
a validated literal) without a live DB. A fake `_execute_stats_query` records
the composed SQL and returns canned rows.
"""

import asyncio

import pytest

from datalic_db_core import (
    BaseSQLObjectListMixin,
    CAT_SCHEMAS,
    CAT_TABLES,
    CAT_VIEWS,
    CAT_MATVIEWS,
    CAT_SEQUENCES,
    CAT_FUNCTIONS,
    CAT_PROCEDURES,
    CAT_TRIGGERS,
    SupportsObjectList,
    DbObject,
)


class _FakeConn(BaseSQLObjectListMixin):
    """Minimal driver: records SQL, returns rows keyed by a substring match."""

    OBJECT_CATEGORIES = [CAT_SCHEMAS, CAT_TABLES, CAT_VIEWS]

    def __init__(self, rows_by_marker=None):
        self._schema = "public"
        self.calls = []
        self._rows = rows_by_marker or {}

    async def _execute_stats_query(self, query, params=None):
        self.calls.append(query)
        for marker, rows in self._rows.items():
            if marker in query:
                return rows
        return []


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def test_satisfies_protocol():
    assert isinstance(_FakeConn(), SupportsObjectList)


def test_categories_returned_verbatim():
    cats = _run(_FakeConn().list_object_categories())
    assert [c.key for c in cats] == ["schemas", "tables", "views"]


def test_unknown_category_raises():
    with pytest.raises(ValueError, match="unknown object category: bogus"):
        _run(_FakeConn().list_objects("bogus"))


def test_declared_but_unhandled_category_raises():
    """A category in OBJECT_CATEGORIES with no listing handler fails loudly
    rather than returning an empty list."""

    class _NoHandler(_FakeConn):
        OBJECT_CATEGORIES = [CAT_MATVIEWS]  # base wires no matviews handler

    with pytest.raises(ValueError, match="unhandled object category: matviews"):
        _run(_NoHandler().list_objects("matviews"))


def test_tables_compose_ansi_sql_with_inlined_schema():
    c = _FakeConn({"information_schema.tables": [{"table_name": "orders"}]})
    objs = _run(c.list_objects("tables"))
    assert c.calls[0] == (
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'public' AND table_type = 'BASE TABLE' "
        "ORDER BY table_name"
    )
    assert objs == [DbObject("orders", "tables", namespace="public", native_type="BASE TABLE")]


def test_views_use_information_schema_views():
    c = _FakeConn({"information_schema.views": [{"table_name": "v_sales"}]})
    objs = _run(c.list_objects("views"))
    assert "FROM information_schema.views" in c.calls[0]
    assert objs[0].category == "views" and objs[0].native_type == "VIEW"


def test_namespace_overrides_default_schema():
    c = _FakeConn({"information_schema.tables": []})
    _run(c.list_objects("tables", namespace="sales"))
    assert "table_schema = 'sales'" in c.calls[0]


def test_schemas_filters_information_schema_itself():
    c = _FakeConn({"information_schema.schemata": [
        {"schema_name": "public"}, {"schema_name": "information_schema"},
    ]})
    objs = _run(c.list_objects("schemas"))
    assert [o.name for o in objs] == ["public"]


def test_handlers_tolerate_uppercase_result_keys():
    """Every ANSI handler reads columns case-insensitively, so a driver that
    returns UPPERCASE information_schema column names (MySQL/Snowflake) lists
    objects instead of raising KeyError. Symptom that motivated this: a MySQL
    connection whose server returned SCHEMA_NAME showed an empty object tree.
    """
    class _AllCats(_FakeConn):
        OBJECT_CATEGORIES = [
            CAT_SCHEMAS, CAT_TABLES, CAT_VIEWS, CAT_SEQUENCES,
            CAT_FUNCTIONS, CAT_PROCEDURES, CAT_TRIGGERS,
        ]

    c = _AllCats({
        "information_schema.schemata": [{"SCHEMA_NAME": "public"}, {"SCHEMA_NAME": "information_schema"}],
        "information_schema.tables": [{"TABLE_NAME": "orders"}],
        "information_schema.views": [{"TABLE_NAME": "v_sales"}],
        "information_schema.sequences": [{"SEQUENCE_NAME": "seq_id"}],
        # routines feed both functions and procedures handlers
        "information_schema.routines": [{"ROUTINE_NAME": "do_thing"}],
        "information_schema.triggers": [{"TRIGGER_NAME": "trg", "EVENT_OBJECT_TABLE": "orders"}],
    })
    assert [o.name for o in _run(c.list_objects("schemas"))] == ["public"]
    assert [o.name for o in _run(c.list_objects("tables"))] == ["orders"]
    assert [o.name for o in _run(c.list_objects("views"))] == ["v_sales"]
    assert [o.name for o in _run(c.list_objects("sequences"))] == ["seq_id"]
    assert [o.name for o in _run(c.list_objects("functions"))] == ["do_thing"]
    assert [o.name for o in _run(c.list_objects("procedures"))] == ["do_thing"]
    trg = _run(c.list_objects("triggers"))
    assert trg[0].name == "trg" and trg[0].meta == {"table": "orders"}


def test_subclass_can_add_handler_for_extra_category():
    """Overriding _object_handlers wires a non-ANSI category (the matview /
    index / event pattern the close dialects use)."""

    class _WithMatviews(_FakeConn):
        OBJECT_CATEGORIES = [CAT_TABLES, CAT_MATVIEWS]

        def _object_handlers(self):
            return {**super()._object_handlers(), "matviews": self._list_matviews}

        async def _list_matviews(self, schema):
            await self._execute_stats_query(f"SELECT mv FROM pg_matviews WHERE schemaname = '{schema}'")
            return [DbObject("mv_daily", "matviews", namespace=schema, native_type="MATERIALIZED VIEW")]

    objs = _run(_WithMatviews().list_objects("matviews"))
    assert objs[0].name == "mv_daily" and objs[0].category == "matviews"
