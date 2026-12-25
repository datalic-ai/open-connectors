"""SQLite SupportsObjectSearch — sqlite_master + PRAGMA column scan, ranked.

No live DB — a fake aiosqlite connection serves canned rows keyed by a substring
of each composed SQL: the sqlite_master name scan, the user-table list, and the
per-table PRAGMA table_info column scan. Asserts the LIKE pattern + cap, the
row→DbObject mapping per source, column-meta, ranking, and the final cap.
"""

import asyncio
from contextlib import asynccontextmanager

from datalic_db_core import MATCH_EXACT, SupportsObjectSearch
from datalic_sqlite.connector import SQLiteConnector


class _Cursor:
    def __init__(self, rows):
        self._rows = rows

    async def fetchall(self):
        return self._rows


class _Conn:
    """Fake aiosqlite connection: records (sql, params), returns canned rows.

    ``rows_by_match`` maps a substring of the SQL to its row list. The search
    issues three query shapes — the master name scan ("name LIKE ?"), the user
    table list ("type = 'table'"), and one PRAGMA per table — so a test seeds
    each by a distinguishing substring. PRAGMA rows are keyed by the quoted
    table name they target.
    """

    def __init__(self, rows_by_match=None):
        self.calls = []
        self._rows_by_match = rows_by_match or {}

    @asynccontextmanager
    async def execute(self, sql, *params):
        self.calls.append((sql, params[0] if params else ()))
        rows = []
        for match, r in self._rows_by_match.items():
            if match in sql:
                rows = r
                break
        yield _Cursor(rows)


def _connector(rows_by_match=None):
    c = SQLiteConnector.__new__(SQLiteConnector)
    c._read_only = False
    c._conn = _Conn(rows_by_match)
    return c


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsObjectSearch)


def test_name_scan_uses_like_pattern_and_cap():
    c = _connector()
    asyncio.run(c.search_objects("ord", limit=10))
    sql, params = c._conn.calls[0]
    assert "name LIKE ?" in sql and "NOT LIKE 'sqlite_%'" in sql
    assert params == ("%ord%", 200)


def test_master_rows_map_to_categories():
    c = _connector({
        "name LIKE ?": [
            {"type": "table", "name": "orders", "tbl_name": None},
            {"type": "view", "name": "order_view", "tbl_name": None},
            {"type": "index", "name": "idx_order", "tbl_name": "orders"},
            {"type": "trigger", "name": "trg_order", "tbl_name": "orders"},
        ],
    })
    hits = asyncio.run(c.search_objects("order"))
    by_name = {h.name: h.category for h in hits}
    assert by_name["orders"] == "tables"
    assert by_name["order_view"] == "views"
    assert by_name["idx_order"] == "indexes"
    assert by_name["trg_order"] == "triggers"


def test_index_and_trigger_carry_table_meta():
    c = _connector({
        "name LIKE ?": [
            {"type": "index", "name": "idx_order", "tbl_name": "orders"},
            {"type": "trigger", "name": "trg_order", "tbl_name": "orders"},
        ],
    })
    hits = asyncio.run(c.search_objects("order"))
    meta = {h.name: h.meta.get("table") for h in hits}
    assert meta == {"idx_order": "orders", "trg_order": "orders"}


def test_column_hit_carries_table_in_meta():
    c = _connector({
        "type = 'table'": [{"name": "line_items"}],
        '"line_items"': [{"name": "order_id"}, {"name": "qty"}],
    })
    hits = asyncio.run(c.search_objects("order"))
    cols = [h for h in hits if h.category == "columns"]
    assert len(cols) == 1
    assert cols[0].name == "order_id" and cols[0].meta["table"] == "line_items"


def test_results_are_ranked_across_sources():
    # An exact column match should outrank a substring table-name match.
    c = _connector({
        "name LIKE ?": [{"type": "table", "name": "customer_status", "tbl_name": None}],
        "type = 'table'": [{"name": "orders"}],
        '"orders"': [{"name": "status"}],
    })
    hits = asyncio.run(c.search_objects("status"))
    assert hits[0].name == "status" and hits[0].meta["match"] == MATCH_EXACT


def test_limit_caps_final_result():
    c = _connector({
        "name LIKE ?": [
            {"type": "table", "name": f"orders_{i}", "tbl_name": None}
            for i in range(20)
        ],
    })
    hits = asyncio.run(c.search_objects("orders", limit=5))
    assert len(hits) == 5
