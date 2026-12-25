"""read_rows / count_rows — data-grid paging.

Symptom that motivated these: opening a Pinecone index in the grid
failed because the connector had no read_rows (it is called for
every non-native family); a live run against a real project confirmed it.
"""

import asyncio

import pytest

from tests.fakes import FakeIndex, FakePinecone, POD_MODEL, SERVERLESS_MODEL, make_connector


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _records(n):
    return {f"r{i:02d}": {"id": f"r{i:02d}", "metadata": {"n": i}} for i in range(n)}


def _conn(n=7, page=3):
    ids = sorted(_records(n))
    pages = []
    for p in range(0, n, page):
        nxt = f"page-{p // page + 1}" if p + page < n else None
        pages.append({"vectors": [{"id": i} for i in ids[p:p + page]],
                      "pagination": {"next": nxt} if nxt else {}})
    idx = FakeIndex(
        stats={"namespaces": {"": {"vector_count": 2}, "demo": {"vector_count": n}},
               "total_vector_count": n + 2},
        records=_records(n), list_pages=pages,
    )
    return make_connector(FakePinecone([SERVERLESS_MODEL, POD_MODEL],
                                       data={"products": idx, "legacy": FakeIndex()})), idx


def test_read_rows_pages_list_then_fetches_the_window():
    conn, idx = _conn()
    r = _run(conn.read_rows("products/demo", limit=3, offset=2))
    assert [row["id"] for row in r.rows] == ["r02", "r03", "r04"]
    assert r.rows[0]["n"] == 2 and r.database_type == "pinecone"
    assert r.truncated is True
    assert all(kw.get("namespace") == "demo" for op, kw in idx.calls if op != "describe_index_stats")
    assert [op for op, _ in idx.calls].count("fetch") == 1


def test_read_rows_last_page_not_truncated_and_schema_form():
    conn, _ = _conn()
    r = _run(conn.read_rows("demo", limit=10, offset=5, schema="products"))
    assert [row["id"] for row in r.rows] == ["r05", "r06"] and r.truncated is False


def test_read_rows_refuses_sort_bad_args_and_pod_index():
    conn, _ = _conn()
    with pytest.raises(ValueError, match="cannot sort"):
        _run(conn.read_rows("products", limit=5, order_by="n"))
    with pytest.raises(ValueError, match="limit"):
        _run(conn.read_rows("products", limit=0))
    with pytest.raises(ValueError, match="at most"):
        _run(conn.read_rows("products", limit=10, offset=10_000))
    with pytest.raises(ValueError, match="serverless-only"):
        _run(conn.read_rows("legacy", limit=5))


def test_count_rows_index_and_namespace():
    conn, _ = _conn()
    assert _run(conn.count_rows("products")) == 9
    assert _run(conn.count_rows("products/demo")) == 7
    assert _run(conn.count_rows("products/missing")) == 0
