"""ScopedDuckDB — the runtime sandbox, tested WITHOUT the read guard.

These run raw SQL straight on the engine's cursor to prove the second
layer holds on its own: even a statement the guard missed cannot read
outside the roots, re-open external access, or install extensions.
"""

from __future__ import annotations

import duckdb
import pytest

from datalic_duckdb.scoped.engine import Dataset, EngineSettings, ScopedDuckDB
from datalic_duckdb.scoped.path_scope import PathScope


@pytest.fixture()
def engine(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "orders.csv").write_text("order_id,amount\n1,10.5\n2,20\n")
    (tmp_path / "secret.csv").write_text("token\nhunter2\n")
    eng = ScopedDuckDB(EngineSettings(scope=PathScope.from_roots([str(root)])))
    eng.open()
    yield eng, root, tmp_path
    eng.close()


def _q(eng, sql):
    return eng.run(lambda cur: cur.execute(sql).fetchall())


def test_reads_inside_root(engine):
    eng, root, _ = engine
    assert _q(eng, f"SELECT count(*) FROM read_csv_auto('{root}/orders.csv')") == [(2,)]


@pytest.mark.parametrize("sql", [
    "SELECT * FROM read_csv_auto('{tmp}/secret.csv')",
    "SELECT * FROM read_csv_auto('{root}/../secret.csv')",
    "SELECT * FROM '{tmp}/secret.csv'",
    "SELECT * FROM glob('/etc/*')",
    "SELECT * FROM read_text('/etc/hosts')",
    "SELECT * FROM read_csv_auto('https://example.com/x.csv')",
    "INSTALL spatial",
    "SET enable_external_access = true",
    "SET allowed_directories = ['/']",
    "SET lock_configuration = false",
    "ATTACH '{tmp}/x.duckdb' AS x",
])
def test_runtime_sandbox_blocks_without_the_guard(engine, sql):
    eng, root, tmp = engine
    with pytest.raises(duckdb.Error):
        _q(eng, sql.format(tmp=tmp, root=root))


def test_view_is_created_on_demand(engine):
    eng, root, _ = engine
    ds = Dataset(name="orders", source_sql=f"read_csv_auto('{root}/orders.csv')",
                 kind="file", format="csv", location=f"{root}/orders.csv")
    eng.ensure_view(ds)
    eng.ensure_view(ds)  # idempotent
    assert _q(eng, "SELECT sum(amount) FROM orders") == [(30.5,)]


def test_timeout_interrupts_long_query(engine):
    eng, _, _ = engine
    with pytest.raises(duckdb.Error):
        eng.run(
            lambda cur: cur.execute(
                "SELECT count(*) FROM range(100000000000) a"
            ).fetchall(),
            timeout=0.2,
        )


def test_snapshot_tables_load_before_the_sandbox():
    pa = pytest.importorskip("pyarrow")
    eng = ScopedDuckDB(EngineSettings(
        scope=PathScope.from_roots([]),
        snapshot_tables={("main", "sheet1"): pa.table({"a": [1, 2, 3]})},
    ))
    eng.open()
    try:
        assert _q(eng, "SELECT sum(a) FROM sheet1") == [(6,)]
        with pytest.raises(duckdb.Error):
            _q(eng, "SELECT * FROM read_text('/etc/hosts')")
    finally:
        eng.close()


def test_run_before_open_raises():
    eng = ScopedDuckDB(EngineSettings(scope=PathScope.from_roots([])))
    with pytest.raises(RuntimeError, match="not open"):
        eng.run(lambda cur: None)
