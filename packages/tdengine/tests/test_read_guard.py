"""Read-guard corpus: allowed TDengine reads and refused bypass attempts."""
from __future__ import annotations

import pytest

from datalic_tdengine.read_guard import MAX_SQL_CHARS, TDengineWriteRefused, assert_read_only, has_top_level_limit

ALLOWED = [
    "SELECT * FROM shop.sensors LIMIT 10",
    "select avg(temperature) from sensors where ts >= now - 1h partition by warehouse interval(10m) fill(prev);",
    "SELECT _wstart, warehouse, MAX(humidity) FROM sensors INTERVAL(1h)",
    "SHOW STABLES",
    "SHOW shop.TABLES",
    "DESCRIBE shop.sensors",
    "DESC sensors",
    "SELECT * FROM sensors WHERE zone = 'insert into x'",  # keyword inside a literal is data
    'SELECT * FROM sensors WHERE zone = "drop table"',
    "SELECT `insert` FROM `create`",  # backtick identifiers named like keywords
    "SELECT 1 -- delete everything\n",
    "SELECT /* drop */ 1",
    "(SELECT tbname FROM sensors)",
    "SELECT * FROM sensors WHERE zone = 'it''s'",
    "SELECT * FROM sensors WHERE zone = 'a\\'b'",
    "SELECT LTRIM(zone) FROM sensors",
]

REFUSED = [
    "",
    ";",
    "-- only a comment",
    "INSERT INTO d1 VALUES (NOW, 1)",
    "insert into d1 using sensors tags('a') values(now, 1)",
    "SELECT * FROM sensors; DROP DATABASE shop",
    "SELECT * FROM sensors;DELETE FROM sensors",
    "SELECT * INTO t2 FROM sensors",
    "CREATE TABLE t (ts TIMESTAMP, v INT)",
    "CREATE STREAM s INTO out AS SELECT * FROM sensors",
    "DROP TABLE sensors",
    "ALTER TABLE sensors ADD COLUMN x INT",
    "DELETE FROM sensors WHERE ts < now",
    "KILL QUERY 'x'",
    "GRANT ALL ON shop.* TO bob",
    "REVOKE READ ON shop.* FROM bob",
    "USE shop",
    "RESET QUERY CACHE",
    "BALANCE VGROUP",
    "COMPACT DATABASE shop",
    "TRIM DATABASE shop",
    "REDISTRIBUTE VGROUP 2 DNODE 1",
    "SPLIT VGROUP 2",
    "MERGE VGROUP 2 3",
    "FLUSH DATABASE shop",
    "RESTORE DNODE 1",
    "SELECT * FROM sensors WHERE zone = 'unterminated",
    "SELECT /* unterminated",
    "SELECT 1 # comment",
    "SELECT 1\x00",
    "SELECT/**/1;/**/DROP TABLE sensors",
    "SELECT 1 --x\n; DROP TABLE sensors",
    "SELECT `a` FROM t; DROP TABLE t",
    "EXPLAIN SELECT 1",
    "WITH x AS (SELECT 1) SELECT * FROM x",
    "SELECT * FROM (DELETE FROM sensors)",
    "SHOW CREATE TABLE sensors; ALTER USER root PASS 'x'",
    "S" + "ELECT 1" + " " * MAX_SQL_CHARS,
    "SELECT TRIM(zone) FROM sensors",  # TRIM is refused even as a function name (fail closed)
    "ALTER LOCAL 'debugFlag' '143'",
    "SUBSCRIBE TO topic",
]


@pytest.mark.parametrize("sql", ALLOWED)
def test_allowed_reads(sql: str) -> None:
    assert assert_read_only(sql)


@pytest.mark.parametrize("sql", REFUSED)
def test_refused(sql: str) -> None:
    with pytest.raises(TDengineWriteRefused):
        assert_read_only(sql)


@pytest.mark.parametrize("bad", [None, 1, b"SELECT 1", ["SELECT 1"], {"sql": "SELECT 1"}])
def test_non_string_refused(bad: object) -> None:
    with pytest.raises(TDengineWriteRefused):
        assert_read_only(bad)


def test_trailing_semicolons_stripped() -> None:
    assert assert_read_only("SELECT 1 ;; ") == "SELECT 1"


def test_top_level_limit_detection() -> None:
    assert has_top_level_limit("SELECT * FROM t LIMIT 5")
    assert not has_top_level_limit("SELECT * FROM (SELECT * FROM t LIMIT 5)")
    assert not has_top_level_limit("SELECT * FROM t WHERE x = 'LIMIT 5'")
    assert not has_top_level_limit("SELECT * FROM t SLIMIT 5")
