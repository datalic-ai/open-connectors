"""QuestDB read guard: write/DDL/admin refused at any depth, real reads accepted.

The shared sqlglot guard cannot parse QuestDB's SAMPLE BY / LATEST ON /
ASOF JOIN, so this connector owns a token-level guard. These corpora pin
both directions: every bypass refused, every legitimate time-series read
accepted.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS

from datalic_questdb.read_guard import (
    DENIED_FUNCTIONS,
    DENIED_KEYWORDS,
    SHOW_ALLOWED,
    START_KEYWORDS,
    enforce_read_only_questdb,
    is_read_only_questdb,
    statement_kind,
    tokenize,
)

QUESTDB_BYPASSES = [
    "INSERT INTO trades VALUES (now(), 'x', 1.0)",
    "insert into trades select * from trades",
    "UPDATE trades SET price = 0",
    "CREATE TABLE x AS (SELECT * FROM trades)",
    "ALTER TABLE trades DROP COLUMN price",
    "DROP TABLE trades",
    "DROP ALL TABLES",
    "TRUNCATE TABLE trades",
    "RENAME TABLE trades TO t2",
    "COPY trades FROM 'trades.csv'",
    "BACKUP TABLE trades",
    "SNAPSHOT PREPARE",
    "CHECKPOINT CREATE",
    "VACUUM TABLE trades",
    "REINDEX TABLE trades COLUMN sym LOCK EXCLUSIVE",
    "CANCEL QUERY 12",
    "GRANT SELECT ON trades TO bob",
    "REVOKE SELECT ON trades FROM bob",
    "SET TIME ZONE 'UTC'",
    "CALL something()",
    "SELECT * INTO copy_t FROM trades",
    "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x",
    "SELECT * FROM (SELECT * FROM trades) WHERE 1 = 1; DROP TABLE trades",
    "SELECT 1; SELECT 2",
    "/* hi */ DROP TABLE trades",
    "-- note\nDELETE FROM trades",
    "SELECT sleep(10000)",
    "SELECT touch(SELECT * FROM trades)",
    "SELECT simulate_crash('P')",
    "SELECT flush_query_cache()",
    "SELECT reload_config()",
    "SELECT dump_memory_usage()",
    "EXPLAIN UPDATE trades SET price = 1",
    "EXPLAIN DROP TABLE trades",
    "SHOW CREATE TABLE trades",
    "SHOW USERS",
    "ALTER MATERIALIZED VIEW v RESUME WAL",
    "REFRESH MATERIALIZED VIEW v FULL",
    "SELECT 'unterminated",
    "SELECT \"unterminated FROM t",
    "SELECT /* unterminated FROM t",
    "SELECT (1",
    "SELECT 1)",
    "SELECT 1 ； DROP TABLE t",  # full-width semicolon
    "ＤＲＯＰ TABLE t",  # full-width DROP
    "SELECT $1",
    "trades",
    "trades WHERE price > 1",
    "",
    "   ",
    ";",
    None,
    42,
    ["SELECT 1"],
]

LEGITIMATE = [
    "SELECT * FROM trades",
    "SELECT ts, avg(price) FROM trades WHERE ts IN '2024-01-01' SAMPLE BY 1h",
    "SELECT ts, sym, avg(price) FROM trades SAMPLE BY 15m FILL(PREV) ALIGN TO CALENDAR",
    "SELECT ts, avg(price) FROM trades SAMPLE BY 1d FILL(NULL) ALIGN TO CALENDAR TIME ZONE 'Europe/London'",
    "SELECT * FROM trades LATEST ON ts PARTITION BY sym",
    "SELECT * FROM trades t ASOF JOIN quotes q ON (sym)",
    "SELECT * FROM trades LT JOIN quotes ON (sym)",
    "SELECT * FROM trades SPLICE JOIN quotes",
    "SELECT * FROM trades WHERE ts > dateadd('d', -7, now()) LIMIT -10",
    "WITH b AS (SELECT sym, max(price) AS p FROM trades) SELECT * FROM b ORDER BY p DESC",
    "SELECT sym, count() FROM trades GROUP BY sym ORDER BY 2 DESC LIMIT 5",
    "SELECT sym, row_number() OVER (PARTITION BY sym ORDER BY ts) FROM trades",
    "SELECT 'DROP TABLE t; DELETE FROM t' AS note FROM trades",
    "SELECT price /* UPDATE trades SET x = 1 */ FROM trades -- DELETE",
    "SELECT \"update\", \"set\", t.delete FROM trades t",
    "SELECT * FROM tables()",
    "SELECT * FROM table_columns('trades')",
    "SELECT count_distinct(sym) FROM trades;",
    "EXPLAIN SELECT * FROM trades WHERE sym = 'A'",
    "SHOW TABLES",
    "SHOW COLUMNS FROM trades",
    "(SELECT 1) UNION ALL (SELECT 2)",
    "SELECT price::int FROM trades WHERE sym ~ '^A' AND price BETWEEN 1 AND 2.5e3",
]


@pytest.mark.parametrize("sql", QUESTDB_BYPASSES)
def test_questdb_bypass_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_questdb(sql)
    assert is_read_only_questdb(sql) is False


@pytest.mark.parametrize("sql", BYPASS_ATTEMPTS)
def test_shared_corpus_bypass_refused(sql):
    """The cross-dialect bypass corpus from db-core is refused here too."""
    assert is_read_only_questdb(sql) is False


@pytest.mark.parametrize("sql", LEGITIMATE)
def test_legitimate_reads_accepted(sql):
    assert enforce_read_only_questdb(sql) == sql.strip().rstrip(";").rstrip()


def test_vocabulary_is_pinned():
    assert START_KEYWORDS == frozenset({"SELECT", "WITH", "EXPLAIN", "SHOW"})
    assert SHOW_ALLOWED == frozenset({"TABLES", "COLUMNS", "PARTITIONS", "SERVER_VERSION"})
    for kw in ("INSERT", "UPDATE", "DELETE", "CREATE", "ALTER", "DROP", "TRUNCATE",
               "RENAME", "COPY", "BACKUP", "SNAPSHOT", "VACUUM", "REINDEX", "CHECKPOINT",
               "CANCEL", "GRANT", "REVOKE", "SET", "LOCK", "CALL", "INTO"):
        assert kw in DENIED_KEYWORDS
    assert {"sleep", "touch", "simulate_crash"} <= DENIED_FUNCTIONS


def test_tokenize_keeps_literals_whole():
    toks = tokenize("SELECT 'a''b', \"c\"\"d\" FROM t")
    assert [t.kind for t in toks] == ["word", "string", "punct", "qident", "word", "word"]


def test_statement_kind():
    assert statement_kind("(SELECT 1)") == "SELECT"
    assert statement_kind("EXPLAIN SELECT 1") == "EXPLAIN"
