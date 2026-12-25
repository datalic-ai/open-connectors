"""Destructive SQL keyword set tests.

The regression-pinned coverage (parametrized over every keyword,
literal-string false-positive, multi-statement, CTE-with-mutation) is
load-bearing.

The ``test_security.py::TestDestructiveKeywordSource`` class still pins
the membership contract ("the tuple contains exactly these keywords");
this file pins the *behavior* of ``is_destructive_sql`` + the
command-position-aware regex.
"""

from __future__ import annotations

import pytest

from datalic_db_core import DESTRUCTIVE_SQL_KEYWORDS, compile_destructive_regex
from datalic_db_core.sql_keywords import is_destructive_sql


def test_destructive_sql_keywords_pinned() -> None:
    """Pin the exact tuple so removing one is a deliberate diff with a
    visible test failure.

    If you have a legitimate reason to add or remove a keyword, update
    this test in the same commit and explain in the commit body.
    """
    assert DESTRUCTIVE_SQL_KEYWORDS == (
        "DROP",
        "DELETE",
        "UPDATE",
        "INSERT",
        "ALTER",
        "TRUNCATE",
        "CREATE",
        "GRANT",
        "REVOKE",
        "REPLACE",
        "MERGE",
    )


class TestIsDestructiveSql:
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
            "CREATE TABLE t (id INT)",
            "GRANT SELECT ON t TO u",
            "REVOKE ALL FROM u",
            "REPLACE INTO t VALUES (1)",  # MySQL
            "MERGE INTO target USING source ON ...",
        ],
    )
    def test_destructive_caught(self, sql: str) -> None:
        assert is_destructive_sql(sql), f"should reject: {sql!r}"

    @pytest.mark.parametrize(
        "sql",
        [
            "SELECT * FROM users",
            "SELECT count(*) FROM orders WHERE status = 'pending'",
            "SELECT 'don''t INSERT' FROM t",  # literal-string false-positive
            "SELECT 'DELETE FROM users' AS warning",
            "SELECT * FROM t -- INSERT INTO t VALUES (1) was the old query",
            "SELECT * FROM t /* INSERT? not anymore */ WHERE id = 1",
            "WITH cte AS (SELECT 1) SELECT * FROM cte",
            "SHOW TABLES",
            "DESCRIBE t",
            "EXPLAIN SELECT * FROM t",
        ],
    )
    def test_safe_passes(self, sql: str) -> None:
        assert not is_destructive_sql(sql), f"should allow: {sql!r}"

    def test_multi_statement(self) -> None:
        """Statement-separator handling: a destructive keyword after ``;``
        is still detected even if the first statement is read-only."""
        assert is_destructive_sql("SELECT 1; INSERT INTO t VALUES (1)")

    def test_cte_with_mutation(self) -> None:
        """CTE close ``)`` followed by destructive keyword is detected."""
        assert is_destructive_sql(
            "WITH cte AS (SELECT 1) DELETE FROM users WHERE id IN (SELECT * FROM cte)"
        )


class TestCompileDestructiveRegex:
    def test_returns_compiled_pattern(self) -> None:
        import re

        rx = compile_destructive_regex()
        assert isinstance(rx, re.Pattern)

    def test_custom_keyword_set(self) -> None:
        rx = compile_destructive_regex(keywords=("FOO",))
        assert rx.search("FOO bar")
        assert not rx.search("INSERT INTO t")


class TestIsDestructiveSqlUsesTheAstGuard:
    """``is_destructive_sql`` = "not a pure read", decided on the parse tree.

    Symptom that motivated this: the keyword regex let these through as reads,
    and the CLI, the MCP server, cross-db and the SDK all gate on this function.
    """

    @pytest.mark.parametrize(
        "sql, dialect",
        [
            ("WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d", "postgresql"),
            ("SELECT * INTO copy_t FROM t", "postgresql"),
            ("EXPLAIN ANALYZE DELETE FROM t", "postgresql"),
            ("SELECT * FROM t FOR UPDATE", "postgresql"),
            ("SELECT nextval('s')", "postgresql"),
            ("CALL p()", ""),
            ("SET search_path TO x", "postgresql"),
            ("", ""),
            ("this is not sql at all ((", ""),
        ],
    )
    def test_non_reads_are_destructive(self, sql: str, dialect: str) -> None:
        assert is_destructive_sql(sql, dialect=dialect), sql

    def test_dialect_selects_the_parser(self) -> None:
        assert not is_destructive_sql("SELECT `a` FROM `t`", dialect="mysql")
        assert not is_destructive_sql("SELECT TOP 5 [a] FROM [t]", dialect="sqlserver")

    def test_signature_stays_positional_compatible(self) -> None:
        assert is_destructive_sql("DROP TABLE t") is True
        assert is_destructive_sql("SELECT 1") is False
