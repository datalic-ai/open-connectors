"""Row cap must keep the query's ORDER BY.

Symptom that motivated this: on Snowflake, ``SELECT seg, COUNT(*) n FROM customer GROUP BY 1
ORDER BY 2 DESC`` came back unsorted because the connector wrapped it as
``SELECT * FROM (<query>) AS _q LIMIT n`` and Snowflake doesn't keep a derived table's order."""

import pytest

from datalic_db_core.row_cap import cap_rows

DIALECTS = ["snowflake", "bigquery", "redshift", "postgres"]


@pytest.mark.parametrize("dialect", DIALECTS)
def test_ordered_select_gets_limit_appended_not_wrapped(dialect):
    out = cap_rows("SELECT a, COUNT(*) AS n FROM t GROUP BY 1 ORDER BY 2 DESC", 101, dialect)
    assert out.endswith("\nLIMIT 101")
    assert "FROM (" not in out


@pytest.mark.parametrize("dialect", DIALECTS)
def test_existing_limit_is_kept(dialect):
    q = "SELECT a FROM t ORDER BY a LIMIT 5"
    assert cap_rows(q, 101, dialect) == q


def test_limit_inside_a_subquery_does_not_count_as_top_level():
    out = cap_rows("SELECT * FROM (SELECT a FROM t LIMIT 5) s ORDER BY a", 101, "postgres")
    assert out.endswith("\nLIMIT 101")


@pytest.mark.parametrize("q", [
    "WITH x AS (SELECT a FROM t) SELECT a FROM x ORDER BY a",
    "SELECT a FROM t UNION ALL SELECT a FROM u ORDER BY a",
])
def test_with_and_union_get_a_top_level_limit(q):
    assert cap_rows(q, 11, "snowflake") == f"{q}\nLIMIT 11"


def test_trailing_semicolon_and_comment():
    assert cap_rows("SELECT a FROM t ORDER BY a;  ", 3, "postgres") == "SELECT a FROM t ORDER BY a\nLIMIT 3"
    assert cap_rows("SELECT a FROM t -- note", 3, "postgres") == "SELECT a FROM t -- note\nLIMIT 3"


def test_non_select_statements_are_left_alone():
    assert cap_rows("SHOW TABLES", 10, "snowflake") == "SHOW TABLES"


def test_unparseable_query_falls_back_to_the_wrap():
    assert cap_rows("SELEC oops FROM", 10, "postgres") == "SELECT * FROM (SELEC oops FROM) AS _q LIMIT 10"
