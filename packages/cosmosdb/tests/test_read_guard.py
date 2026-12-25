"""The Cosmos SQL read guard is an allowlist: one SELECT, read keywords, built-ins.

Symptom it prevents: a query that is not a plain SELECT — a write verb another
SQL dialect knows, a user-defined (JavaScript) function, a second statement, or
text the guard cannot lex — reaching the service.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_cosmosdb.read_guard import (
    ALLOWED_FUNCTIONS,
    DENIED_KEYWORDS,
    READ_KEYWORDS,
    enforce_read_only_cosmos,
    is_read_only_cosmos,
    tokenize,
)

BYPASS_ATTEMPTS = [
    # Plain writes / DDL / admin in SQL spellings
    "INSERT INTO c VALUES (1)",
    "UPDATE c SET c.a = 1",
    "DELETE FROM c WHERE c.id = '1'",
    "UPSERT INTO c VALUES (1)",
    "REPLACE INTO c VALUES (1)",
    "CREATE TRIGGER t",
    "DROP CONTAINER c",
    "ALTER CONTAINER c",
    "TRUNCATE c",
    "EXEC sp_run",
    "EXECUTE sproc('x')",
    "CALL p()",
    "GRANT READ ON c TO u",
    "PATCH c SET a = 1",
    # Writes behind a SELECT
    "SELECT * INTO copy FROM c",
    "SELECT * FROM c WHERE EXISTS (DELETE FROM c)",
    "SELECT ARRAY(UPDATE c SET c.a = 1) FROM c",
    "SELECT * FROM c WHERE c.a IN (SELECT VALUE t FROM t IN c.x WHERE (INSERT INTO c VALUES (1)))",
    "SELECT c.a FROM c; DELETE FROM c",
    "SELECT 1;SELECT 2",
    "SELECT 1 ；DROP c",
    # Lowercase / mixed case
    "delete from c",
    "SeLeCt * FrOm c wHeRe 1=1; UpDaTe c set a=1",
    # UDFs / unknown functions / method calls
    "SELECT udf.tax(c.amount) FROM c",
    "SELECT UDF.x(c.a) FROM c",
    "SELECT * FROM c WHERE udf.check(c)",
    "SELECT eval('x') FROM c",
    "SELECT c.a.toString() FROM c",
    "SELECT sp_executesql('x') FROM c",
    # Comments (not Cosmos grammar) and lexing failures
    "SELECT * FROM c -- ; DROP c",
    "SELECT * FROM c /* DELETE */",
    "SELECT 'unterminated FROM c",
    "SELECT * FROM c WHERE (c.a = 1",
    "SELECT * FROM c WHERE c.a = 1)",
    "SELECT `a` FROM c",
    "SELECT $x FROM c",
    "SELECT * FROM c WHERE c.a = 1 \\",
    # Unsupported keywords that are not reads here
    "SELECT * FROM c HAVING COUNT(1) > 1",
    "SELECT CASE WHEN c.a THEN 1 END FROM c",
    "SELECT * FROM c WHERE c.a IS NULL",
    "WITH x AS (SELECT 1) SELECT * FROM x",
    "VALUES (1)",
    # Not text
    "",
    "   ",
    ";",
    None,
    {"query": "SELECT * FROM c"},
    42,
]

LEGITIMATE_READS = [
    "SELECT * FROM c",
    "SELECT * FROM c;",
    "SELECT VALUE COUNT(1) FROM c WHERE c.kind = 'a'",
    "SELECT TOP 10 c.id, c.amount FROM c WHERE c.amount > 5 ORDER BY c.amount DESC",
    "SELECT DISTINCT VALUE c.kind FROM c",
    "SELECT c.kind AS k, COUNT(1) AS n, SUM(c.amount) AS s FROM c GROUP BY c.kind",
    "SELECT c.id, t FROM c JOIN t IN c.tags WHERE ARRAY_CONTAINS(c.tags, @tag)",
    "SELECT * FROM c WHERE EXISTS (SELECT VALUE t FROM t IN c.tags WHERE t = 'x')",
    "SELECT c.id, ARRAY(SELECT VALUE t FROM t IN c.tags) AS ts FROM c",
    "SELECT * FROM c WHERE c.n BETWEEN 1 AND 5 AND NOT IS_NULL(c.x) OFFSET 10 LIMIT 5",
    "SELECT * FROM c WHERE c.name LIKE 'a%' OR STARTSWITH(c.name, 'b', true)",
    "SELECT REPLACE(c.name, 'a', 'b') AS r, LEFT(c.name, 2) AS l FROM c",
    "SELECT IIF(c.a > 1, 'x', 'y') AS v FROM c WHERE c['delete'] = true",
    # Write keywords as data: literals and property names
    "SELECT 'DROP c; DELETE FROM c' AS note FROM c",
    "SELECT c.update, c.delete, c.set, c.insert FROM c",
    'SELECT * FROM c WHERE c["select"] = "UPDATE c SET a=1"',
    "SELECT * FROM root r WHERE r.amount >= -1.5e3",
    "SELECT VALUE {\"k\": c.kind, \"n\": c.amount} FROM c",
    "SELECT DateTimePart('yyyy', c.created_at) AS y FROM c",
]


@pytest.mark.parametrize("query", BYPASS_ATTEMPTS, ids=lambda q: repr(q)[:60])
def test_bypass_attempts_are_refused(query):
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_cosmos(query)
    assert is_read_only_cosmos(query) is False


@pytest.mark.parametrize("query", LEGITIMATE_READS, ids=lambda q: repr(q)[:60])
def test_legitimate_reads_pass(query):
    stmt = enforce_read_only_cosmos(query)
    assert not stmt.text.endswith(";")
    assert is_read_only_cosmos(query) is True


def test_vocabulary_is_pinned():
    assert {"INSERT", "UPDATE", "DELETE", "UPSERT", "REPLACE", "CREATE", "DROP",
            "EXEC", "EXECUTE", "SET", "INTO"} <= DENIED_KEYWORDS
    assert not (DENIED_KEYWORDS & READ_KEYWORDS)
    assert "UDF" not in READ_KEYWORDS
    assert {"COUNT", "SUM", "AVG", "MIN", "MAX", "IS_DEFINED", "ARRAY_CONTAINS"} <= ALLOWED_FUNCTIONS


def test_top_level_helpers():
    stmt = enforce_read_only_cosmos(
        "SELECT * FROM root r WHERE EXISTS (SELECT VALUE t FROM t IN r.tags ORDER BY t)"
    )
    assert stmt.from_alias() == "r"
    assert not stmt.has_top_level("ORDER")
    assert enforce_read_only_cosmos("SELECT * FROM c AS d").from_alias() == "d"
    assert enforce_read_only_cosmos("SELECT TOP 1 * FROM c").has_top_level("TOP")


def test_tokenize_tracks_depth():
    toks = tokenize("SELECT (1) FROM c")
    assert [t.depth for t in toks] == [0, 0, 1, 0, 0, 0]


def test_corpus_sizes():
    assert len(BYPASS_ATTEMPTS) >= 25
    assert len(LEGITIMATE_READS) >= 12
