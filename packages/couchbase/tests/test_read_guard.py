"""SQL++ read guard: writes / DDL / UDFs refused at any depth, real reads accepted."""

from __future__ import annotations

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS

from datalic_couchbase.read_guard import (
    BUILTIN_FUNCTIONS,
    DENIED_KEYWORDS,
    START_KEYWORDS,
    enforce_read_only_sqlpp,
    is_read_only_sqlpp,
    statement_kind,
    tokenize,
)

KS = "`b`.`s`.`c`"

SQLPP_BYPASSES = [
    f"INSERT INTO {KS} (KEY, VALUE) VALUES ('k', {{'a': 1}})",
    f"UPSERT INTO {KS} (KEY, VALUE) VALUES ('k', {{}})",
    f"UPDATE {KS} SET a = 1",
    f"update {KS} unset a",
    f"DELETE FROM {KS} WHERE a = 1",
    f"MERGE INTO {KS} t USING {KS} s ON KEY s.id WHEN MATCHED THEN DELETE",
    f"CREATE PRIMARY INDEX ON {KS}",
    f"CREATE INDEX ix ON {KS}(a)",
    f"BUILD INDEX ON {KS}(ix)",
    f"DROP INDEX ix ON {KS}",
    "CREATE SCOPE `b`.`x`",
    "CREATE COLLECTION `b`.`s`.`x`",
    "DROP COLLECTION `b`.`s`.`c`",
    "ALTER INDEX ix ON `b` WITH {'action': 'move'}",
    "GRANT query_select ON `b` TO someone",
    "REVOKE query_select ON `b` FROM someone",
    "PREPARE p FROM SELECT 1",
    "EXECUTE p",
    "EXECUTE FUNCTION f()",
    "CREATE FUNCTION f() LANGUAGE JAVASCRIPT AS 'x' AT 'lib'",
    "BEGIN TRANSACTION",
    "START TRANSACTION",
    "COMMIT",
    "ROLLBACK",
    "SAVEPOINT sp",
    "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
    f"UPDATE STATISTICS FOR {KS}(a)",
    f"ANALYZE {KS}(a)",
    f"ADVISE SELECT * FROM {KS}",
    f"EXPLAIN DELETE FROM {KS}",
    "EXPLAIN FUNCTION f",
    f"SELECT * FROM {KS} AS d WHERE d.id IN (SELECT RAW x FROM (DELETE FROM {KS} RETURNING META().id) AS x)",
    f"WITH x AS (SELECT 1) UPSERT INTO {KS} VALUES ('k', 1)",
    f"SELECT a FROM {KS} AS d LET z = (UPDATE {KS} SET a = 2 RETURNING a)",
    "SELECT 1; DELETE FROM `b`",
    "SELECT 1 /* ; */ ; DROP INDEX ix ON `b`",
    "/* note */ DELETE FROM `b`",
    "-- note\nINSERT INTO `b` VALUES ('k', 1)",
    "SELECT CURL('http://169.254.169.254/')",
    "SELECT EVALUATE('DELETE FROM `b`')",
    "SELECT myudf(1)",
    "SELECT s.myudf(1)",
    "SELECT default:`b`.`s`.myudf(1)",
    "SELECT `my-udf`(1)",
    "SELECT NEXTVAL FOR `b`.`s`.seq",
    "SELECT NEXT VALUE FOR `b`.`s`.seq",
    "SELECT 'unterminated",
    "SELECT `unterminated FROM b",
    "SELECT /* unterminated",
    "SELECT (1",
    "SELECT [1",
    "SELECT 1 ； DELETE FROM b",
    "ＤＥＬＥＴＥ FROM b",
    "INFER `b` ; DROP INDEX ix ON `b`",
    "(EXPLAIN SELECT 1)",
    "VALUES (1)",
    "",
    "  ",
    ";",
    None,
    7,
    {"statement": "SELECT 1"},
]

LEGITIMATE = [
    f"SELECT d.* FROM {KS} AS d LIMIT 10",
    f"SELECT META(d).id, d.name FROM {KS} AS d WHERE d.type = 'x' ORDER BY d.name DESC LIMIT 5 OFFSET 5",
    f"SELECT d.k, COUNT(*) AS n, SUM(d.v) AS total FROM {KS} AS d GROUP BY d.k HAVING COUNT(*) > 1",
    f"SELECT RAW COUNT(*) FROM {KS}",
    f"SELECT a.name, b.x FROM {KS} AS a JOIN {KS} AS b ON a.ref = META(b).id",
    f"SELECT a.name, b FROM {KS} AS a NEST {KS} AS b ON KEYS a.refs",
    f"SELECT d.name, s FROM {KS} AS d UNNEST d.items AS s WHERE s.qty > 2",
    f"SELECT d FROM {KS} AS d WHERE ANY v IN d.items SATISFIES v.qty > 2 END",
    f"SELECT ARRAY v.x FOR v IN d.items END AS xs FROM {KS} AS d",
    f"WITH top AS (SELECT d.k FROM {KS} AS d LIMIT 3) SELECT t.k FROM top AS t",
    f"SELECT d.a FROM {KS} AS d USE INDEX (ix USING GSI) WHERE d.a IS VALUED",
    f"SELECT a.x FROM {KS} AS a JOIN {KS} AS b USE HASH(BUILD) ON a.k = b.k",
    f"SELECT d.k, ROW_NUMBER() OVER (PARTITION BY d.g ORDER BY d.v) AS rn FROM {KS} AS d",
    f"SELECT IFMISSINGORNULL(d.a, 0) AS a, TYPE(d.b) AS t, DATE_PART_STR(d.ts, 'year') AS y FROM {KS} AS d",
    f"SELECT d.`update`, d.`delete`, d.set FROM {KS} AS d",
    f"SELECT 'DELETE FROM b; DROP INDEX' AS note, \"UPDATE x\" AS n2 FROM {KS} AS d",
    f"SELECT d.a /* UPDATE b SET a = 1 */ FROM {KS} AS d -- DELETE",
    f"SELECT {{'delete': 1, 'n': COUNT(*)}} AS o FROM {KS} AS d",
    f"SELECT d.a FROM {KS} AS d WHERE d.a = $p AND d.b = $1 AND d.c = ?",
    f"EXPLAIN SELECT * FROM {KS} AS d WHERE d.a = 1",
    f"INFER {KS} WITH {{'sample_size': 100}}",
    "SELECT i.name, i.`using` FROM system:indexes AS i",
    "(SELECT RAW 1) UNION ALL (SELECT RAW 2)",
    "SELECT RAW 1;",
]


@pytest.mark.parametrize("stmt", SQLPP_BYPASSES)
def test_bypass_refused(stmt):
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_sqlpp(stmt)
    assert is_read_only_sqlpp(stmt) is False


@pytest.mark.parametrize("stmt", BYPASS_ATTEMPTS)
def test_shared_corpus_refused(stmt):
    """The cross-dialect bypass corpus from db-core is refused here too."""
    assert is_read_only_sqlpp(stmt) is False


@pytest.mark.parametrize("stmt", LEGITIMATE)
def test_legitimate_reads_accepted(stmt):
    assert enforce_read_only_sqlpp(stmt) == stmt.strip().rstrip(";").rstrip()


def test_vocabulary_is_pinned():
    assert START_KEYWORDS == frozenset({"SELECT", "WITH", "EXPLAIN", "INFER"})
    for kw in ("INSERT", "UPSERT", "UPDATE", "DELETE", "MERGE", "CREATE", "DROP", "ALTER",
               "GRANT", "REVOKE", "PREPARE", "EXECUTE", "BEGIN", "COMMIT", "ROLLBACK",
               "SAVEPOINT", "TRANSACTION", "ADVISE", "FUNCTION", "SET", "UNSET"):
        assert kw in DENIED_KEYWORDS
    for fn in ("curl", "evaluate"):
        assert fn not in BUILTIN_FUNCTIONS
    assert {"count", "meta", "array_agg", "ifmissing"} <= BUILTIN_FUNCTIONS


def test_tokenizer_kinds():
    toks = tokenize("SELECT `a``b`, 'x\\'y', $p FROM b")
    assert [t.kind for t in toks] == ["word", "ident", "punct", "string", "punct", "param", "word", "word"]


def test_statement_kind():
    assert statement_kind("(SELECT 1)") == "SELECT"
    assert statement_kind("INFER `b`") == "INFER"
