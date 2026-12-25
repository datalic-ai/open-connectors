"""The AQL read guard refuses every write shape and keeps real reads working.

Symptom the guard exists to prevent: a keyword check over raw text let a
REMOVE inside a LET subquery through, and refused reads whose string
literals or attribute names happened to spell a write keyword.
"""

from __future__ import annotations

import pytest

from datalic_arangodb.read_guard import (
    DENIED_FUNCTIONS,
    READ_KEYWORDS,
    START_KEYWORDS,
    WRITE_KEYWORDS,
    enforce_filter_expression,
    enforce_read_only_aql,
    is_read_only_aql,
    split_with_prefix,
)
from datalic_db_core.read_guard import ReadOnlyQueryError

BYPASS_ATTEMPTS = [
    "INSERT {a: 1} INTO c",
    "FOR d IN c REMOVE d IN c",
    "FOR d IN c UPDATE d WITH {x: 1} IN c",
    "FOR d IN c REPLACE d WITH {x: 1} IN c",
    "UPSERT {a: 1} INSERT {a: 1} UPDATE {} IN c",
    "FOR d IN c INSERT d INTO archive RETURN NEW",
    "LET x = (FOR d IN c REMOVE d IN c) RETURN x",
    "FOR d IN c LET y = (FOR e IN d.items UPDATE e WITH {} IN items) RETURN d",
    "RETURN (FOR d IN c INSERT {} INTO c RETURN 1)",
    "FOR d IN c FILTER LENGTH((FOR x IN c REMOVE x IN c RETURN 1)) > 0 RETURN d",
    "for d in c remove d in c",
    "For d In c UpSeRt {a: 1} INSERT {} UPDATE {} IN c",
    "/* RETURN 1 */ REMOVE 'k' IN c",
    "// note\nINSERT {} INTO c",
    "FOR d IN c /* hide */ REMOVE d IN c RETURN 1",
    "RETURN MYNS::EVIL()",
    "FOR d IN c RETURN my::func::chain(d)",
    "RETURN SLEEP(10)",
    "RETURN CALL('SLEEP', 10)",
    "RETURN APPLY('SLEEP', [10])",
    "RETURN V8(1)",
    "RETURN 1; REMOVE 'k' IN c",
    "RETURN 1;",
    "RETURN 'unterminated",
    "RETURN 1 /* unterminated",
    "RETURN `unterminated",
    "FOR d IN c RETURN (d",
    "FOR d IN c RETURN d)",
    "REMOVE",
    "COLLECT x = 1 RETURN x",
    "SORT 1 RETURN 1",
    "",
    "   ",
    "RETURN 1 ； REMOVE 'k' IN c",
    "x ? REMOVE : y",
    "FOR d IN c RETURN d ? REMOVE : 1",
]

NON_STRING = [None, 1, ["RETURN 1"], {"query": "RETURN 1"}]

LEGITIMATE_READS = [
    "FOR d IN c RETURN d",
    "FOR d IN c FILTER d.status == 'done' SORT d.ts DESC LIMIT 10, 20 RETURN d",
    "FOR d IN c COLLECT k = d.kind AGGREGATE n = COUNT(1), s = SUM(d.v) RETURN {k, n, s}",
    "FOR d IN c COLLECT k = d.kind WITH COUNT INTO n RETURN {k, n}",
    "FOR d IN c COLLECT k = d.kind INTO groups RETURN {k, n: LENGTH(groups)}",
    "WITH people FOR v, e, p IN 1..3 OUTBOUND 'people/1' knows RETURN p",
    "FOR v IN 1..2 ANY @start GRAPH 'social' OPTIONS {uniqueVertices: 'path'} RETURN v",
    "FOR p IN OUTBOUND K_SHORTEST_PATHS 'a/1' TO 'a/9' GRAPH 'g' LIMIT 3 RETURN p",
    "FOR v, e, p IN 1..5 OUTBOUND 'a/1' e1 PRUNE v.stop == true RETURN v",
    "LET xs = (FOR x IN c RETURN x.v) RETURN {n: LENGTH(xs), avg: AVERAGE(xs)}",
    "FOR d IN @@coll FILTER d.@attr == @val RETURN d",
    "RETURN 'INSERT INTO c; REMOVE d IN c'",
    "FOR d IN c RETURN {remove: d.remove, update: d.update, `insert`: 1}",
    "FOR d IN c FILTER d.`replace` != null RETURN d.upsert",
    "FOR d IN c // REMOVE d IN c\nRETURN d",
    "FOR d IN c /* UPDATE d WITH {} IN c */ RETURN d",
    "FOR d IN c WINDOW d.ts WITH {preceding: 1} AGGREGATE s = SUM(d.v) RETURN s",
    "FOR d IN view SEARCH ANALYZER(d.text IN TOKENS('x', 'text_en'), 'text_en') RETURN d",
    "FOR d IN c FILTER d.name LIKE 'a%' AND d.n IN [1, 2] AND NOT d.x RETURN DISTINCT d.k",
    "RETURN DOCUMENT('c/1')",
    "RETURN COLLECTION_COUNT('c')",
    "FOR d IN c FILTER d.created_by == 'x' RETURN d.updated_at",
]


@pytest.mark.parametrize("query", BYPASS_ATTEMPTS)
def test_bypass_attempts_are_refused(query: str) -> None:
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_aql(query)
    assert is_read_only_aql(query) is False


@pytest.mark.parametrize("query", NON_STRING)
def test_non_string_is_refused(query: object) -> None:
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_aql(query)


@pytest.mark.parametrize("query", LEGITIMATE_READS)
def test_legitimate_reads_pass(query: str) -> None:
    assert enforce_read_only_aql(query) == query.strip()


def test_guard_error_is_a_value_error() -> None:
    with pytest.raises(ValueError):
        enforce_read_only_aql("REMOVE 'k' IN c")


def test_vocabulary_is_pinned() -> None:
    assert WRITE_KEYWORDS == frozenset({"INSERT", "UPDATE", "REPLACE", "REMOVE", "UPSERT"})
    assert START_KEYWORDS == frozenset({"FOR", "LET", "RETURN", "WITH"})
    assert DENIED_FUNCTIONS == frozenset({"SLEEP", "CALL", "APPLY", "V8"})
    assert not (WRITE_KEYWORDS & READ_KEYWORDS)


@pytest.mark.parametrize("expr", [
    "d.status == 'x'", "d.n > 1 AND d.k IN ['a', 'b']", "LENGTH(d.tags) > 0",
])
def test_filter_expression_accepts_expressions(expr: str) -> None:
    assert enforce_filter_expression(expr) == expr


@pytest.mark.parametrize("expr", [
    "true) RETURN d", "d.x == 1 RETURN 1", "d.x) LET y = (REMOVE 'k' IN c",
    "true LIMIT 1", "", "SLEEP(1)", "d.x == 1 /*",
])
def test_filter_expression_refuses_clauses(expr: str) -> None:
    with pytest.raises(ReadOnlyQueryError):
        enforce_filter_expression(expr)


def test_split_with_prefix() -> None:
    assert split_with_prefix("WITH a, b FOR v IN 1 OUTBOUND 'a/1' e RETURN v") == (
        "WITH a, b", "FOR v IN 1 OUTBOUND 'a/1' e RETURN v",
    )
    assert split_with_prefix("FOR d IN c RETURN d") == ("", "FOR d IN c RETURN d")
