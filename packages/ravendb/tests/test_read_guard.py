"""RQL read guard: one `from` statement, read keywords only, no JavaScript.

The bypass corpus covers what a keyword regex misses: write clauses after
a read, JavaScript in projections and function declarations, keywords
hidden by comments or case, chained statements and lexer edge cases.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_guard import ReadOnlyQueryError

from datalic_ravendb.read_guard import (
    CLAUSE_KEYWORDS,
    DENIED_FUNCTIONS,
    DENIED_KEYWORDS,
    READ_KEYWORDS,
    enforce_read_only_rql,
    enforce_rql_predicate,
    is_read_only_rql,
    tokenize,
    validate_field_path,
)

BYPASS_ATTEMPTS = [
    # Patch-by-query and JavaScript bodies
    "from Orders update { this.Freight = 0; }",
    "from Orders as o update { put('orders/1', {}); }",
    "from Orders where Freight > 1 update { del(id(this)); }",
    "FROM Orders UPDATE { this.x = 1 }",
    "from Orders uPdAtE { }",
    "from Orders update",
    "from Orders as o update{this.a=1}",
    # declare function (JavaScript) and JS projections
    "declare function f(o) { return o; } from Orders as o select f(o)",
    "DECLARE FUNCTION f(o) { return o } from Orders",
    "from Orders as o select { Name: o.Company }",
    "from Orders as o select { x: (function(){ return 1; })() }",
    "from Orders select f(o) declare function f(o) {}",
    # Keywords hidden by comments still count after a comment ends
    "from Orders /* read */ update { this.a = 1 }",
    "from Orders // note\n update { this.a = 1 }",
    # Graph / with queries are not reviewed
    "match (Orders as o)-[Lines]->(Products as p)",
    "with { from Orders } as o match (o)",
    "from Orders with x",
    # Multi-statement and lexer evasions
    "from Orders; from Orders update { }",
    "from Orders; delete",
    "from Orders ; from Products",
    "from Orders； update { }",  # full-width semicolon
    "from Orders where Name = 'x",  # unterminated string
    "from Orders /* never closed",
    "from Orders where (Freight > 1",
    "from Orders where Freight > 1)",
    "from Orders where x = 1 \u0000",
    # Must start with from
    "select * from Orders",
    "update Orders set x = 1",
    "delete from Orders",
    "Orders",
    "",
    "   ",
    ";",
    "// only a comment",
    # Patch helpers as calls
    "from Orders select put('a', 1)",
    "from Orders where incrementCounter(id(), 'x', 1)",
    "from Orders select deleteCounter('x')",
    # Not text
    None,
    42,
    ["from Orders"],
    {"Query": "from Orders"},
]

LEGITIMATE_READS = [
    "from Orders",
    "from 'Orders'",
    "from Orders;",
    "from @all_docs where exists(Name)",
    "from index 'Orders/Totals' where Total > 100 order by Total as double desc",
    "from Orders where Freight between 10 and 20 and ShipTo.City = 'X' limit 5 offset 10",
    "from Orders group by Company select key() as Company, count() as n, sum(Freight) as total",
    "from Orders group by ShipTo.Country where count() > 5 order by count() as long desc",
    "from Orders where search(Name, 'a*') or startsWith(Code, 'X') select Name, Code",
    "from Orders as o load o.Company as c select o.Freight, c.Name include Employee",
    "from Orders where Status in ('A', 'B') and not Archived = true",
    "from Orders where id() = $id",
    "from Orders where @metadata.@collection = 'Orders'",
    "from Orders order by id() desc limit 1",
    # Write words inside literals, comments and property paths are data
    "from Orders where Note = 'update { this.x = 1 }; declare function'",
    "from Orders /* update { } */ where a = 1 // declare function f() {}",
    "from Orders where o.update = 1 and o.declare = 2 select o.function",
    "from Orders where Name = \"it's \\\"quoted\\\"\"",
    "from Orders where Name = 'with \\' escaped quote'",
    "from Orders select distinct Company",
]


@pytest.mark.parametrize("query", BYPASS_ATTEMPTS, ids=lambda q: repr(q)[:60])
def test_bypass_attempt_is_refused(query):
    with pytest.raises(ReadOnlyQueryError):
        enforce_read_only_rql(query)
    assert is_read_only_rql(query) is False


@pytest.mark.parametrize("query", LEGITIMATE_READS, ids=lambda q: q[:60])
def test_legitimate_read_is_accepted(query):
    stmt = enforce_read_only_rql(query)
    assert stmt.text.lower().startswith("from")
    assert is_read_only_rql(query) is True


def test_clause_offsets_are_top_level_only():
    stmt = enforce_read_only_rql(
        "from Orders where Name in (select) order by x select a limit 5")
    assert set(stmt.clauses) == {"where", "order", "select", "limit"}
    q = "from Orders where o.limit = 1"
    assert "limit" not in enforce_read_only_rql(q).clauses


def test_trailing_semicolon_is_stripped():
    assert enforce_read_only_rql("from Orders ;").text == "from Orders"


def test_predicate_guard():
    assert enforce_rql_predicate(" Freight > 10 and Name = 'x' ") == "Freight > 10 and Name = 'x'"
    for bad in ("x = 1 limit 1", "x = 1) select y", "x = 1 update { }", "x = 1; from Y",
                "true order by x", "a = 1 group by b", "from X", "", None, "x = 1 /* "):
        with pytest.raises(ReadOnlyQueryError):
            enforce_rql_predicate(bad)
    assert enforce_rql_predicate("o.limit = 1") == "o.limit = 1"


def test_field_path_validation():
    assert validate_field_path("ShipTo.City") == "ShipTo.City"
    for bad in ("a b", "a;b", "update", "x'", "", None, "1a", "a..b"):
        with pytest.raises(ValueError):
            validate_field_path(bad)


def test_tokenizer_keeps_strings_whole():
    toks = tokenize("from X where a = 'u p d a t e'")
    assert toks[-1].kind == "string"


def test_vocabulary_is_pinned():
    assert DENIED_KEYWORDS == frozenset({"update", "declare", "function", "match", "with", "edges"})
    assert {"from", "where", "select", "group", "order", "limit", "offset"} <= READ_KEYWORDS
    assert not DENIED_KEYWORDS & READ_KEYWORDS
    assert {"put", "del", "incrementcounter", "deletecounter"} <= DENIED_FUNCTIONS
    assert CLAUSE_KEYWORDS == frozenset({
        "group", "where", "order", "load", "select", "include", "limit", "offset", "filter",
    })
