"""Read-guard corpus: allowed q reads and refused bypass attempts."""
from __future__ import annotations

import pytest

from datalic_kdb.read_guard import MAX_QUERY_CHARS, Q_BUILTINS, QQueryRefused, READ_ALLOWED, assert_read_only, check_name

ALLOWED = [
    "select from sensors",
    "select from sensors where warehouse=`dub1",
    "select avg temperature by warehouse, zone from sensors",
    "select t:avg temperature, h:max humidity by w:warehouse from sensors where zone in `cold`ambient",
    "exec distinct zone from sensors",
    "select count i by 10 xbar latency from api where status=500",
    "select from sensors where ts within 2026.11.01D00:00:00.000 2026.11.02D00:00:00.000",
    "select from api where time within 09:30 10:00",
    "select from sensors where warehouse like \"dub*\"",
    "select n:count i by `minute$ts from sensors",
    "select from (select n:count i by zone from sensors) where n>10",
    "select from sensors lj stock",
    "select[10] from sensors",
    "select from sensors where temperature>-1.5, humidity<.9",
    "select sum qty by sku from stock where qty>0, not null sku",
    "exec 0N!x from t",  # q literal 0N then ! -> refused below; keep allowed list clean
]
ALLOWED.remove("exec 0N!x from t")

REFUSED = [
    "",
    "   ",
    "\\l /tmp/evil.q",
    "\\\\",
    "select from t \\ system",
    'select from t where s like "a\\\\b"',  # backslash refused even inside strings
    "system \"rm -rf /\"",
    "select from t; system \"ls\"",
    "select from t;delete from `t",
    "delete from `t",
    "update price:0 from `t",
    "upsert[`t;(1;2)]",
    "`t insert (1;2)",
    "`t set ([]a:1 2)",
    "value \"system \\\"ls\\\"\"",
    "select from value \"t\"",
    "select from get `:/data/t",
    "select from `:/data/t",
    "select from `:hostname:5000",
    "select from t where s=`:x",
    "select from (hopen 5001)",
    "select from read0 `:/etc/passwd",
    "select read0 x from t",
    "select from t where a:1",
    "select from t where x::1",
    "select a::count i from t",
    "select count i from t where 0:x",
    "select from t where s in 1:x",
    "select 2:x from t",
    "select from .z.pw",
    "select from t where .Q.hg x",
    "select from t where x .z.s y",
    "select from t where ts.minute>0",
    "select from t where a@1",
    "select from t where {system x} 1",
    "select f'[x] from t",
    "select -11!x from t",
    "select ?[t;();0b;()] from t",
    "?[t;();0b;()]",
    "select +/ x from t",
    "select from t / comment",
    "select from t\nsystem \"ls\"",
    "select from t\rx",
    "exit 0",
    "select from t where eval x",
    "select from t where parse x",
    "select from t where reval x",
    "`p xasc `t",
    "select from `p xasc `t",
    "select from `s xkey t",
    "select from t where getenv `HOME",
    "select from t where setenv[`A;\"b\"]",
    "select from t where hdel x",
    "select from t where save x",
    "select from t where show x",
    "select (",
    "select )",
    "select from t]",
    "select from t where s=\"unterminated",
    "tables[]",
    "count t",
    "0N!select from t",
    "(select from t)",
    "select from t where x:system \"ls\"",
    "select a:system \"ls\" from t",
    "select from t where if[1;x]",
    "select from t where do[1;x]",
    "select from t where while[1;x]",
    "select " + "a," * MAX_QUERY_CHARS + "b from t",
]


@pytest.mark.parametrize("q", ALLOWED)
def test_allowed_reads(q: str) -> None:
    assert assert_read_only(q) == q.strip()


@pytest.mark.parametrize("q", REFUSED)
def test_refused(q: str) -> None:
    with pytest.raises(QQueryRefused):
        assert_read_only(q)


@pytest.mark.parametrize("bad", [None, 1, b"select from t", ["select from t"]])
def test_non_string_refused(bad: object) -> None:
    with pytest.raises(QQueryRefused):
        assert_read_only(bad)


def test_every_side_effect_builtin_is_outside_the_allowlist() -> None:
    for word in ("system", "value", "eval", "parse", "reval", "get", "set", "hopen", "hclose", "hdel", "read0",
                 "read1", "save", "load", "rsave", "rload", "dsave", "upsert", "insert", "update", "delete", "exit",
                 "xasc", "xdesc", "xkey", "xcol", "xcols", "xgroup", "getenv", "setenv", "hsym", "show", "do", "if",
                 "while", "over", "scan", "peach", "rand"):
        assert word in Q_BUILTINS and word not in READ_ALLOWED, word
    assert READ_ALLOWED <= Q_BUILTINS


def test_check_name() -> None:
    assert check_name("sensors") == "sensors"
    for bad in ("system", "a.b", "1a", "", "a b", "select"):
        with pytest.raises(QQueryRefused):
            check_name(bad)
