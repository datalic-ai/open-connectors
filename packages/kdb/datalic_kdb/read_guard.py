"""Read-only guard for q (kdb+) queries.

A q connection evaluates whatever text it receives, and q is a full
programming language: ``\\`` system commands, ``system "rm ..."``,
``hopen`` / ``read0`` / ``0:`` file and network IO, ``set`` / ``upsert`` /
``insert`` / ``` `t xasc ``` in-place table changes, ``value "..."`` /
``eval`` / ``parse`` evaluating strings, ``.z.*`` / ``.Q.*`` internals,
lambdas ``{...}``, ``@`` / ``.`` apply forms and ``!`` internal functions.

There is no way to recognise "a harmless q expression" by looking for bad
words, so this guard is an allowlist lexer. A query is accepted only when:

1. It starts with ``select`` or ``exec`` and is one line, under a length cap,
   with no ``\\`` anywhere (not even inside a string).
2. Every character outside strings is an identifier, a number or temporal
   literal, a plain symbol (```name``; never the ```:`` file-handle form), or
   one of ``+ - * % = < > , & | ^ # _ ~ $ ( ) [ ]`` and spaces. Everything
   else — ``;`` ``{`` ``}`` ``@`` ``'`` ``!`` ``?`` ``/`` ``.`` ``:`` ... —
   refuses the query.
3. A ``:`` is accepted only as a column name in the select / by phrase
   (``select n:count i by s:sym from t``), directly after an identifier.
   ``::`` and any other colon (assignment, ``0:`` / ``1:`` / ``2:`` IO) refuse.
4. Identifiers may not contain dots (no ``.z.pw``, ``.Q.hg``), and any q
   built-in word that is not on the read allowlist (``system``, ``value``,
   ``eval``, ``get``, ``set``, ``hopen``, ``upsert``, ``xasc``, ...) refuses.
"""
from __future__ import annotations

import logging
import re

logger = logging.getLogger(__name__)

MAX_QUERY_CHARS = 8000

#: Every built-in q word (the ``.q`` namespace plus the qSQL keywords).
Q_BUILTINS: frozenset[str] = frozenset("""
abs acos aj aj0 ajf ajf0 all and any asc asin asof atan attr avg avgs bin binr by ceiling cols cor cos count cov
cross csv cut delete deltas desc dev differ distinct div do dsave each ej ema enlist eval except exec exit exp
fby fills first fkeys flip floor from get getenv group gtime hclose hcount hdel hopen hsym iasc idesc if ij ijf
in insert inter inv key keys last like lj ljf load log lower lsq ltime ltrim mavg max maxs mcount md5 mdev med
meta min mins mmax mmin mmu mod msum neg next not null or over parse peach pj plist prd prds prev prior rand
rank ratios raze read0 read1 reciprocal reval reverse rload rotate rsave rtrim save scan scov sdev select set
setenv show signum sin sqrt ss ssr string sublist sum sums sv svar system tables tan til trim type uj ujf
ungroup union update upper upsert value var view views vs wavg where while within wj wj1 wsum xasc xbar xcol
xcols xdesc xexp xgroup xkey xlog xprev xrank
""".split())

#: Built-ins that only read. Anything in :data:`Q_BUILTINS` but not here is refused.
READ_ALLOWED: frozenset[str] = frozenset("""
abs acos aj aj0 all and any asc asin asof atan avg avgs bin binr by ceiling cols cor cos count cov cross cut
deltas desc dev differ distinct div each ej ema enlist except exec exp fby fills first flip floor from group
iasc idesc ij in inter key keys last like lj log lower ltrim mavg max maxs mcount mdev med meta min mins mmax
mmin mod msum neg next not null or pj prd prds prev prior rank ratios raze reciprocal reverse rotate rtrim
scov sdev select signum sin sqrt ss ssr string sublist sum sums sv svar tables tan til trim type uj ungroup
union upper var vs wavg where within wj wj1 wsum xbar xexp xlog xprev xrank
""".split())

#: Read words whose naming colon opens a column phrase.
_PHRASE_OPENERS = frozenset({"select", "exec", "by"})
_OPS = set("+-*%=<>,&|^#_~$")
_IDENT = re.compile(r"[A-Za-z][A-Za-z0-9_]*")
_TEMPORAL = re.compile(r"(?:\d{4}\.\d{2}(?:\.\d{2})?[DT]?)?\d{2}:\d{2}(?::\d{2}(?:\.\d{1,9})?)?")
_NUMBER = re.compile(r"\d[0-9A-Za-z.]*")
_SYMBOL = re.compile(r"`[A-Za-z0-9_]*")
_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,63}$")


class QQueryRefused(ValueError):
    """The text is not a provably read-only q select / exec."""


def check_name(name: str, what: str = "name") -> str:
    """Return ``name`` when it is a plain, non-built-in q name, else raise."""
    if not isinstance(name, str) or not _NAME.match(name) or name in Q_BUILTINS:
        raise QQueryRefused(f"invalid {what}: {name!r}")
    return name


def assert_read_only(query: object) -> str:
    """Return the stripped query or raise :class:`QQueryRefused`."""
    if not isinstance(query, str):
        raise QQueryRefused("kdb+ takes one q select / exec string")
    text = query.strip()
    if not text:
        raise QQueryRefused("empty query")
    if len(text) > MAX_QUERY_CHARS:
        raise QQueryRefused(f"query longer than {MAX_QUERY_CHARS} characters")
    if "\\" in text:
        raise QQueryRefused("'\\' (system commands and escapes) is not allowed")
    if any(ord(c) < 32 and c != "\t" for c in text):
        raise QQueryRefused("one line only; control characters are not allowed")

    depth = 0
    # phase per bracket depth for the innermost select/exec at that depth
    phases: dict[int, str] = {}
    prev = ""  # previous significant token
    first = True
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch in " \t":
            i += 1
            continue
        if ch == '"':
            j = text.find('"', i + 1)
            if j < 0:
                raise QQueryRefused("unterminated string")
            tok, i = "str", j + 1
        elif ch == "`":
            m = _SYMBOL.match(text, i)
            end = m.end()
            if end < n and text[end] in ":.":
                raise QQueryRefused("file handles and dotted symbols (`: / `.) are not allowed")
            tok, i = "sym", end
        elif ch.isdigit() or (ch == "." and i + 1 < n and text[i + 1].isdigit()):
            m = _TEMPORAL.match(text, i) if ch.isdigit() else None
            if not m:
                m = _NUMBER.match(text, i) if ch.isdigit() else re.compile(r"\.\d[0-9A-Za-z]*").match(text, i)
            end = m.end()
            if end < n and text[end] == ":":
                raise QQueryRefused("':' after a number (file / IPC verbs 0: 1: 2:) is not allowed")
            tok, i = "num", end
        elif ch.isalpha():
            m = _IDENT.match(text, i)
            word, end = m.group(0), m.end()
            if end < n and text[end] == ".":
                raise QQueryRefused(f"dotted names are not allowed: {word}.")
            if word in Q_BUILTINS and word not in READ_ALLOWED:
                raise QQueryRefused(f"'{word}' is not a read-only q word")
            if first and word not in ("select", "exec"):
                raise QQueryRefused("the query must start with select or exec")
            if word in ("select", "exec"):
                phases[depth] = "cols"
            elif word in ("by", "from", "where") and depth in phases:
                phases[depth] = word
            i = end
            if i < n and text[i] == ":":
                if i + 1 < n and text[i + 1] == ":":
                    raise QQueryRefused("'::' is not allowed")
                if word in Q_BUILTINS or phases.get(depth) not in ("cols", "by") or \
                        not (prev in _PHRASE_OPENERS or prev == ","):
                    raise QQueryRefused(f"assignment '{word}:' is not allowed outside a column name")
                i += 1
                tok = ":"
            else:
                tok = word
        elif ch in "([":
            depth += 1
            tok, i = ch, i + 1
        elif ch in ")]":
            if depth == 0:
                raise QQueryRefused("unbalanced brackets")
            phases.pop(depth, None)
            depth -= 1
            tok, i = ch, i + 1
        elif ch in _OPS:
            tok, i = ch, i + 1
        else:
            raise QQueryRefused(f"character {ch!r} is not allowed in a read-only q query")
        if first and tok not in ("select", "exec"):
            raise QQueryRefused("the query must start with select or exec")
        first = False
        prev = tok
    if depth:
        raise QQueryRefused("unbalanced brackets")
    return text


__all__ = ["MAX_QUERY_CHARS", "QQueryRefused", "Q_BUILTINS", "READ_ALLOWED", "assert_read_only", "check_name"]
