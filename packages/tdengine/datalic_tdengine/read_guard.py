"""Read-only guard for TDengine SQL.

TDengine's SQL is not a dialect sqlglot parses (``INTERVAL(...)``,
``PARTITION BY tbname``, ``_wstart``, ``FILL(...)``, super-table ``TAGS``), so
the shared AST guard in db-core would refuse every real query. This guard is
token based and deliberately strict:

1. Comments are removed and string literals / backtick identifiers are
   blanked before any keyword is looked at, so a keyword inside a literal is
   data, and a keyword hidden in a comment cannot split the scan.
2. Exactly one statement: a ``;`` anywhere but the very end is refused.
3. The first word must be ``SELECT``, ``SHOW``, ``DESCRIBE`` or ``DESC``.
4. Any write / admin keyword anywhere refuses the statement — ``INSERT``,
   ``INTO`` (so ``SELECT ... INTO``), ``CREATE``, ``DROP``, ``ALTER``,
   ``DELETE``, ``KILL``, ``GRANT``, ``REVOKE``, ``USE``, ``RESET``,
   ``BALANCE``, ``COMPACT``, ``TRIM``, ``REDISTRIBUTE``, ``SPLIT``, ``MERGE``,
   ``FLUSH``, ``RESTORE``, ...
5. Anything unrecognised — an unterminated literal or comment, a control
   character, an over-long statement — is refused (fail closed).
"""
from __future__ import annotations

import logging
import re

logger = logging.getLogger(__name__)

MAX_SQL_CHARS = 20000
READ_FIRST_WORDS = frozenset({"SELECT", "SHOW", "DESCRIBE", "DESC"})
WRITE_WORDS = frozenset({
    "INSERT", "INTO", "UPDATE", "DELETE", "CREATE", "DROP", "ALTER", "KILL", "GRANT", "REVOKE", "USE",
    "RESET", "BALANCE", "COMPACT", "TRIM", "REDISTRIBUTE", "SPLIT", "MERGE", "FLUSH", "RESTORE", "IMPORT",
    "PAUSE", "RESUME", "START", "STOP", "ASSIGN", "LOAD", "OUTFILE", "SYNCDB", "SUBSCRIBE", "UNSUBSCRIBE",
    "REPLACE", "TRUNCATE", "RECOVER", "SCAN",
})
_WORD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class TDengineWriteRefused(ValueError):
    """The statement is not a provably read-only TDengine query."""


def _blank(sql: str) -> str:
    """Remove comments and blank literal / backtick contents; raise on anything unterminated."""
    out: list[str] = []
    i, n = 0, len(sql)
    while i < n:
        ch = sql[i]
        if ch == "-" and sql.startswith("--", i):
            j = sql.find("\n", i)
            i = n if j < 0 else j
            out.append(" ")
            continue
        if ch == "/" and sql.startswith("/*", i):
            j = sql.find("*/", i + 2)
            if j < 0:
                raise TDengineWriteRefused("unterminated comment")
            i = j + 2
            out.append(" ")
            continue
        if ch == "#":
            raise TDengineWriteRefused("'#' is not part of a TDengine query")
        if ch in "'\"`":
            j = i + 1
            while j < n:
                if sql[j] == "\\" and ch != "`":
                    j += 2
                    continue
                if sql[j] == ch:
                    if j + 1 < n and sql[j + 1] == ch:  # doubled quote escape
                        j += 2
                        continue
                    break
                j += 1
            if j >= n:
                raise TDengineWriteRefused("unterminated string literal or identifier")
            out.append("`x`" if ch == "`" else "''")
            i = j + 1
            continue
        if ord(ch) < 32 and ch not in "\t\n\r":
            raise TDengineWriteRefused("control character in the statement")
        out.append(ch)
        i += 1
    return "".join(out)


def assert_read_only(sql: object) -> str:
    """Return the statement without a trailing ``;`` or raise :class:`TDengineWriteRefused`."""
    if not isinstance(sql, str):
        raise TDengineWriteRefused("TDengine takes one SQL string")
    if len(sql) > MAX_SQL_CHARS:
        raise TDengineWriteRefused(f"statement longer than {MAX_SQL_CHARS} characters")
    bare = _blank(sql).strip()
    while bare.endswith(";"):
        bare = bare[:-1].rstrip()
    if not bare:
        raise TDengineWriteRefused("empty statement")
    if ";" in bare:
        raise TDengineWriteRefused("run one statement at a time")
    words = [w.upper() for w in _WORD.findall(bare)]
    if not words or not bare.lstrip("( ").upper().startswith(words[0]):
        raise TDengineWriteRefused("the statement does not start with a keyword")
    if words[0] not in READ_FIRST_WORDS:
        raise TDengineWriteRefused(f"{words[0]} is not a read; only SELECT, SHOW and DESCRIBE run here")
    hit = next((w for w in words if w in WRITE_WORDS), None)
    if hit:
        raise TDengineWriteRefused(f"the statement contains the write/admin keyword {hit}")
    text = sql.strip()
    while text.endswith(";"):
        text = text[:-1].rstrip()
    return text


def has_top_level_limit(sql: str) -> bool:
    """True when a ``LIMIT`` appears outside parentheses (after blanking literals)."""
    bare = _blank(sql)
    depth = 0
    for m in re.finditer(r"[()]|\bLIMIT\b|\bSLIMIT\b", bare, flags=re.I):
        tok = m.group(0)
        if tok == "(":
            depth += 1
        elif tok == ")":
            depth -= 1
        elif depth == 0 and tok.upper() == "LIMIT":
            return True
    return False


__all__ = ["MAX_SQL_CHARS", "READ_FIRST_WORDS", "TDengineWriteRefused", "WRITE_WORDS", "assert_read_only",
           "has_top_level_limit"]
