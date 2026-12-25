"""Db2 read-only guard — the dialect half of db-core's AST guard.

db-core's :func:`~datalic_db_core.read_guard.enforce_read_only_sql` parses
the query and refuses anything that is not a single read statement. sqlglot
has no Db2 dialect, so this module parses with the closest one (Oracle:
it reads ``VALUES``, ``NEXT VALUE FOR``, ``FETCH FIRST`` and double-quoted
identifiers the way Db2 does) and adds the checks a foreign parser cannot
know about:

* Db2's data-change table references — ``SELECT * FROM FINAL TABLE
  (INSERT ...)`` / ``NEW TABLE (UPDATE ...)`` / ``OLD TABLE (DELETE ...)``
  write while looking like a SELECT. They are refused by name before
  parsing, so a future parser that learns the syntax cannot let them in.
* Sequence advances (``NEXT VALUE FOR`` / ``NEXTVAL FOR``) and the
  Oracle-compatibility modules that sleep, talk to the network or run
  SQL in their own session (``DBMS_*`` / ``UTL_*``).

Two trailing clauses that only choose how the read is done — the isolation
clause ``WITH UR|CS|RS|RR`` and ``FOR READ ONLY`` / ``FOR FETCH ONLY`` —
are split off before parsing (the foreign parser cannot read them) and
handed back so the connector can keep them on the statement it runs.
Anything else the parser cannot read is refused: fail closed.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass

from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)

logger = logging.getLogger(__name__)

#: sqlglot dialect used to parse queries for this connector (closest to Db2).
SQL_DIALECT = "oracle"

#: Functions refused on a read-only connection, lowercased. A trailing
#: ``.`` refuses a whole module. Added to db-core's generic set
#: (``sleep`` / ``nextval`` / ``setval``).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = frozenset({
    # Sequence advance: NEXT VALUE FOR seq (sqlglot's NextValueFor node)
    "nextvaluefor",
    # Oracle-compatibility modules: sleep, pipes, alerts, jobs, file and
    # network access, dynamic SQL in its own scope
    "dbms_lock.", "dbms_pipe.", "dbms_alert.", "dbms_job.", "dbms_sql.",
    "dbms_utility.", "dbms_ddl.", "utl_file.", "utl_smtp.", "utl_mail.",
    "utl_tcp.", "utl_http.",
    "sysibm.dbms_lock.", "sysibmadm.dbms_lock.", "sysibmadm.dbms_pipe.",
    "sysibmadm.dbms_alert.", "sysibmadm.dbms_job.", "sysibmadm.dbms_sql.",
    "sysibmadm.utl_file.", "sysibmadm.utl_smtp.", "sysibmadm.utl_mail.",
    # Administrative routines that change state when invoked from a query
    "sysproc.admin_cmd", "admin_cmd", "sysproc.admin_move_table",
    "sysproc.admin_drop_schema", "sysproc.admin_copy_schema",
    "sysproc.wlm_cancel_activity", "wlm_cancel_activity",
    "sysproc.put_routine_sar", "sysproc.sysinstallobjects",
    "sysproc.set_routine_opts", "sysproc.reorgchk_tb_stats",
    "sysproc.reorgchk_ix_stats",
})

# FINAL / NEW / OLD TABLE ( <data-change statement> ) — a write wearing a SELECT.
_DATA_CHANGE_TABLE_RE = re.compile(r"\b(?:FINAL|NEW|OLD)\s+TABLE\s*\(", re.IGNORECASE)
# NEXTVAL FOR / PREVVAL FOR — the short sequence-expression spellings.
_SEQUENCE_SHORT_RE = re.compile(r"\bNEXTVAL\s+FOR\b", re.IGNORECASE)
# Trailing read-only clauses the foreign parser cannot read.
_TRAILING_CLAUSE_RE = re.compile(
    r"(?:\s+FOR\s+(?:READ|FETCH)\s+ONLY)?(?:\s+WITH\s+(?:UR|CS|RS|RR))?\s*;?\s*\Z",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class Db2Statement:
    """A query the guard accepted.

    ``body`` is the query without its trailing read clauses (and without a
    trailing ``;``); ``suffix`` is those clauses (``" WITH UR"``), kept so
    the connector can wrap ``body`` for paging and re-append ``suffix``.
    """

    sql: str
    body: str
    suffix: str
    statement: ReadOnlyStatement

    @property
    def has_row_limit(self) -> bool:
        """True when the top-level statement already caps its rows."""
        return self.statement.has_row_limit


def _split_trailing_clauses(sql: str) -> tuple[str, str]:
    """Split ``sql`` into (body, trailing read clauses)."""
    text = sql.rstrip()
    while text.endswith(";"):
        text = text[:-1].rstrip()
    match = _TRAILING_CLAUSE_RE.search(text)
    if match and match.group(0).strip():
        return text[: match.start()], " " + " ".join(match.group(0).split())
    return text, ""


def _refuse(reason: str, sql: str) -> ReadOnlyQueryError:
    preview = " ".join(sql.split())[:120]
    logger.warning("[read_guard] db2 refused: %s | sql=%r", reason, preview)
    return ReadOnlyQueryError(f"Read-only mode: {reason}. Query: {preview}")


def _without_literals(sql: str) -> str:
    """``sql`` with string literals and comments blanked (for keyword scans)."""
    out = re.sub(r"'(?:[^']|'')*'", "''", sql)
    out = re.sub(r"--[^\n]*", " ", out)
    return re.sub(r"/\*.*?\*/", " ", out, flags=re.DOTALL)


def enforce_db2_read_only(sql: str) -> Db2Statement:
    """Refuse ``sql`` unless it is one read-only Db2 statement.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`
    (a ``ValueError``) with the reason; returns the accepted statement.
    """
    if isinstance(sql, str):
        scan = _without_literals(sql)
        if _DATA_CHANGE_TABLE_RE.search(scan):
            raise _refuse(
                "a data-change table reference (FINAL / NEW / OLD TABLE) writes", sql,
            )
        if _SEQUENCE_SHORT_RE.search(scan):
            raise _refuse("NEXTVAL FOR advances a sequence", sql)
    body, suffix = _split_trailing_clauses(sql) if isinstance(sql, str) else (sql, "")
    statement = enforce_read_only_sql(
        body, dialect=SQL_DIALECT, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )
    if statement.kind == "EXPLAIN":
        # Db2's EXPLAIN writes rows into the explain tables.
        raise _refuse("EXPLAIN writes the explain tables on Db2", sql)
    return Db2Statement(sql=sql, body=body, suffix=suffix, statement=statement)


def raise_if_not_read_only(sql: str) -> None:
    """Access-control form of :func:`enforce_db2_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is logged and chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_db2_read_only(sql)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "Db2Statement",
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECT",
    "enforce_db2_read_only",
    "raise_if_not_read_only",
]
