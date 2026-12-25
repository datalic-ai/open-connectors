"""Firebolt read-only guard — the dialect half of db-core's AST guard.

sqlglot has no Firebolt dialect. Firebolt's SQL is PostgreSQL-flavoured
(``::`` casts, ``ILIKE``, double-quoted identifiers, ``LIMIT/OFFSET``), so
db-core's guard parses with the ``postgres`` dialect. Anything that
dialect cannot parse is refused (fail closed) — which is how Firebolt-only
admin statements (``START ENGINE``, ``ALTER ENGINE``, ``CREATE EXTERNAL
TABLE ... URL =``) end up refused.

Two Firebolt extras live here:

* Table-valued functions that read object storage with caller-supplied
  locations / credentials (``READ_PARQUET``, ``READ_CSV``, ``READ_AVRO``,
  ``READ_ICEBERG``, ``LIST_OBJECTS``, ...). A ``SELECT`` over them makes
  the engine fetch arbitrary S3 URLs — an exfiltration and SSRF route a
  read-only analytics connection must not offer. Denied by name in the
  AST walk *and* by a token scan (quoted or schema-qualified spellings
  included), so a parser change cannot silently re-open them.
* A leading-verb check for Firebolt's engine / account statements, so they
  are refused even if a future sqlglot learns to parse them as something
  that looks harmless.
"""

from __future__ import annotations

import logging

import sqlglot
from sqlglot.tokens import TokenType

from datalic_db_core.read_guard import (
    ReadOnlyQueryError,
    ReadOnlyStatement,
    enforce_read_only_sql,
)

logger = logging.getLogger(__name__)

#: sqlglot dialect used to parse queries for this connector (closest match).
SQL_DIALECT = "postgres"

#: Table-valued functions that read external object storage.
EXTERNAL_READ_FUNCTIONS: frozenset[str] = frozenset({
    "read_parquet",
    "read_csv",
    "read_avro",
    "read_json",
    "read_iceberg",
    "read_orc",
    "list_objects",
})

#: Functions refused on a read-only connection, lowercased. Added to
#: db-core's generic set (``sleep`` / ``nextval`` / ``setval``).
SIDE_EFFECT_FUNCTIONS: frozenset[str] = EXTERNAL_READ_FUNCTIONS

#: Statement verbs (first one or two keywords) that are never reads on
#: Firebolt. The AST guard already refuses them; this is the belt.
_DENIED_LEADING: tuple[tuple[str, ...], ...] = (
    ("start", "engine"), ("stop", "engine"), ("create", "engine"), ("alter", "engine"),
    ("drop", "engine"), ("use",), ("vacuum",), ("copy",), ("set",), ("cancel",),
    ("grant",), ("revoke",), ("insert",), ("update",), ("delete",), ("truncate",),
    ("create",), ("alter",), ("drop",),
)


def _tokens(sql: str) -> list:
    try:
        return list(sqlglot.tokenize(sql, read=SQL_DIALECT))
    except Exception as e:  # noqa: BLE001 — any tokenizer failure fails closed
        raise ReadOnlyQueryError(
            f"Read-only mode: the query could not be tokenized, so it cannot be "
            f"verified as read-only ({e})"
        ) from e


def _firebolt_extra_checks(sql: str) -> None:
    """Token-level checks the generic AST guard does not know about."""
    toks = _tokens(sql)
    words = [t.text.lower() for t in toks if t.token_type not in (TokenType.SEMICOLON,)]
    for verbs in _DENIED_LEADING:
        if tuple(words[: len(verbs)]) == verbs:
            raise ReadOnlyQueryError(
                f"Read-only mode: {' '.join(verbs).upper()} is not allowed on a "
                f"read-only Firebolt connection"
            )
    for tok, nxt in zip(toks, toks[1:]):
        if (
            tok.token_type not in (TokenType.STRING,)
            and tok.text.lower() in EXTERNAL_READ_FUNCTIONS
            and nxt.token_type == TokenType.L_PAREN
        ):
            raise ReadOnlyQueryError(
                f"Read-only mode: {tok.text}() reads external object storage and is "
                f"blocked on a read-only Firebolt connection"
            )


def enforce_firebolt_read_only(sql: str) -> ReadOnlyStatement:
    """Refuse ``sql`` unless it is one read-only Firebolt statement.

    Raises :class:`~datalic_db_core.read_guard.ReadOnlyQueryError`
    (a ``ValueError``) with the reason; returns the parsed statement.
    """
    stmt = enforce_read_only_sql(
        sql, dialect=SQL_DIALECT, denied_functions=SIDE_EFFECT_FUNCTIONS,
    )
    try:
        _firebolt_extra_checks(sql)
    except ReadOnlyQueryError as e:
        logger.warning("[read_guard] firebolt refused: %s", e)
        raise
    return stmt


def raise_if_not_read_only(sql: str) -> None:
    """Access-control form of :func:`enforce_firebolt_read_only`.

    Raises ``ReadOnlyViolationError`` (the canonical read-only error the
    agent treats as non-retriable) with the canonical message; the guard's
    specific reason is logged and chained as ``__cause__``.
    """
    from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

    try:
        enforce_firebolt_read_only(sql)
    except ReadOnlyQueryError as e:
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG) from e


__all__ = [
    "EXTERNAL_READ_FUNCTIONS",
    "SIDE_EFFECT_FUNCTIONS",
    "SQL_DIALECT",
    "enforce_firebolt_read_only",
    "raise_if_not_read_only",
]
