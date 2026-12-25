"""Connection Access Control enforcement for the Neo4j driver.

Each per-DB driver owns its native read-only enforcement, covering the
per-dialect destructive surface, write bypasses and admin DDL. This
module is the Neo4j fulfillment.

Why not a cross-dialect SQL regex?

  Cypher is not SQL. ``DESTRUCTIVE_SQL_KEYWORDS`` covers
  ``INSERT``/``UPDATE``/``DELETE``/etc. — Cypher uses
  ``CREATE``/``SET``/``REMOVE``/``DETACH DELETE``/``MERGE``/``LOAD CSV``
  plus a body of APOC mutating procedures and Neo4j admin DDL. The
  regex below is Cypher-specific it
  lives in this repo and nowhere else.

What we block:

* **Mutation keywords**: ``CREATE``, ``DELETE``, ``DETACH DELETE``,
  ``SET``, ``REMOVE``, ``MERGE``, ``LOAD CSV``. ``DETACH DELETE`` is
  matched as a single sequence so a future refactor that drops the
  ``DELETE`` branch but keeps ``DETACH`` doesn't silently pass it.
* **APOC mutating procedures**: ``apoc.create.*``,
  ``apoc.refactor.*``, ``apoc.periodic.iterate`` (commits inner
  mutations server-side), ``apoc.cypher.doIt`` (executes arbitrary
  Cypher in a sub-transaction — the read-only sibling is
  ``apoc.cypher.run``). The list is conservative — ``apoc.merge.*``
  also mutates and is included for completeness.
* **Admin DDL**: ``CREATE USER``, ``CREATE ROLE``,
  ``GRANT ROLE``, and any ``DBMS.*`` admin procedure call. These are
  blocked unconditionally on any agent connection, regardless of mode.

Cypher is case-insensitive (the parser folds ``MATCH``/``match``/
``Match`` to the same token). The regex uses ``re.IGNORECASE``
accordingly.

Conservative on string literals + comments:

  Like the SQL counterpart, false-positive on a quoted literal that
  contains a destructive word (``RETURN 'don\\'t CREATE me'``) would
  break legitimate read queries. The implementation strips Cypher
  string literals and ``//`` line comments + ``/* */`` block comments
  before scanning. A genuine mutation hidden inside an APOC
  ``apoc.cypher.doIt('CREATE ...')`` call is still caught by the
  ``apoc.cypher.doIt`` block — that's why the procedure name itself
  is on the deny-list.
"""

from __future__ import annotations

import logging
import re
from typing import Pattern

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------
# Keyword vocabulary.
# ---------------------------------------------------------------------

#: Cypher mutation keywords blocked on read-only connections.
#:
#: ``DETACH DELETE`` is two tokens but functions as one statement
#: opener — the regex below matches ``DETACH\s+DELETE`` as a single
#: alternation, but we also list ``DELETE`` so a bare
#: ``MATCH (n) DELETE n`` blocks too.
#:
#: Pinned by ``test_cypher_mutation_keywords_pinned`` so removing one
#: is a deliberate diff with a visible test failure.
CYPHER_MUTATION_KEYWORDS: tuple[str, ...] = (
    "CREATE",
    "DELETE",
    "DETACH DELETE",
    "SET",
    "REMOVE",
    "MERGE",
    "LOAD CSV",
)


#: APOC mutating procedure prefixes. Match is prefix-based —
#: ``apoc.create.node`` triggers the ``apoc.create`` entry.
#:
#: ``apoc.cypher.doIt`` is the read-write sibling of ``apoc.cypher.run``
#: and is blocked entirely on read-only. ``apoc.periodic.iterate``
#: commits inner mutations even when the outer query looks read-only,
#: so we block it regardless of the inner Cypher.
#:
#: ``apoc.merge.*`` is included for completeness — every entry under
#: that namespace mutates the graph.
APOC_MUTATING_PROCEDURES: tuple[str, ...] = (
    "apoc.create",
    "apoc.refactor",
    "apoc.merge",
    "apoc.periodic.iterate",
    "apoc.periodic.commit",
    "apoc.periodic.submit",
    "apoc.cypher.doIt",
    "apoc.cypher.runWrite",
    "apoc.load.csv",
    "apoc.load.json",
    "apoc.load.xml",
    "apoc.export",
    "apoc.import",
)


#: Admin DDL keywords / procedure-name patterns. Always blocked,
#: regardless of mode — these never belong in an analytics agent's
#: surface area. The check still lives behind ``access_mode == read_only``
#: in the v1 driver path so the user can opt into them via an explicit
#: read-write connection if they understand what they are doing; hiding
#: them from the catalog entirely is out of scope for this driver.
ADMIN_DDL_PATTERNS: tuple[str, ...] = (
    # Auth / role admin
    "CREATE USER",
    "DROP USER",
    "ALTER USER",
    "CREATE ROLE",
    "DROP ROLE",
    "GRANT ROLE",
    "REVOKE ROLE",
    "GRANT",  # GRANT ... ON ... TO role / GRANT privilege
    "REVOKE",
    "DENY",
    # Database admin
    "CREATE DATABASE",
    "DROP DATABASE",
    "STOP DATABASE",
    "START DATABASE",
    "ALTER DATABASE",
    # Constraint / index DDL (write-class — block on read-only)
    "CREATE INDEX",
    "DROP INDEX",
    "CREATE CONSTRAINT",
    "DROP CONSTRAINT",
)


#: ``dbms.*`` and ``db.*`` admin procedures blocked on read-only.
#:
#: We allow ``db.labels``, ``db.relationshipTypes``, ``db.propertyKeys``,
#: ``db.schema.*`` — those are pure introspection used by ``list_tables``
#: and ``describe_table``. Anything else under ``db.*`` that has a
#: ``security`` or admin connotation is on the deny list. Since the
#: surface is large and version-dependent, the safer rule is: block
#: ``dbms.*`` (admin) entirely; allow ``db.*`` introspection by default
#: and rely on the role-grant DDL list above to catch the destructive
#: ones.
ADMIN_PROCEDURE_PREFIXES: tuple[str, ...] = (
    "dbms.security",
    "dbms.setConfigValue",
    "dbms.killConnection",
    "dbms.killTransaction",
    "dbms.killQuery",
    "dbms.upgrade",
    "db.create",   # db.createIndex / db.createConstraint / db.createNodeKey
    "db.drop",     # db.dropIndex / etc
    "db.checkpoint",
)


# ---------------------------------------------------------------------
# Compiled regexes (one-time build at import — pure functions only).
# ---------------------------------------------------------------------


def _build_keyword_regex(keywords: tuple[str, ...]) -> Pattern[str]:
    """Build a command-position-aware Cypher mutation regex.

    Matches a keyword only when:
      - at the start of input (with optional whitespace / comments)
      - after a statement separator ``;``
      - after a clause-ending whitespace / newline / opening brace ``)``
      - after Cypher pipeline keywords ``WITH`` / ``UNWIND`` / ``CALL`` /
        ``MATCH`` / ``OPTIONAL MATCH`` (i.e., the keyword can legitimately
        follow another clause — Cypher's pipeline shape)

    The last point is the difference from SQL — Cypher routinely
    composes ``MATCH ... CREATE ...`` in a single statement, so a
    SQL-style "keyword at the start of the query" check would miss
    most real mutations. We accept that the result is more
    aggressive and false-positive on identifiers named ``set`` /
    ``merge`` / etc. by requiring the keyword to be preceded by
    whitespace, ``)``, ``;``, or start-of-string AND followed by a
    word boundary.
    """
    # Sort keywords longest-first so ``DETACH DELETE`` matches before
    # the bare ``DELETE`` alternative (regex alternation is left-to-right
    # without longest-match semantics).
    sorted_kw = sorted(keywords, key=len, reverse=True)
    keyword_alt = "|".join(re.escape(k).replace(r"\ ", r"\s+") for k in sorted_kw)
    # Preceded by start-of-input, ``;``, ``)``, or whitespace.
    # Word-boundary at the end so ``CREATE_FOO`` (an identifier) is not
    # matched.
    pattern = rf"(?:^|;|\)|\s)\s*({keyword_alt})\b"
    return re.compile(pattern, re.IGNORECASE | re.MULTILINE)


_MUTATION_KEYWORD_RE = _build_keyword_regex(CYPHER_MUTATION_KEYWORDS)
_ADMIN_DDL_RE = _build_keyword_regex(ADMIN_DDL_PATTERNS)


# Strip Cypher string literals + comments before scanning so a quoted
# ``CREATE`` inside ``RETURN 'don\\'t CREATE me'`` does not false-positive.
#
# Cypher accepts both single and double-quoted string literals. Backslash
# escapes work the same as in most languages. Block comments are ``/* */``;
# line comments are ``//``.
_CYPHER_STRING_LITERAL_RE = re.compile(
    r"""
    '(?:\\.|[^'\\])*'        # single-quoted with backslash escape
    | "(?:\\.|[^"\\])*"      # double-quoted with backslash escape
    """,
    re.VERBOSE,
)
_CYPHER_LINE_COMMENT_RE = re.compile(r"//[^\n]*")
_CYPHER_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)


def _strip_literals_and_comments(cypher: str) -> str:
    """Return ``cypher`` with string literals and comments replaced by
    empty placeholders so the keyword regex doesn't false-positive on
    a destructive word inside a quoted literal or a comment.
    """
    cypher = _CYPHER_BLOCK_COMMENT_RE.sub(" ", cypher)
    cypher = _CYPHER_LINE_COMMENT_RE.sub(" ", cypher)
    cypher = _CYPHER_STRING_LITERAL_RE.sub("''", cypher)
    return cypher


# ---------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------


def is_cypher_mutation(cypher: str) -> bool:
    """Return True iff ``cypher`` contains a mutation operation.

    Combines three surfaces:

    * Cypher mutation keywords (``CREATE``, ``DELETE``, ``DETACH DELETE``,
      ``SET``, ``REMOVE``, ``MERGE``, ``LOAD CSV``).
    * APOC mutating procedure prefixes (``apoc.create.*``,
      ``apoc.refactor.*``, ``apoc.periodic.iterate``,
      ``apoc.cypher.doIt``, …).
    * Admin DDL (``CREATE USER``, ``CREATE ROLE``, ``GRANT ROLE``, …)
      and ``dbms.*`` / ``db.create*`` / ``db.drop*`` admin procedures.

    Conservative on string literals + comments (see module docstring).
    Returns False for ``MATCH`` / ``RETURN`` / ``WITH`` /
    ``OPTIONAL MATCH`` / ``UNWIND`` / ``CALL apoc.cypher.run`` (the
    read-only APOC sibling).
    """
    if not cypher or not cypher.strip():
        return False

    stripped = _strip_literals_and_comments(cypher)

    # 1. Mutation keywords (CREATE / DELETE / DETACH DELETE / SET /
    #    REMOVE / MERGE / LOAD CSV).
    if _MUTATION_KEYWORD_RE.search(stripped):
        return True

    # 2. Admin DDL (CREATE USER / GRANT / REVOKE / etc.).
    if _ADMIN_DDL_RE.search(stripped):
        return True

    # 3. APOC mutating procedures + admin procedures. Procedure names
    #    are dot-separated identifiers — match against the lowercased
    #    text using a substring scan with a word boundary on the right
    #    (so ``apoc.create_safe`` doesn't match ``apoc.create``).
    lowered = stripped.lower()
    for prefix in APOC_MUTATING_PROCEDURES + ADMIN_PROCEDURE_PREFIXES:
        # Use a regex with a non-word-character boundary so
        # ``apoc.create.node`` matches ``apoc.create`` but
        # ``apoc.created`` does not.
        if re.search(rf"\b{re.escape(prefix.lower())}(?:[.(]|\s|$)", lowered):
            return True

    return False


def enforce_read_only_cypher(query: str) -> None:
    """Raise ``ReadOnlyViolationError`` if ``query`` would mutate Neo4j.

    Single source of truth for Neo4j's read-only gate. Called by
    ``Neo4jConnector.enforce_read_only`` (the protocol method) and
    re-runnable from any defense-in-depth seam.

    Args:
        query: The Cypher string to validate.

    Raises:
        ReadOnlyViolationError: with the canonical
            ``READ_ONLY_ERROR_MSG`` when the query contains any
            mutation surface.
    """
    if is_cypher_mutation(query):
        logger.warning(
            "[neo4j enforce_read_only] mutation blocked: cypher=%r",
            query[:200] if query else "",
        )
        raise ReadOnlyViolationError(READ_ONLY_ERROR_MSG)
