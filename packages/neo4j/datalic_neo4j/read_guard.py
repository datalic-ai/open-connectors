"""Read-only guard for the Bolt / Cypher family (Neo4j and Memgraph).

Every read the family runs — ``execute``, ``count_query``, ``explain``, the
``exec_neo4j`` tool — passes through here first. Before this module, the
connector's ``execute`` called db-core's keyword layer, which only looks at
the *first word* of the query: ``MATCH (n) DETACH DELETE n`` starts with
``MATCH`` and so ran as a "read" and wiped a graph.

Cypher has no parser in this repo, so the guard works on the text with string
literals and comments removed, and **fails closed**: anything it cannot vouch
for is refused.

Refused anywhere in the query (not only at the start):

* Mutation clauses — ``CREATE`` / ``MERGE`` / ``DELETE`` / ``DETACH DELETE`` /
  ``SET`` / ``REMOVE`` / ``LOAD CSV`` (via
  :func:`datalic_neo4j.access_control.is_cypher_mutation`, which also covers
  admin DDL and the mutating APOC procedures) — plus ``FOREACH``, whose body
  can only hold writes, and ``DROP``.
* Procedures that write, run arbitrary Cypher, or reach outside the database:
  more APOC (``apoc.do.*``, ``apoc.periodic.*``, ``apoc.trigger.*``,
  ``apoc.load.*``, ``apoc.cypher.run*`` file / many / schema variants, ...),
  index-creating ``db.index.*.create*`` / ``drop*`` procedures, and every
  ``dbms.*`` procedure except a short allowlist of reads.
* Shapes it cannot vouch for: an unterminated string literal (the stripping
  that hides literals would then be wrong) and more than one statement.

Memgraph adds its own statements and query modules on top (server / storage /
stream / replication control, ``LOAD PARQUET`` / ``LOAD JSONL``, writing query
modules such as ``mg.load``, ``create.*``, ``periodic.*``, ``migrate.*``);
those are refused by :func:`enforce_memgraph_read_only` only, because on Neo4j
the same words are either meaningless or already covered.

The guard is one layer. The connector also opens its read sessions with the
driver's READ access mode, so a cluster routes them to a reader and a server
that enforces access modes refuses a write the guard missed.

All of this is Cypher dialect vocabulary and so lives here, in the Bolt
family's own package — never in db-core.
"""

from __future__ import annotations

import logging
import re

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

from datalic_neo4j.access_control import (
    _build_keyword_regex,
    _strip_literals_and_comments,
    is_cypher_mutation,
)

logger = logging.getLogger(__name__)


class CypherReadOnlyError(ReadOnlyViolationError, ValueError):
    """A Cypher query was refused on a read-only connection.

    A ``ReadOnlyViolationError`` (the canonical, non-retriable read-only error
    the agent understands) that is also a ``ValueError``, so callers that
    caught the old keyword layer's ``ValueError`` keep catching it.
    """


#: Cypher clauses that write and are not already in the shared mutation list.
#: ``USE`` is not a write but switches the statement to another database,
#: out of the scope the connection was granted. ``INSERT`` is the GQL
#: spelling of ``CREATE`` (Neo4j 5.18 and later).
CYPHER_DENIED_CLAUSES: tuple[str, ...] = ("FOREACH", "DROP", "USE", "INSERT")

#: Procedure prefixes refused on both Neo4j and Memgraph. A prefix ending in
#: ``.`` covers the whole namespace; otherwise the name must end there.
CYPHER_DENIED_PROCEDURES: tuple[str, ...] = (
    "apoc.do.",
    "apoc.periodic.",
    "apoc.trigger.",
    "apoc.load.",
    "apoc.atomic.",
    "apoc.lock.",
    "apoc.schema.assert",
    "apoc.nodes.delete",
    "apoc.nodes.link",
    "apoc.cypher.runMany",
    "apoc.cypher.runFile",
    "apoc.cypher.runFiles",
    "apoc.cypher.runSchema",
    "apoc.cypher.runSchemaFile",
    "apoc.cypher.parallel",
    "apoc.cypher.parallel2",
    "db.index.fulltext.createNodeIndex",
    "db.index.fulltext.createRelationshipIndex",
    "db.index.fulltext.drop",
    "db.index.vector.createNodeIndex",
    "db.clearQueryCaches",
    "db.awaitIndex",
    "db.awaitIndexes",
    "db.resampleIndex",
    "db.resampleOutdatedIndexes",
    # Token creation, server-side state and schema-changing APOC.
    "db.createLabel",
    "db.createProperty",
    "db.createRelationshipType",
    "apoc.systemdb.",
    "apoc.custom.",
    "apoc.uuid.",
    "apoc.ttl.",
    "apoc.static.set",
    "apoc.import.",
    "apoc.export.",
    # Runs a Cypher string the guard cannot see into.
    "apoc.graph.fromCypher",
    # GDS graph catalog: projections, drops and exports change server state.
    "gds.graph.",
)

#: The only ``dbms.*`` procedures a read may call. Everything else under
#: ``dbms.`` is server administration and is refused.
DBMS_READ_PROCEDURES: frozenset[str] = frozenset({
    "dbms.components",
    "dbms.procedures",
    "dbms.functions",
    "dbms.listqueries",
    "dbms.listtransactions",
    "dbms.listconfig",
    "dbms.showcurrentuser",
    "dbms.info",
})

#: Memgraph statements that change the server, its storage, or its data
#: without being one of the Cypher mutation clauses Neo4j shares.
MEMGRAPH_DENIED_STATEMENTS: tuple[str, ...] = (
    "STORAGE MODE",
    "FREE MEMORY",
    "LOCK DATA DIRECTORY",
    "UNLOCK DATA DIRECTORY",
    "RECOVER SNAPSHOT",
    "ANALYZE GRAPH",
    "TERMINATE TRANSACTIONS",
    "START STREAM",
    "START ALL STREAMS",
    "STOP STREAM",
    "STOP ALL STREAMS",
    "CHECK STREAM",
    "REGISTER REPLICA",
    "REGISTER INSTANCE",
    "UNREGISTER INSTANCE",
    "SET REPLICATION ROLE",
    "LOAD PARQUET",
    "LOAD JSONL",
    "ALTER",
    "USE DATABASE",
)

#: Memgraph query-module procedure prefixes that write, execute arbitrary
#: Cypher, or read from / write to something outside the database.
MEMGRAPH_DENIED_PROCEDURES: tuple[str, ...] = (
    "mg.load",
    "mg.load_all",
    "mg.kafka_set_stream_offset",
    "create.",
    "merge.",
    "refactor.",
    "periodic.",
    "do.",
    "nodes.delete",
    "nodes.link",
    "export_util.",
    "import_util.",
    "migrate.",
    "json_util.load_from_url",
)

_DENIED_CLAUSE_RE = _build_keyword_regex(CYPHER_DENIED_CLAUSES)
_MEMGRAPH_STATEMENT_RE = _build_keyword_regex(MEMGRAPH_DENIED_STATEMENTS)
#: GDS algorithm modes that write results back (``gds.<algo>.write`` /
#: ``.mutate``, including ``gds.alpha.*`` / ``gds.beta.*`` tiers).
_GDS_WRITE_RE = re.compile(r"(?<![\w.`])gds\.[\w.]*?\.(?:write|mutate)\b", re.IGNORECASE)
_DBMS_CALL_RE = re.compile(r"(?<![\w.`])(dbms\.[\w.]+)", re.IGNORECASE)
# A quote left after literals were stripped (each literal becomes the empty
# placeholder ``''``) means a literal never closed — the stripping can no
# longer be trusted to have hidden only data.
_STRAY_QUOTE_RE = re.compile(r"['\"]")
# A statement separator followed by anything but whitespace is a second
# statement. (Bolt sends one statement per run, but a server that accepted
# several would run the second unguarded.)
_SECOND_STATEMENT_RE = re.compile(r";\s*\S")


def _denied_procedure(lowered: str, prefixes: tuple[str, ...]) -> str | None:
    """Return the first prefix in ``prefixes`` called in ``lowered``, or None."""
    for prefix in prefixes:
        escaped = re.escape(prefix.lower())
        if prefix.endswith("."):
            pattern = rf"(?<![\w.`]){escaped}\w"
        else:
            pattern = rf"(?<![\w.`]){escaped}(?:[.(`]|\s|$)"
        if re.search(pattern, lowered):
            return prefix
    return None


def cypher_refusal_reason(cypher: str) -> str | None:
    """Why ``cypher`` is not a provable read on the Bolt family, or None for a read."""
    if not isinstance(cypher, str):
        return f"Cypher must be a string, got {type(cypher).__name__}"
    if not cypher.strip():
        return None
    stripped = _strip_literals_and_comments(cypher)
    if _STRAY_QUOTE_RE.search(stripped.replace("''", "")):
        return "a string literal is not terminated"
    if _SECOND_STATEMENT_RE.search(stripped):
        return "more than one statement"
    if is_cypher_mutation(cypher):
        return "a write clause, admin statement or mutating procedure"
    match = _DENIED_CLAUSE_RE.search(stripped)
    if match:
        return f"{match.group(1).upper()} writes"
    lowered = stripped.lower()
    hit = _denied_procedure(lowered, CYPHER_DENIED_PROCEDURES)
    if hit:
        return f"procedure {hit} writes or reaches outside the database"
    gds = _GDS_WRITE_RE.search(lowered)
    if gds:
        return f"procedure {gds.group(0)} writes results back to the graph"
    for call in _DBMS_CALL_RE.findall(lowered):
        if call.rstrip(".") not in DBMS_READ_PROCEDURES:
            return f"procedure {call} is server administration"
    return None


def memgraph_refusal_reason(cypher: str) -> str | None:
    """Why ``cypher`` is not a provable read on Memgraph, or None for a read."""
    reason = cypher_refusal_reason(cypher)
    if reason or not cypher.strip():
        return reason
    stripped = _strip_literals_and_comments(cypher)
    match = _MEMGRAPH_STATEMENT_RE.search(stripped)
    if match:
        return f"{' '.join(match.group(1).upper().split())} changes the server"
    hit = _denied_procedure(stripped.lower(), MEMGRAPH_DENIED_PROCEDURES)
    if hit:
        return f"query module {hit} writes or reaches outside the database"
    return None


def is_cypher_write(cypher: str) -> bool:
    """True when ``cypher`` is not a provable read on Neo4j (fail closed)."""
    return cypher_refusal_reason(cypher) is not None


def is_memgraph_mutation(cypher: str) -> bool:
    """True when ``cypher`` is not a provable read on Memgraph (fail closed)."""
    return memgraph_refusal_reason(cypher) is not None


def _refuse(reason: str, cypher: str, seam: str) -> CypherReadOnlyError:
    logger.warning("[%s read_guard] refused (%s): cypher=%r", seam, reason, cypher[:200])
    return CypherReadOnlyError(f"{READ_ONLY_ERROR_MSG} ({reason})")


def enforce_cypher_read_only(cypher: str) -> None:
    """Raise :class:`CypherReadOnlyError` unless ``cypher`` is a provable Neo4j read."""
    reason = cypher_refusal_reason(cypher)
    if reason:
        raise _refuse(reason, str(cypher), "neo4j")


def enforce_memgraph_read_only(cypher: str) -> None:
    """Raise :class:`CypherReadOnlyError` unless ``cypher`` is a provable Memgraph read."""
    reason = memgraph_refusal_reason(cypher)
    if reason:
        raise _refuse(reason, str(cypher), "memgraph")


__all__ = [
    "CYPHER_DENIED_CLAUSES",
    "CYPHER_DENIED_PROCEDURES",
    "CypherReadOnlyError",
    "DBMS_READ_PROCEDURES",
    "MEMGRAPH_DENIED_PROCEDURES",
    "MEMGRAPH_DENIED_STATEMENTS",
    "cypher_refusal_reason",
    "enforce_cypher_read_only",
    "enforce_memgraph_read_only",
    "is_cypher_write",
    "is_memgraph_mutation",
    "memgraph_refusal_reason",
]
