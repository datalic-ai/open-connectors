"""Query-writing guidance for Amazon Neptune, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; db-core
(:func:`datalic_db_core.authoring_guidance`) asks this connector for its
note. It lives here because the accepted request shape belongs to this
connector's ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Neptune accepts openCypher or Gremlin. Send ONE read query either as a plain "
    "string in the connection's default language, or as a JSON object "
    '{"language": "opencypher" | "gremlin", "query": "<text>"}.\n'
    "- openCypher: MATCH (a:<Label>)-[r:<REL_TYPE>]->(b:<Label>) WHERE a.<prop> = '<value>' "
    "RETURN a.<prop> AS <name>, count(b) AS n ORDER BY n DESC LIMIT 50. Start with MATCH, "
    "OPTIONAL MATCH, WITH, UNWIND or RETURN; return named columns, not whole nodes.\n"
    "- Gremlin: one traversal from g, e.g. g.V().hasLabel('<Label>').has('<prop>', gt(10))"
    ".out('<REL_TYPE>').values('<prop>').limit(50), or "
    "g.V().hasLabel('<Label>').group().by('<prop>').by(count()). Use project(...).by(...) "
    "to return named columns; predicates P.gt/within/TextP.containing and "
    "Order.asc/desc are available.\n"
    "Read-only: openCypher CREATE/MERGE/DELETE/DETACH/SET/REMOVE/DROP/FOREACH/CALL/LOAD and "
    "Gremlin addV/addE/property/drop/sideEffect/mergeV/mergeE/io/call, lambdas { }, "
    "variables and ';' chains are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
