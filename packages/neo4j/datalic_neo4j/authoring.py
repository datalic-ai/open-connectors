"""Query-writing guidance for Memgraph, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and db-core
asks the registered connector for this text. It lives here because the
differences it describes belong to the Bolt family's own driver.

Symptom it prevents: Memgraph speaks Cypher, so a model writes Neo4j-flavoured
Cypher by habit — ``CALL db.labels()``, ``SHOW INDEXES``, ``apoc.*`` — and
Memgraph answers with "procedure not found" or a syntax error.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

MEMGRAPH_AUTHORING_GUIDANCE = (
    "This is Memgraph: openCypher over Bolt, close to Neo4j Cypher but not the "
    "same server. Write one read statement (MATCH / OPTIONAL MATCH / WITH / "
    "UNWIND / RETURN, CALL { ... } subqueries). Differences from Neo4j:\n"
    "- No db.* or dbms.* procedures: find labels with "
    "MATCH (n) UNWIND labels(n) AS l RETURN DISTINCT l, and relationship "
    "types with MATCH ()-[r]->() RETURN DISTINCT type(r).\n"
    "- Catalog statements are SHOW INDEX INFO, SHOW CONSTRAINT INFO, "
    "SHOW STORAGE INFO and SHOW VERSION (not SHOW INDEXES / SHOW CONSTRAINTS).\n"
    "- No APOC. Built-in and query-module procedures are listed by "
    "CALL mg.procedures() YIELD name; only call read-only ones.\n"
    "- Vector search is CALL vector_search.search(\"<index>\", <k>, <vector>) "
    "YIELD node, similarity.\n"
    "Read-only: CREATE / MERGE / SET / DELETE / REMOVE, DROP, LOAD CSV / "
    "PARQUET / JSONL, stream and storage statements, and writing query "
    "modules are refused.\n"
    "Example: MATCH (a:<Label>)-[:<REL_TYPE>]->(b) "
    "RETURN b.<property> AS <alias>, count(*) AS n ORDER BY n DESC LIMIT 50"
)

__all__ = ["MEMGRAPH_AUTHORING_GUIDANCE"]
