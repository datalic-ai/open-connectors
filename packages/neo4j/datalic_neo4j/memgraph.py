"""Memgraph — the Bolt family's second key, served by the Neo4j driver.

Memgraph speaks Bolt and openCypher, so the official ``neo4j`` async driver
connects to it and every Cypher read the Neo4j connector composes (MATCH,
SKIP / LIMIT paging, ``CALL { }`` subqueries, count queries) runs unchanged.
What differs is the server's *catalog and admin surface*, which is Memgraph's
own rather than Neo4j's:

==========================  ==========================  =============================
Surface                     Neo4j                       Memgraph
==========================  ==========================  =============================
Labels / rel types          ``CALL db.labels()`` ...    no ``db.*`` procedures — a
                                                        ``MATCH`` + ``DISTINCT`` scan
Property keys               ``CALL db.propertyKeys()``  ``MATCH`` + ``keys()`` scan
Version                     ``dbms.components()``       ``SHOW VERSION``
Indexes                     ``SHOW INDEXES``            ``SHOW INDEX INFO``
Constraints                 ``SHOW CONSTRAINTS``        ``SHOW CONSTRAINT INFO``
Procedures / functions      ``SHOW PROCEDURES``         ``CALL mg.procedures()``
EXPLAIN / PROFILE           plan in the result summary  plan returned as result rows
Databases                   ``SHOW DATABASES``          one database (multi-tenancy
                                                        is an Enterprise feature)
Vector search               ``db.index.vector...``      ``vector_search.search``
Admin / writes              Cypher + APOC               + storage, stream and query-
                                                        module statements
==========================  ==========================  =============================

Each row is handled here, in the family package, behind the ``memgraph``
connector key. All Cypher stays in this package (root rule: dialect code lives
in the dialect's folder).
"""

from __future__ import annotations

import logging
import re
from typing import Any

from neo4j import AsyncGraphDatabase

from datalic_db_core import (
    DatabaseStats,
    DbObject,
    ExplainResult,
    IndexInfo,
    RunningQuery,
    rank_object_matches,
)

from datalic_neo4j.authoring import MEMGRAPH_AUTHORING_GUIDANCE
from datalic_neo4j.connector import Neo4jConnector
from datalic_neo4j.objects import _CATEGORY_KEYS, _DDL_CATEGORIES
from datalic_neo4j.read_guard import enforce_memgraph_read_only

logger = logging.getLogger(__name__)

#: Memgraph's single database in a Community deployment. It is also the name
#: ``SHOW DATABASE`` reports, so the scope introspection uses it verbatim.
DEFAULT_MEMGRAPH_DATABASE = "memgraph"

#: Upper bound on how many distinct labels / relationship types / property
#: keys a catalog scan returns. Memgraph has no catalog procedure for them, so
#: the scan reads the graph; the bound keeps a pathological graph from
#: returning an unbounded list.
CATALOG_SCAN_LIMIT = 1000

#: Cap per catalog source in :meth:`MemgraphConnector.search_objects`, the
#: same bound the Neo4j search uses.
_SEARCH_SCAN_CAP = 200


def _first(record: dict[str, Any], *keys: str) -> Any:
    """Return the first present (non-None) value among ``keys`` in ``record``.

    Memgraph's ``SHOW ... INFO`` column headers changed spelling between
    releases (``index type`` vs ``index_type``); reading both keeps one
    connector working across them.
    """
    for key in keys:
        if key in record and record[key] is not None:
            return record[key]
    return None


def _as_list(value: Any) -> list[Any]:
    """Return ``value`` as a list: lists pass through, a scalar is wrapped, None is empty."""
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        return list(value)
    return [value]


def _format_plan_rows(rows: list[dict[str, Any]]) -> str:
    """Render EXPLAIN / PROFILE result rows as plan text, one row per line.

    ``EXPLAIN`` rows hold a single ``QUERY PLAN`` column; ``PROFILE`` rows hold
    one operator per row with its hit and timing columns.
    """
    lines: list[str] = []
    for row in rows:
        if len(row) == 1:
            lines.append(str(next(iter(row.values()))))
        else:
            lines.append(" | ".join(f"{k}: {v}" for k, v in row.items()))
    return "\n".join(lines)


class MemgraphConnector(Neo4jConnector):
    """Memgraph connector — Bolt + openCypher through the Neo4j driver.

    Inherits every read path from :class:`Neo4jConnector`; overrides only the
    catalog, version, plan, admin and vector-index surfaces where Memgraph's
    server differs (see the module table). Read-only enforcement adds
    Memgraph's own write/admin statements and query modules on top of the
    Neo4j Cypher guard.
    """

    database_type = "memgraph"
    authoring_guidance = MEMGRAPH_AUTHORING_GUIDANCE
    read_only_guard = staticmethod(enforce_memgraph_read_only)

    def __init__(self, config: dict[str, Any]) -> None:
        super().__init__(config)
        # Memgraph Community has no multi-tenancy: a session that names a
        # database is refused unless it is the default one, so the session
        # names none unless the user configured one (Enterprise tenants).
        self._database = config.get("database") or None
        self._uri = config.get("uri", "bolt://localhost:7687")
        # Memgraph ships with authentication off; empty credentials are the
        # default rather than Neo4j's "neo4j" user.
        self._username = config.get("username") or ""
        self._password = config.get("password") or ""

    # --- Connection ---

    async def connect(self) -> None:
        """Open the Bolt driver; authenticates only when a username is configured."""
        if self._driver is not None:
            return
        kwargs: dict[str, Any] = {}
        if self._encrypted is not None:
            kwargs["encrypted"] = self._encrypted
        auth = (self._username, self._password) if self._username else None
        self._driver = AsyncGraphDatabase.driver(self._uri, auth=auth, **kwargs)
        await self._driver.verify_connectivity()

    # --- Read-only enforcement ---

    def _guard_read(self, query: str) -> None:
        """Refuse Cypher that would change the server: Neo4j's surface plus Memgraph's own.

        Every inherited read path (``execute``, ``count_query``, the scoped
        read, ``enforce_read_only``) calls this hook.
        """
        enforce_memgraph_read_only(query)

    # --- Paging ---

    async def _result_columns(self, query: str) -> list[str]:
        """The column names ``query`` returns, read from the RUN reply only.

        The driver learns the keys when the server accepts the statement; the
        session is then closed without pulling, so no rows are produced.
        """
        async with self._read_session() as session:
            result = await session.run(query)
            return [str(k) for k in result.keys()]

    async def _paged_cypher(
        self, query: str, max_rows: int, order_by: str | None, order_dir: str, offset: int
    ) -> str:
        """Paged read with the subquery's columns named explicitly.

        Memgraph accepts ``CALL { <q> } RETURN *`` but exports nothing from the
        subquery through ``*`` — the result has no columns and no rows, with no
        error. Naming the columns (``RETURN `a`, `b```) returns them. So the
        columns are read from the server first and the wrapper names them;
        sorting, SKIP and the one-row over-read work as on Neo4j.
        """
        inner = query.strip().rstrip(";").strip()
        columns = await self._result_columns(inner)
        if not columns:
            raise ValueError("Memgraph returned no columns for the query; nothing to page")
        order_clause = ""
        if order_by:
            direction = (order_dir or "asc").lower()
            if direction not in ("asc", "desc"):
                raise ValueError(
                    f"unknown sort direction: {order_dir!r} (expected 'asc' or 'desc')"
                )
            col = self._validate_label(order_by)
            if col not in columns:
                raise ValueError(f"order_by {order_by!r} is not a returned column: {columns}")
            order_clause = f"ORDER BY {_column_ref(col)} {direction.upper()} "
        projection = ", ".join(_projected(c) for c in columns)
        return (
            f"CALL {{\n{inner}\n}}\n"
            f"RETURN {projection}\n"
            f"{order_clause}SKIP {int(offset)} LIMIT {int(max_rows) + 1}"
        )

    # --- Catalog ---

    async def _distinct_labels(self) -> list[str]:
        records = await self._run_query(
            "MATCH (n) UNWIND labels(n) AS label "
            f"RETURN DISTINCT label ORDER BY label LIMIT {CATALOG_SCAN_LIMIT}"
        )
        return [str(r["label"]) for r in records if r.get("label")]

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Node labels as ``{name, schema, fully_qualified}`` (no ``db.labels()`` on Memgraph)."""
        return [
            {"name": label, "schema": None, "fully_qualified": label}
            for label in await self._distinct_labels()
        ]

    async def get_relationship_types(self) -> list[str]:
        """Distinct relationship types, read from the graph (no ``db.relationshipTypes()``)."""
        records = await self._run_query(
            "MATCH ()-[r]->() WITH DISTINCT type(r) AS relationshipType "
            "RETURN relationshipType ORDER BY relationshipType "
            f"LIMIT {CATALOG_SCAN_LIMIT}"
        )
        return [str(r["relationshipType"]) for r in records if r.get("relationshipType")]

    async def _property_keys(self) -> list[str]:
        records = await self._run_query(
            "MATCH (n) UNWIND keys(n) AS propertyKey "
            "WITH DISTINCT propertyKey RETURN propertyKey ORDER BY propertyKey "
            f"LIMIT {CATALOG_SCAN_LIMIT}"
        )
        return [str(r["propertyKey"]) for r in records if r.get("propertyKey")]

    async def _index_rows(self) -> list[dict[str, Any]]:
        """``SHOW INDEX INFO`` rows, normalised to ``name / type / label / properties``.

        Memgraph indexes have no name; the name is composed from what the
        index covers (``:Label(prop)``), which is also how Memgraph's own DDL
        refers to it.
        """
        out: list[dict[str, Any]] = []
        for rec in await self._run_query("SHOW INDEX INFO"):
            label = _first(rec, "label", "Label")
            props = [str(p) for p in _as_list(_first(rec, "property", "properties"))]
            index_type = str(_first(rec, "index type", "index_type") or "label")
            target = f":{label}" + (f"({', '.join(props)})" if props else "")
            out.append({
                "name": target, "type": index_type, "label": label,
                "properties": props,
                "create_statement": f"CREATE INDEX ON {target};",
            })
        return out

    async def _constraint_rows(self) -> list[dict[str, Any]]:
        """``SHOW CONSTRAINT INFO`` rows, normalised to ``name / type / label / properties``."""
        out: list[dict[str, Any]] = []
        for rec in await self._run_query("SHOW CONSTRAINT INFO"):
            ctype = str(_first(rec, "constraint type", "constraint_type") or "")
            label = _first(rec, "label", "Label")
            props = [str(p) for p in _as_list(_first(rec, "properties", "property"))]
            name = f"{ctype} :{label}({', '.join(props)})"
            out.append({
                "name": name, "type": ctype, "label": label, "properties": props,
                "create_statement": _constraint_ddl(ctype, label, props),
            })
        return out

    async def get_indexes(self, table: str, schema: str | None = None) -> list[IndexInfo]:
        """Indexes on label ``table`` from ``SHOW INDEX INFO``."""
        return [
            IndexInfo(
                name=row["name"], table=table, columns=row["properties"],
                index_type=row["type"].lower(), unique=False,
            )
            for row in await self._index_rows()
            if row["label"] == table
        ]

    async def get_constraints(self, table: str | None = None) -> list[dict]:
        """Constraints from ``SHOW CONSTRAINT INFO``, optionally for one label."""
        return [
            {
                "name": row["name"], "type": row["type"], "entity_type": "NODE",
                "labels": [row["label"]], "properties": row["properties"],
            }
            for row in await self._constraint_rows()
            if table is None or row["label"] == table
        ]

    # --- Metadata ---

    async def get_version(self) -> str:
        """``Memgraph <version>`` from ``SHOW VERSION``."""
        records = await self._run_query("SHOW VERSION")
        version = _first(records[0], "version") if records else None
        return f"Memgraph {version}" if version else "Memgraph (unknown version)"

    async def get_database_stats(self) -> DatabaseStats:
        """Version, label count and node / edge counts from ``SHOW STORAGE INFO``."""
        version = await self.get_version()
        labels = await self.list_tables()
        extra: dict[str, Any] = {"relationship_types": await self.get_relationship_types()}
        storage = {
            str(r.get("storage info")): r.get("value")
            for r in await self._run_query("SHOW STORAGE INFO")
        }
        for src, dst in (("vertex_count", "total_nodes"), ("edge_count", "total_relationships")):
            if storage.get(src) is not None:
                extra[dst] = storage[src]
        return DatabaseStats(
            database_name=self._database or DEFAULT_MEMGRAPH_DATABASE,
            database_type=self.database_type,
            version=version,
            table_count=len(labels),
            total_size=str(storage.get("memory_res")) if storage.get("memory_res") else None,
            extra=extra,
        )

    async def explain(self, query: str | dict | list, analyze: bool = False) -> ExplainResult:
        """Plan text from the rows ``EXPLAIN`` / ``PROFILE`` return on Memgraph.

        Neo4j puts the plan in the result summary; Memgraph returns it as the
        result itself (one ``QUERY PLAN`` row per operator for EXPLAIN, one
        operator row with hits and timings for PROFILE).
        """
        if not isinstance(query, str):
            raise ValueError("Memgraph requires Cypher query strings for EXPLAIN")
        self._guard_read(query)
        prefix = "PROFILE" if analyze else "EXPLAIN"
        rows = await self._run_query(f"{prefix} {query.strip().rstrip(';')}")
        return ExplainResult(plan_text=_format_plan_rows(rows), plan_json={"rows": rows})

    async def get_running_queries(self) -> list[RunningQuery]:
        """Running transactions from ``SHOW TRANSACTIONS`` (the caller's own included)."""
        result: list[RunningQuery] = []
        for rec in await self._run_query("SHOW TRANSACTIONS"):
            text = " ".join(str(q) for q in _as_list(rec.get("query")))
            if not text or text.strip().upper().startswith("SHOW TRANSACTIONS"):
                continue
            result.append(RunningQuery(
                pid=str(rec.get("transaction_id", "")), query=text, state="running",
                duration_ms=0, user=rec.get("username") or "",
                database=self._database or DEFAULT_MEMGRAPH_DATABASE,
            ))
        return result

    async def introspect_scope(self) -> dict:
        """The single Memgraph database and its node labels (no ``system`` database)."""
        await self.connect()
        labels = await self._distinct_labels()
        name = self._database or DEFAULT_MEMGRAPH_DATABASE
        return {
            "databases": [{"name": name, "schema_count": 1, "table_count": len(labels)}],
            "objects": [
                {"database": name, "schema": None, "name": label, "object_type": "node_label",
                 "is_writable_target": False, "is_federation_route": False}
                for label in labels
            ],
        }

    # --- Object catalog (SupportsObjectList / ObjectDDL / ObjectSearch) ---

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        """Objects of ``category`` read through Memgraph's own catalog statements."""
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")
        if category == "node_labels":
            return [DbObject(n, "node_labels", native_type="LABEL")
                    for n in await self._distinct_labels()]
        if category == "rel_types":
            return [DbObject(n, "rel_types", native_type="RELATIONSHIP")
                    for n in await self.get_relationship_types()]
        if category == "property_keys":
            return [DbObject(n, "property_keys", native_type="PROPERTY KEY")
                    for n in await self._property_keys()]
        if category == "constraints":
            return [DbObject(r["name"], "constraints", native_type="CONSTRAINT")
                    for r in await self._constraint_rows()]
        if category == "indexes":
            return [DbObject(r["name"], "indexes", native_type="INDEX")
                    for r in await self._index_rows()]
        if category == "procedures":
            records = await self._run_query(
                "CALL mg.procedures() YIELD name RETURN name ORDER BY name"
            )
            return [DbObject(r["name"], "procedures", native_type="PROCEDURE") for r in records]
        if category == "functions":
            records = await self._run_query(
                "CALL mg.functions() YIELD name RETURN name ORDER BY name"
            )
            return [DbObject(r["name"], "functions", native_type="FUNCTION") for r in records]
        raise ValueError(f"unhandled object category: {category}")

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        """The CREATE statement for an index or constraint, composed from its catalog row.

        Memgraph's ``SHOW ... INFO`` has no ``createStatement`` column, so the
        statement is rebuilt from what the row says the object covers.
        """
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")
        if category == "constraints":
            rows = await self._constraint_rows()
        elif category == "indexes":
            rows = await self._index_rows()
        else:
            raise ValueError(f"unhandled DDL category: {category}")
        for row in rows:
            if row["name"] == name:
                return row["create_statement"]
        raise ValueError(f"{category[:-1]} not found: {name}")

    async def search_objects(self, query: str, limit: int = 50) -> list[DbObject]:
        """Case-insensitive name search over labels, rel types, constraints and indexes."""
        q = query.lower()
        hits: list[DbObject] = []
        sources: list[tuple[list[str], str, str]] = [
            (await self._distinct_labels(), "node_labels", "LABEL"),
            (await self.get_relationship_types(), "rel_types", "RELATIONSHIP"),
            ([r["name"] for r in await self._constraint_rows()], "constraints", "CONSTRAINT"),
            ([r["name"] for r in await self._index_rows()], "indexes", "INDEX"),
        ]
        for names, category, native in sources:
            for name in names[:_SEARCH_SCAN_CAP]:
                if name and q in name.lower():
                    hits.append(DbObject(name, category, native_type=native))
        return rank_object_matches(query, hits)[:limit]

    # --- Vector search (vector_search query module, Memgraph 3.x) ---

    async def _list_vector_indexes(self) -> list[dict[str, Any]]:
        """``SHOW VECTOR INDEX INFO`` rows in the Neo4j index shape the mixin reads."""
        out: list[dict[str, Any]] = []
        for rec in await self._run_query("SHOW VECTOR INDEX INFO"):
            name = _first(rec, "index_name", "index name", "name")
            label = _first(rec, "label", "label_name")
            prop = _first(rec, "property", "property_name")
            if name and label and prop:
                out.append({
                    "name": str(name), "type": "VECTOR",
                    "labelsOrTypes": [str(label)], "properties": [str(prop)],
                    "metric": _first(rec, "metric"),
                    "dimension": _first(rec, "dimension"),
                })
        return out

    def _vector_query_clause(self) -> str:
        """Memgraph's vector index call; ``similarity`` is the bigger-is-nearer score."""
        return (
            "CALL vector_search.search($index, $pool, $vector) "
            "YIELD node AS n, similarity AS score "
        )


_BARE_IDENT_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def _backtick(name: str) -> str:
    """Quote a Cypher identifier with backticks, doubling any embedded backtick."""
    return "`" + name.replace("`", "``") + "`"


def _column_ref(name: str) -> str:
    """Reference a returned column: bare when it is a plain identifier, else quoted."""
    return name if _BARE_IDENT_RE.match(name) else _backtick(name)


def _projected(name: str) -> str:
    """Project a column so the result key is exactly ``name``.

    Memgraph names an un-aliased result column by its literal text, quotes
    included — ``RETURN `name``` yields a column called ```name``` — so a
    quoted reference is aliased back to its own name.
    """
    ref = _column_ref(name)
    return ref if ref == name else f"{ref} AS {ref}"


def _constraint_ddl(ctype: str, label: Any, props: list[str]) -> str:
    """Compose Memgraph's CREATE CONSTRAINT statement for one constraint row.

    Memgraph reports three constraint kinds; each has its own spelling. An
    unknown kind raises rather than guessing a statement that would not
    recreate the constraint.
    """
    kind = ctype.strip().lower()
    if kind == "exists":
        return f"CREATE CONSTRAINT ON (n:{label}) ASSERT EXISTS (n.{props[0]});"
    if kind == "unique":
        cols = ", ".join(f"n.{p}" for p in props)
        return f"CREATE CONSTRAINT ON (n:{label}) ASSERT {cols} IS UNIQUE;"
    if kind == "data_type":
        return f"CREATE CONSTRAINT ON (n:{label}) ASSERT n.{props[0]} IS TYPED;"
    raise ValueError(f"unknown Memgraph constraint type: {ctype!r}")


__all__ = [
    "CATALOG_SCAN_LIMIT",
    "DEFAULT_MEMGRAPH_DATABASE",
    "MemgraphConnector",
]
