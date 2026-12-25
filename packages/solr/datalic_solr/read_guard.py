"""Read-only allowlist for Apache Solr requests.

A Solr connection in Datalic is read-only. Solr's HTTP API mixes reads and
writes on the same handlers and lets a *search* request reach write and
code-execution paths through parameters, so the guard works on three levels,
all fail-closed (anything not on a list is refused):

1. **Endpoints** (:func:`check_endpoint`) — every HTTP call the connector
   makes. Only ``POST /solr/<c>/select``, schema reads, ping, system info and
   the collection / core *listing* actions pass. ``/update``, ``/stream``,
   ``/sql``, ``/export``, ``/config``, ``/schema`` writes, replication,
   collection / core admin actions other than LIST / CLUSTERSTATUS / STATUS
   are not on the list.
2. **Parameter names** (:func:`validate_params`) — the search parameters the
   model may set. Refused by design: ``qt`` (switches the request handler,
   e.g. to ``/update``), ``shards`` / ``shards.*`` (fan-out to arbitrary
   hosts), ``stream.*`` (content streams: ``stream.body`` is an update body,
   ``stream.url`` / ``stream.file`` fetch remote or local content), ``update.*``,
   ``commit`` / ``optimize``, ``expr`` (streaming expressions can
   ``update()`` / ``delete()`` / ``commit()``), ``tr`` (XSLT), ``v.*``
   (Velocity templates — remote code execution), ``collection`` (reads other
   collections), and ``wt`` other than ``json``. Unknown names are refused.
3. **Local params at any depth** (:func:`check_local_params`) — every string
   value anywhere in the request (``q``, ``fq``, ``bq``, facet queries, JSON
   facet ``domain`` filters, stat functions, nested ``_query_`` clauses) is
   scanned for ``{!...}`` local-params blocks; each block's parser type must
   be on :data:`ALLOWED_PARSERS`. ``xmlparser`` (XXE), ``join`` with
   ``fromIndex`` (cross-collection read) and every unlisted parser are
   refused. ``defType`` is held to the same allowlist.

JSON Facet API objects are walked recursively: facet ``type`` values must be
on :data:`FACET_TYPES`, and their strings go through the local-params scan.
A JSON Query DSL object as ``query`` / ``filter`` is refused — strings only —
because its keys are parser names that would need the same allowlisting with
far more surface.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from typing import Any

from datalic_db_core.read_only import READ_ONLY_ERROR_MSG, ReadOnlyViolationError

logger = logging.getLogger(__name__)

_NAME_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}$")
_C = r"[A-Za-z0-9_][A-Za-z0-9_.-]*"

#: (method, path regex, required query params) — params map name -> allowed values.
_READ_ENDPOINTS: tuple[tuple[str, re.Pattern[str], dict[str, frozenset[str]]], ...] = tuple(
    (m, re.compile(p), q) for m, p, q in (
        ("GET", r"^/solr/admin/info/system$", {}),
        ("GET", r"^/solr/admin/collections$", {"action": frozenset({"LIST", "CLUSTERSTATUS"})}),
        ("GET", r"^/solr/admin/cores$", {"action": frozenset({"STATUS"})}),
        ("GET", rf"^/solr/{_C}/admin/ping$", {}),
        ("GET", rf"^/solr/{_C}/schema/fields$", {}),
        ("GET", rf"^/solr/{_C}/schema/fieldtypes$", {}),
        ("POST", rf"^/solr/{_C}/select$", {}),
    )
)

#: Query parsers a ``{!type ...}`` block or ``defType`` may name.
ALLOWED_PARSERS = frozenset({
    "lucene", "edismax", "dismax", "func", "frange", "term", "terms", "field",
    "prefix", "raw", "knn", "bool", "boost", "child", "parent", "collapse",
    "geofilt", "bbox", "join", "rerank", "simple", "complexphrase", "surround",
    "switch", "minhash", "vectorSimilarity", "knn_text_to_vector",
})

#: Parsers refused even though Solr ships them, with the reason.
REFUSED_PARSERS: dict[str, str] = {
    "xmlparser": "the XML query parser has allowed XML external-entity reads",
    "ltr": "learning-to-rank reads a model store the guard cannot inspect",
    "graph": "not on the read allowlist",
    "hash": "not on the read allowlist",
    "mlt": "not on the read allowlist",
}

#: Local-param keys refused inside any block.
_REFUSED_LOCAL_KEYS = {"fromIndex": "join fromIndex reads another collection"}

#: Exact parameter names the model may set.
_PARAMS = frozenset({
    "q", "fq", "fl", "rows", "start", "sort", "defType", "df", "q.op", "qf", "pf",
    "pf2", "pf3", "ps", "ps2", "ps3", "qs", "mm", "mm.autoRelax", "tie", "bq",
    "bf", "boost", "uf", "sow", "lowercaseOperators", "stopwords", "facet",
    "json.facet", "stats", "group", "hl", "cursorMark", "timeAllowed",
    "debugQuery", "debug", "echoParams", "omitHeader", "wt", "indent",
    "minExactCount", "segmentTerminateEarly", "rq", "fl.score", "spellcheck",
    "terms", "json.nl",
})

#: Parameter-name prefixes the model may set (facet.limit, stats.field, ...).
_PARAM_PREFIXES = ("facet.", "stats.", "hl.", "group.", "spellcheck.", "terms.")

#: Per-field overrides: f.<field>.facet.limit, f.<field>.hl.snippets, ...
_PER_FIELD_RE = re.compile(r"^f\.[A-Za-z0-9_.*-]+\.(facet|hl|stats)\.[A-Za-z.]+$")

#: Parameters refused with a specific reason (checked before the allowlist).
REFUSED_PARAMS: dict[str, str] = {
    "qt": "qt switches the request handler (for example to /update)",
    "shards": "shards sends the request to arbitrary hosts",
    "collection": "collection reads other collections",
    "commit": "commit is an index write",
    "optimize": "optimize is an index write",
    "expungeDeletes": "expungeDeletes is an index write",
    "expr": "streaming expressions can update, delete and commit",
    "tr": "XSLT response writers are not allowed",
    "stream": "content streams are update bodies or remote fetches",
}
_REFUSED_PREFIXES: dict[str, str] = {
    "shards.": "shards.* configures fan-out to other hosts",
    "stream.": "stream.* is an update body or a remote / local file fetch",
    "update.": "update.* configures an index write",
    "v.": "Velocity templates execute code",
    "_route_": "routing parameters are not allowed",
}

#: JSON Facet API facet types.
FACET_TYPES = frozenset({"terms", "range", "query", "heatmap", "func"})

#: Top-level keys of the JSON request object the model writes.
REQUEST_KEYS = frozenset({
    "collection", "params", "query", "filter", "fields", "limit", "offset",
    "sort", "facet",
})

_LOCAL_PARAMS_RE = re.compile(r"\{!(.*?)\}", re.DOTALL)


@dataclass(frozen=True)
class SolrRequest:
    """A query that passed the guard: target collection + JSON request body."""

    collection: str
    body: dict[str, Any]


def _refuse(reason: str) -> ReadOnlyViolationError:
    logger.warning("[solr.read_guard] refused: %s", reason)
    return ReadOnlyViolationError(f"{READ_ONLY_ERROR_MSG} ({reason})")


def check_collection_name(name: Any) -> str:
    """Return ``name`` if it is a plain collection / core name, else raise ValueError."""
    if not isinstance(name, str) or not _NAME_RE.match(name) or ".." in name:
        raise ValueError(f"invalid Solr collection name: {name!r}")
    return name


def check_endpoint(method: str, path: str, params: dict[str, Any] | None = None) -> None:
    """Refuse any HTTP call that is not one of the read endpoints / admin read actions."""
    m = (method or "").upper()
    params = params or {}
    if ".." not in (path or ""):
        for allowed_method, pattern, required in _READ_ENDPOINTS:
            if m != allowed_method or not pattern.match(path or ""):
                continue
            ok = True
            for name, values in required.items():
                if str(params.get(name, "")).upper() not in values:
                    ok = False
            extra = set(params) - set(required) - {"wt", "showDefaults", "core", "indexInfo"}
            if ok and not extra:
                return
    raise _refuse(f"{m} {path} {params or ''} is not a read endpoint".rstrip())


def _parse_local_block(block: str) -> tuple[str | None, dict[str, str]]:
    """Split the inside of ``{!...}`` into (parser type, key=value params)."""
    tokens = re.findall(r"""(\w[\w.]*)\s*=\s*('[^']*'|"[^"]*"|\S+)|(\S+)""", block)
    parser: str | None = None
    keys: dict[str, str] = {}
    for i, (key, value, bare) in enumerate(tokens):
        if bare:
            if i == 0:
                parser = bare
            else:
                raise _refuse(f"unparseable local-params block {{!{block}}}")
        else:
            keys[key] = value.strip("'\"")
    if "type" in keys:
        if parser is not None and parser != keys["type"]:
            raise _refuse(f"conflicting parser types in {{!{block}}}")
        parser = keys["type"]
    return parser, keys


def check_parser(parser: str, where: str) -> None:
    """Refuse a parser name that is not on the allowlist."""
    if parser in REFUSED_PARSERS:
        raise _refuse(f"query parser {parser!r} in {where}: {REFUSED_PARSERS[parser]}")
    if parser not in ALLOWED_PARSERS:
        raise _refuse(f"query parser {parser!r} in {where} is not on the read allowlist")


def check_local_params(value: Any, where: str = "$") -> None:
    """Scan every string at any depth for ``{!...}`` blocks; allowlist their parsers."""
    if isinstance(value, str):
        if "{!" in value and not _LOCAL_PARAMS_RE.search(value):
            raise _refuse(f"unterminated local-params block in {where}")
        for block in _LOCAL_PARAMS_RE.findall(value):
            parser, keys = _parse_local_block(block)
            for key, reason in _REFUSED_LOCAL_KEYS.items():
                if key in keys:
                    raise _refuse(f"{reason} ({where})")
            if parser is not None:
                check_parser(parser, where)
            if "defType" in keys:
                check_parser(keys["defType"], f"{where}.defType")
            # A nested v='...' / reRankQuery=... holds another query: scan it too.
            for key, inner in keys.items():
                if "{!" in inner:
                    check_local_params(inner, f"{where}.{key}")
    elif isinstance(value, dict):
        for key, inner in value.items():
            check_local_params(inner, f"{where}.{key}")
    elif isinstance(value, (list, tuple)):
        for i, inner in enumerate(value):
            check_local_params(inner, f"{where}[{i}]")


def _check_param_name(name: str) -> None:
    if name in REFUSED_PARAMS:
        raise _refuse(f"parameter {name!r}: {REFUSED_PARAMS[name]}")
    for prefix, reason in _REFUSED_PREFIXES.items():
        if name.startswith(prefix):
            raise _refuse(f"parameter {name!r}: {reason}")
    if name in _PARAMS or name.startswith(_PARAM_PREFIXES) or _PER_FIELD_RE.match(name):
        return
    raise _refuse(f"parameter {name!r} is not a read-only search parameter")


def validate_params(params: dict[str, Any]) -> None:
    """Allowlist parameter names and values (``wt``, ``defType``, local params)."""
    if not isinstance(params, dict):
        raise ValueError('"params" must be an object of Solr parameters')
    for name, value in params.items():
        _check_param_name(name)
        if isinstance(value, dict):
            raise ValueError(f"parameter {name!r} must be a string, number, bool or list")
    wt = params.get("wt")
    if wt is not None and wt != "json":
        raise _refuse(f"wt={wt!r}: only the json response writer is allowed")
    def_type = params.get("defType")
    if def_type is not None:
        check_parser(str(def_type), "defType")
    json_facet = params.get("json.facet")
    if json_facet is not None:
        try:
            parsed = json.loads(json_facet) if isinstance(json_facet, str) else json_facet
        except json.JSONDecodeError as e:
            raise ValueError(f"json.facet is not valid JSON: {e}") from e
        check_json_facet(parsed, "params.json.facet")
    check_local_params(params, "params")


def check_json_facet(facet: Any, where: str = "facet") -> None:
    """Walk a JSON Facet API object; allowlist facet types; scan its strings."""
    if isinstance(facet, dict):
        ftype = facet.get("type")
        if ftype is not None and ftype not in FACET_TYPES:
            raise _refuse(f"facet type {ftype!r} at {where} is not allowed")
        for key, value in facet.items():
            if key in ("type",):
                continue
            check_json_facet(value, f"{where}.{key}")
    elif isinstance(facet, list):
        for i, value in enumerate(facet):
            check_json_facet(value, f"{where}[{i}]")
    elif isinstance(facet, str):
        check_local_params(facet, where)
    elif facet is not None and not isinstance(facet, (bool, int, float)):
        raise ValueError(f"unsupported value at {where}: {type(facet).__name__}")


def validate_query(query: Any) -> SolrRequest:
    """Validate the model-written request object; return the JSON body to POST."""
    if isinstance(query, str):
        try:
            query = json.loads(query)
        except json.JSONDecodeError as e:
            raise ValueError(f"Solr query must be one JSON object: {e}") from e
    if not isinstance(query, dict):
        raise ValueError(
            'Solr query must be one JSON object like {"collection": "<c>", "query": "*:*"}'
        )
    unknown = sorted(set(query) - REQUEST_KEYS)
    if unknown:
        raise _refuse(f"request keys {unknown} are not allowed (allowed: {sorted(REQUEST_KEYS)})")
    collection = query.get("collection")
    if collection is None:
        raise ValueError('Solr query must name its collection: {"collection": "<c>", ...}')
    check_collection_name(collection)
    body: dict[str, Any] = {}
    for key in ("query", "filter"):
        if key in query:
            value = query[key]
            items = value if (key == "filter" and isinstance(value, list)) else [value]
            for item in items:
                if not isinstance(item, str):
                    raise _refuse(
                        f'"{key}" must be a query string (JSON Query DSL objects are not allowed)'
                    )
            check_local_params(value, key)
            body[key] = value
    for key in ("fields", "limit", "offset", "sort"):
        if key in query:
            value = query[key]
            if isinstance(value, dict):
                raise ValueError(f'"{key}" must be a string, number or list')
            check_local_params(value, key)
            body[key] = value
    if "facet" in query:
        if not isinstance(query["facet"], dict):
            raise ValueError('"facet" must be a JSON Facet API object')
        check_json_facet(query["facet"])
        body["facet"] = query["facet"]
    if "params" in query:
        validate_params(query["params"])
        body["params"] = dict(query["params"])
    return SolrRequest(collection=collection, body=body)


__all__ = [
    "ALLOWED_PARSERS",
    "FACET_TYPES",
    "REFUSED_PARAMS",
    "REFUSED_PARSERS",
    "SolrRequest",
    "check_collection_name",
    "check_endpoint",
    "check_json_facet",
    "check_local_params",
    "check_parser",
    "validate_params",
    "validate_query",
]
