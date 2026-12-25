"""Decode GraphSON (v2/v3 typed JSON) into plain JSON-safe Python values.

Neptune's ``/gremlin`` HTTP endpoint and TinkerPop Gremlin Server both
answer in typed GraphSON: every non-string value is wrapped as
``{"@type": "g:Int64", "@value": 5}`` and maps are flattened into
alternating key/value lists (``g:Map``). Tabular consumers need plain
values, so this module unwraps them. Elements (vertices, edges) become
dicts with ``id`` / ``label`` (+ ``properties`` when the server sent them).
"""

from __future__ import annotations

import base64
import logging
from datetime import datetime, UTC
from typing import Any

logger = logging.getLogger(__name__)

_SCALAR_TYPES = frozenset({
    "g:Int32", "g:Int64", "g:Double", "g:Float", "gx:BigDecimal", "gx:BigInteger",
    "gx:Byte", "gx:Int16", "gx:Char", "g:Class", "g:UUID",
})


def _key(value: Any) -> str:
    """Map keys may be typed (``g:T`` id/label) or non-strings — make them strings."""
    plain = decode_graphson(value)
    if isinstance(plain, str):
        return plain
    return str(plain)


def _element(value: dict[str, Any], kind: str) -> dict[str, Any]:
    out: dict[str, Any] = {"id": decode_graphson(value.get("id")), "label": value.get("label")}
    if kind == "edge":
        out["outV"] = decode_graphson(value.get("outV"))
        out["inV"] = decode_graphson(value.get("inV"))
    props = value.get("properties")
    if isinstance(props, dict) and props:
        flat: dict[str, Any] = {}
        for name, entries in props.items():
            decoded = decode_graphson(entries)
            if isinstance(decoded, list):
                values = [d.get("value") if isinstance(d, dict) and "value" in d else d
                          for d in decoded]
                flat[name] = values[0] if len(values) == 1 else values
            elif isinstance(decoded, dict) and "value" in decoded:
                flat[name] = decoded["value"]
            else:
                flat[name] = decoded
        out["properties"] = flat
    return out


def decode_graphson(value: Any) -> Any:
    """Recursively unwrap a GraphSON value into plain JSON-safe Python."""
    if isinstance(value, list):
        return [decode_graphson(v) for v in value]
    if not isinstance(value, dict):
        return value
    if "@type" not in value or "@value" not in value:
        return {str(k): decode_graphson(v) for k, v in value.items()}
    gtype = value["@type"]
    raw = value["@value"]
    if gtype in ("g:List", "g:Set"):
        return [decode_graphson(v) for v in raw or []]
    if gtype == "g:Map":
        items = list(raw or [])
        return {_key(items[i]): decode_graphson(items[i + 1]) for i in range(0, len(items) - 1, 2)}
    if gtype == "g:BulkSet":
        items = list(raw or [])
        out: list[Any] = []
        for i in range(0, len(items) - 1, 2):
            bulk = decode_graphson(items[i + 1])
            out.extend([decode_graphson(items[i])] * int(bulk or 1))
        return out
    if gtype == "g:Traverser":
        return decode_graphson(raw.get("value"))
    if gtype in _SCALAR_TYPES:
        return raw
    if gtype in ("g:Date", "g:Timestamp"):
        return datetime.fromtimestamp(int(raw) / 1000, tz=UTC).isoformat()
    if gtype in ("g:T", "g:Direction", "g:Cardinality", "g:Column", "g:Order", "g:Pop",
                 "g:Scope", "g:Operator"):
        return str(raw)
    if gtype == "g:Vertex":
        return _element(raw, "vertex")
    if gtype == "g:Edge":
        return _element(raw, "edge")
    if gtype == "g:VertexProperty":
        return {"id": decode_graphson(raw.get("id")), "label": raw.get("label"),
                "value": decode_graphson(raw.get("value"))}
    if gtype == "g:Property":
        return {"key": raw.get("key"), "value": decode_graphson(raw.get("value"))}
    if gtype == "g:Path":
        return {"labels": decode_graphson(raw.get("labels")),
                "objects": decode_graphson(raw.get("objects"))}
    if gtype == "g:Tree":
        return decode_graphson(raw)
    if gtype == "gx:ByteBuffer":
        return raw if isinstance(raw, str) else base64.b64encode(bytes(raw)).decode()
    # An unrecognised type keeps its value (decoded) — it is data, never code.
    logger.debug("[graphson] unknown type %s; passing value through", gtype)
    return decode_graphson(raw)


__all__ = ["decode_graphson"]
