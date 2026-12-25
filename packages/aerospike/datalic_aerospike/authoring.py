"""Query-writing guidance for Aerospike, shown to the model that authors a read.

db-core's ``authoring_guidance`` asks the registered connector for this text;
it lives here because the request shape belongs to this connector's
``execute()``. Structure only — placeholders, no business vocabulary.
"""
from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the read as ONE JSON object — not AQL, not SQL, not client code. "
    "Records live in a set inside a namespace; pick the narrowest shape:\n"
    '- One record: {"set": "<set>", "key": "<user key>"}\n'
    '- Several records: {"set": "<set>", "keys": ["<key>", "<key>"]}\n'
    '- Secondary-index lookup: {"set": "<set>", "where": {"bin": "<bin>", "equals": <value>}} '
    'or {"set": "<set>", "where": {"bin": "<bin>", "between": [<lo int>, <hi int>]}} '
    "(the bin must have a secondary index; describe the set to see which do)\n"
    '- Bounded scan: {"set": "<set>", "limit": <n>}\n'
    'Add "namespace": "<namespace>" when the connection has no default one. '
    'Optional: "bins": ["<bin>", ...] to return only those bins, "limit": <n> '
    "(default 100, max 10000). Each result row has \"key\" plus one field per "
    "bin. Records come back unordered and there is no server-side join, sort "
    "or aggregation — aggregate the returned rows. Read-only: put, remove, "
    "operate, UDFs, info commands, truncate and filter expressions are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
