"""Cap how many rows a read query returns without losing its ORDER BY.

Wrapping a query as ``SELECT * FROM (<query>) AS _q LIMIT n`` looks harmless, but
SQL does not promise that a derived table keeps its ORDER BY: Snowflake, BigQuery
and Redshift return the outer rows in any order, so "top 10 by revenue" can come
back unsorted. Appending the cap to the query itself keeps the order.

The helper is an AST check (sqlglot, parameterised by the caller's dialect), not a
SQL composer: each connector still decides its dialect and calls this from its own
folder.
"""

from __future__ import annotations

import logging

import sqlglot
from sqlglot import exp

logger = logging.getLogger(__name__)

_SET_OPS = tuple(t for t in (getattr(exp, "SetOperation", None), exp.Union, exp.Intersect, exp.Except) if t)


def cap_rows(query: str, max_rows: int, dialect: str) -> str:
    """Return ``query`` limited to ``max_rows`` rows, appending LIMIT so a top-level ORDER BY survives.

    - A query that already has a top-level LIMIT / FETCH is returned unchanged.
    - SELECT, WITH … SELECT and UNION / INTERSECT / EXCEPT get ``LIMIT n`` appended (on its own
      line, so a trailing ``--`` comment cannot swallow it).
    - Anything else (SHOW, DESCRIBE, …) is returned unchanged — it can't take a LIMIT clause
      on every engine, and wrapping it in a subquery fails anyway.
    - If the query can't be parsed, fall back to the subquery wrap (the previous behaviour)
      and log it, so nothing that used to run stops running.
    """
    n = int(max_rows)
    q = query.strip()
    while q.endswith(";"):
        q = q[:-1].rstrip()
    try:
        tree = sqlglot.parse_one(q, read=dialect)
    except Exception as e:  # noqa: BLE001 — any parser failure means "keep the old wrap"
        logger.warning("[row_cap] could not parse query for dialect %s; wrapping instead: %s", dialect, e)
        return f"SELECT * FROM ({q}) AS _q LIMIT {n}"
    if tree is None:
        return q
    if tree.args.get("limit") is not None or tree.args.get("fetch") is not None:
        return q
    if isinstance(tree, (exp.Select, *_SET_OPS)):
        return f"{q}\nLIMIT {n}"
    return q
