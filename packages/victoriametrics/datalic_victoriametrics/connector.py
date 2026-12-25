"""VictoriaMetrics connector — read-only MetricsQL over the Prometheus-compatible HTTP API.

Works against single-node VictoriaMetrics (``http://host:8428``) and a cluster's
``vmselect`` (``http://host:8481`` with ``tenant`` set, which prefixes every path
with ``/select/<tenant>/prometheus``).

Metrics mapping onto the universal connector contract:

- ``list_tables``     -> metric names (``__name__`` label values)
- ``describe_table``  -> the metric's label names, plus ``timestamp`` and ``value``
- ``sample`` / ``read_rows`` -> the metric's current instant vector, one row per series
- ``execute``         -> a MetricsQL instant query (string or ``{query, time}``) or a
  range query (``{query, start, end, step}``)
- ``analyze_column``  -> a label's value distribution, or the sample-value statistics
  when the column is ``value``

Every MetricsQL fragment is composed here and every path comes from the fixed
allowlist in :mod:`datalic_victoriametrics.read_guard`.
"""
from __future__ import annotations

import datetime as _dt
import logging
import math
import re
import time
from typing import Any

from datalic_victoriametrics.read_guard import check_request as _read_only_guard
from datalic_db_core import ColumnInfo, QueryResponse, SchemaResponse

from datalic_victoriametrics.authoring import AUTHORING_GUIDANCE
from datalic_victoriametrics.profile import apply_counts, new_envelope
from datalic_victoriametrics.read_guard import (
    PromQLRefused,
    check_label_name,
    check_matchers,
    check_metric_name,
    check_promql,
    check_request,
    endpoint_path,
)

logger = logging.getLogger(__name__)

#: Columns ``describe_table`` adds to the metric's labels.
VALUE_COLUMN = "value"
TIME_COLUMN = "timestamp"
_TENANT = re.compile(r"^\d{1,10}(?::\d{1,10})?$")


def iso(ts: Any) -> str:
    """Unix seconds (float or string) as an RFC 3339 UTC string."""
    return _dt.datetime.fromtimestamp(float(ts), tz=_dt.timezone.utc).isoformat()


def number(raw: Any) -> float | None:
    """A sample value (a string) as a float; NaN / Inf become ``None``."""
    try:
        v = float(raw)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(v) or math.isinf(v) else v


def flatten(data: dict[str, Any]) -> list[dict[str, Any]]:
    """Turn a ``/query`` or ``/query_range`` ``data`` block into flat rows."""
    kind = data.get("resultType")
    result = data.get("result")
    if kind == "vector":
        return [{**s.get("metric", {}), TIME_COLUMN: iso(s["value"][0]), VALUE_COLUMN: number(s["value"][1])}
                for s in result or []]
    if kind == "matrix":
        return [{**s.get("metric", {}), TIME_COLUMN: iso(t), VALUE_COLUMN: number(v)}
                for s in result or [] for t, v in s.get("values", [])]
    if kind == "scalar":
        return [{TIME_COLUMN: iso(result[0]), VALUE_COLUMN: number(result[1])}]
    if kind == "string":
        return [{TIME_COLUMN: iso(result[0]), VALUE_COLUMN: result[1]}]
    raise ValueError(f"unknown MetricsQL result type: {kind!r}")


def _columns(rows: list[dict[str, Any]]) -> list[str]:
    seen: dict[str, None] = {}
    for r in rows:
        for k in r:
            seen.setdefault(k, None)
    tail = [c for c in (TIME_COLUMN, VALUE_COLUMN) if c in seen]
    return sorted(c for c in seen if c not in tail) + tail


class VictoriaMetricsConnector:
    """Read-only VictoriaMetrics driver over the Prometheus-compatible query API."""

    database_type = "victoriametrics"
    #: This dialect's read guard, for db-core's ``enforce_read_only_native`` (the app and the SDK
    #: governance check query text with it before it reaches the connection).
    read_only_guard = staticmethod(_read_only_guard)
    authoring_guidance = AUTHORING_GUIDANCE
    _product = "VictoriaMetrics"

    def __init__(self, config: dict[str, Any] | None = None, client: Any = None) -> None:
        self.config = dict(config or {})
        self._url = str(self.config.get("url") or "http://localhost:8428").rstrip("/")
        tenant = self.config.get("tenant")
        if tenant is not None and tenant != "":
            if not _TENANT.match(str(tenant)):
                raise ValueError(f"Invalid tenant {tenant!r}: use <accountID> or <accountID>:<projectID>")
            self._prefix = f"/select/{tenant}/prometheus"
        else:
            self._prefix = ""
        self._lookback = str(self.config.get("lookback") or "1h")
        self._timeout = float(self.config.get("timeout") or 30)
        self._client = client
        self._owns_client = client is None

    # --- lifecycle -----------------------------------------------------------
    async def connect(self) -> None:
        """Open the HTTP client (no request is sent)."""
        if self._client is not None:
            return
        import httpx

        auth = None
        headers: dict[str, str] = {}
        if self.config.get("bearer_token"):
            headers["Authorization"] = f"Bearer {self.config['bearer_token']}"
        elif self.config.get("username"):
            auth = httpx.BasicAuth(self.config["username"], self.config.get("password") or "")
        self._client = httpx.AsyncClient(base_url=self._url, auth=auth, headers=headers, timeout=self._timeout,
                                         verify=bool(self.config.get("verify_tls", True)))
        self._owns_client = True

    async def disconnect(self) -> None:
        """Close the HTTP client this connector opened."""
        if self._client is not None and self._owns_client:
            await self._client.aclose()
        self._client = None

    async def test_connection(self) -> bool:
        """True when the server answers a build-info request."""
        try:
            await self.get_version()
            return True
        except Exception as e:  # noqa: BLE001 - a failed probe is the answer
            logger.warning("[%s] test_connection failed: %s", self.database_type, e, exc_info=True)
            return False

    async def _get(self, endpoint: str, params: dict[str, Any] | list[tuple[str, Any]] | None = None,
                   label: str | None = None) -> Any:
        await self.connect()
        path = self._prefix + endpoint_path(endpoint, label)
        resp = await self._client.get(path, params=params)
        try:
            body = resp.json()
        except ValueError as e:
            raise ValueError(f"{self._product} returned HTTP {resp.status_code} without JSON: {resp.text[:200]}") from e
        if resp.status_code >= 400 or body.get("status") != "success":
            raise ValueError(f"{self._product} error ({resp.status_code}): {body.get('errorType', '')} {body.get('error', '')}".strip())
        return body.get("data")

    async def _instant(self, expr: str, at: str | None = None) -> dict[str, Any]:
        params = {"query": check_promql(expr)}
        if at is not None:
            params["time"] = at
        return await self._get("query", params)

    async def _scalar(self, expr: str) -> float | None:
        rows = flatten(await self._instant(expr))
        return rows[0][VALUE_COLUMN] if rows else None

    def _since(self) -> str:
        return str(int(time.time() - _duration_seconds(self._lookback)))

    # --- catalog -------------------------------------------------------------
    async def get_version(self) -> str:
        """Server product and version (the build-info ``version`` VictoriaMetrics reports)."""
        data = await self._get("buildinfo")
        return f"{self._product} {data.get('version', '')}".strip()

    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Metric names as ``{name, schema, fully_qualified, type, metric_type}``."""
        names = await self._get("label_values", {"start": self._since()}, label="__name__")
        kinds: dict[str, str] = {}
        try:
            meta = await self._get("metadata") or {}
            kinds = {k: (v[0].get("type") if v else "") for k, v in meta.items()}
        except Exception as e:  # noqa: BLE001 - metric types are a nicety; names still list
            logger.warning("[%s] metadata lookup failed: %s", self.database_type, e, exc_info=True)
        return [{"name": n, "schema": None, "fully_qualified": n, "type": "METRIC", "metric_type": kinds.get(n) or None}
                for n in sorted(names or [])]

    async def _series(self, metric: str) -> list[dict[str, str]]:
        params = [("match[]", check_metric_name(metric)), ("start", self._since())]
        return await self._get("series", params) or []

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """The metric's label names (string columns) plus ``timestamp`` and ``value``."""
        series = await self._series(table)
        if not series:
            raise ValueError(f"No series for metric {table!r} in the last {self._lookback}")
        labels = sorted({k for s in series for k in s if k != "__name__"})
        cols = [ColumnInfo(name=k, data_type="string", native_type="label",
                           nullable=any(k not in s for s in series)) for k in labels]
        cols.append(ColumnInfo(name=TIME_COLUMN, data_type="datetime", native_type="timestamp", nullable=False))
        cols.append(ColumnInfo(name=VALUE_COLUMN, data_type="float", native_type="sample value", nullable=False))
        return SchemaResponse(name=table, database_type=self.database_type, columns=cols, row_count=len(series),
                              table_type="METRIC")

    async def introspect_scope(self) -> dict:
        """One database (the server) holding every metric as an object."""
        tables = await self.list_tables()
        return {"databases": [{"name": "default", "schema_count": 1, "table_count": len(tables)}],
                "objects": [{"database": "default", "schema": None, "name": t["name"], "object_type": "metric",
                             "is_writable_target": False, "is_federation_route": False} for t in tables]}

    # --- reads ---------------------------------------------------------------
    def _response(self, rows: list[dict[str, Any]], query: str, start: float, max_rows: int) -> QueryResponse:
        shown = rows[:max_rows]
        return QueryResponse(columns=_columns(shown), rows=shown, row_count=len(shown),
                             execution_time_ms=int((time.perf_counter() - start) * 1000),
                             database_type=self.database_type, query=query, query_type="metricsql",
                             truncated=len(rows) > max_rows, total_row_count=len(rows))

    async def execute(self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None,
                      **_: Any) -> QueryResponse:
        """Run one MetricsQL instant or range query (see :func:`check_request`)."""
        req = check_request(query)
        start = time.perf_counter()
        params: dict[str, Any] = {"query": req["query"]}
        if timeout_seconds:
            params["timeout"] = f"{int(timeout_seconds)}s"
        if req["kind"] == "instant":
            if "time" in req:
                params["time"] = req["time"]
            data = await self._get("query", params)
        elif req["kind"] == "range":
            params.update(start=req["start"], end=req["end"], step=req["step"])
            data = await self._get("query_range", params)
        else:
            raise ValueError(f"unknown query kind: {req['kind']!r}")
        return self._response(flatten(data), req["query"], start, max_rows)

    execute_query = execute

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        """A few current series of the metric."""
        return await self.read_rows(table, limit)

    async def read_rows(self, table: str, limit: int, offset: int = 0, order_by: str | None = None,
                        order_dir: str = "asc") -> QueryResponse:
        """The metric's instant vector in a stable (label-set) order, paged."""
        metric = check_metric_name(table)
        start = time.perf_counter()
        rows = flatten(await self._instant(metric))
        key = order_by or "__labels__"
        if key == "__labels__":
            rows.sort(key=lambda r: sorted((k, str(v)) for k, v in r.items() if k not in (TIME_COLUMN, VALUE_COLUMN)),
                      reverse=order_dir.lower() == "desc")
        else:
            rows.sort(key=lambda r: (r.get(key) is None, r.get(key) if r.get(key) is not None else ""),
                      reverse=order_dir.lower() == "desc")
        page = rows[offset:offset + limit]
        return QueryResponse(columns=_columns(page), rows=page, row_count=len(page),
                             execution_time_ms=int((time.perf_counter() - start) * 1000),
                             database_type=self.database_type, query=metric, query_type="metricsql",
                             truncated=offset + limit < len(rows), total_row_count=len(rows))

    async def count_rows(self, table: str, schema: str | None = None) -> int:
        """Number of current series of the metric."""
        v = await self._scalar(f"count({check_metric_name(table)})")
        return int(v or 0)

    async def analyze_column(self, table: str, column: str, where_clause: str | None = None, top_n: int = 10,
                             schema: str | None = None) -> dict[str, Any]:
        """Profile one label (value distribution over series) or ``value`` (sample statistics).

        ``table`` is the metric name. ``where_clause`` is a label-matcher list such
        as ``label="x", other=~"y.*"``. ``schema`` is accepted and ignored.
        """
        if top_n < 1 or top_n > 100:
            raise ValueError(f"top_n must be in [1, 100]; got {top_n}")
        metric = check_metric_name(table)
        sel = f"{metric}{{{check_matchers(where_clause)}}}" if where_clause else metric
        series = int(await self._scalar(f"count({sel})") or 0)
        if column in (VALUE_COLUMN, "__value__"):
            env = new_envelope(series, "value")
            env["inferred_type"] = "numeric"
            env["window"] = "instant"
            if not series:
                env["top_values_skipped_reason"] = "no series"
                return env
            env["non_null_count"] = series
            for key, fn in (("min", "min"), ("max", "max"), ("mean", "avg"), ("stddev", "stddev")):
                env[key] = await self._scalar(f"{fn}({sel})")
            distinct = await self._scalar(f'count(count_values("v", {sel}))')
            env["distinct_count"] = int(distinct or 0)
            env["cardinality_ratio"] = env["distinct_count"] / series
            top = flatten(await self._instant(f'topk({top_n}, count_values("v", {sel}))'))
            env["top_values"] = sorted(({"value": number(r.get("v")), "count": int(r[VALUE_COLUMN] or 0)} for r in top),
                                       key=lambda p: -p["count"])
            return env
        label = check_label_name(column)
        env = new_envelope(series, "label")
        env["inferred_type"] = "string"
        env["window"] = "instant"
        rows = flatten(await self._instant(f"count by ({label}) ({sel})"))
        return apply_counts(env, [(r.get(label), int(r[VALUE_COLUMN] or 0)) for r in rows], top_n)


_UNITS = {"ms": 0.001, "s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800, "y": 31536000}


def _duration_seconds(text: str) -> float:
    """``1h30m`` → 5400.0; a bare number is seconds."""
    if re.fullmatch(r"\d+(\.\d+)?", text):
        return float(text)
    parts = re.findall(r"(\d+)(ms|s|m|h|d|w|y)", text)
    if not parts or "".join(a + b for a, b in parts) != text:
        raise ValueError(f"invalid duration: {text!r}")
    return sum(int(a) * _UNITS[b] for a, b in parts)


__all__ = ["VictoriaMetricsConnector", "PromQLRefused", "flatten", "iso", "number"]
