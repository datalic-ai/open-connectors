"""Read-only guard for VictoriaMetrics HTTP API requests.

MetricsQL (a PromQL superset) has no write statements, so the danger is not
the query language but the HTTP surface around it: ``/api/v1/admin/tsdb/delete_series``,
``/api/v1/import*``, ``/api/v1/write``, ``/snapshot/*``, ``/internal/force_merge``,
``/internal/resetRollupResultCache`` and ``/-/reload`` all live on the same port. The guard therefore does two things:

1. **Fixed endpoint allowlist.** The connector, never the caller, picks the
   API path, and only from :data:`ALLOWED_ENDPOINTS`. A request dict with any
   key outside :data:`REQUEST_KEYS` (``path``, ``endpoint``, ``method``, ...)
   is refused, so caller input cannot steer the connector to another path.
2. **Expression lexing.** The MetricsQL text must be non-empty, under a length
   cap, made only of PromQL characters, with balanced brackets and closed
   string literals. Anything the lexer does not recognise is refused — fail
   closed.
"""
from __future__ import annotations

import logging
import re
from typing import Any

logger = logging.getLogger(__name__)

#: Longest expression accepted.
MAX_QUERY_CHARS = 8000

#: The only API paths the connector ever calls. All are GET reads.
ALLOWED_ENDPOINTS: dict[str, str] = {
    "query": "/api/v1/query",
    "query_range": "/api/v1/query_range",
    "series": "/api/v1/series",
    "labels": "/api/v1/labels",
    "label_values": "/api/v1/label/{name}/values",
    "metadata": "/api/v1/metadata",
    "buildinfo": "/api/v1/status/buildinfo",
}

#: Keys a request dict may carry.
REQUEST_KEYS = frozenset({"query", "time", "start", "end", "step"})

_LABEL_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
_METRIC_NAME = re.compile(r"^[A-Za-z_:][A-Za-z0-9_:]{0,199}$")
_TIME = re.compile(
    r"^(?:\d{1,12}(?:\.\d{1,9})?"
    r"|\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2}))$"
)
_STEP = re.compile(r"^(?:\d{1,9}(?:\.\d{1,6})?|(?:\d{1,6}(?:ms|s|m|h|d|w|y))+)$")
# Characters MetricsQL uses outside string literals.
_CODE_CHARS = re.compile(r"^[A-Za-z0-9_:.\s+\-*/%^=!~<>,(){}\[\]@]*$")
_PAIRS = {")": "(", "]": "[", "}": "{"}
_MATCHER = re.compile(
    r'\s*([A-Za-z_][A-Za-z0-9_]*)\s*(=~|!~|!=|=)\s*"((?:[^"\\\n]|\\.)*)"\s*'
)


class PromQLRefused(ValueError):
    """The request is not a provably read-only MetricsQL query."""


def endpoint_path(name: str, label: str | None = None) -> str:
    """The API path for an allowlisted endpoint name; anything else raises."""
    if name not in ALLOWED_ENDPOINTS:
        raise PromQLRefused(f"unknown endpoint: {name!r}")
    if name == "label_values":
        if not label or not _LABEL_NAME.match(label) and label != "__name__":
            raise PromQLRefused(f"invalid label name: {label!r}")
        return ALLOWED_ENDPOINTS[name].format(name=label)
    return ALLOWED_ENDPOINTS[name]


def check_metric_name(name: str) -> str:
    """Return ``name`` when it is a valid metric name, else raise."""
    if not isinstance(name, str) or not _METRIC_NAME.match(name):
        raise PromQLRefused(f"invalid metric name: {name!r}")
    return name


def check_label_name(name: str) -> str:
    """Return ``name`` when it is a valid label name, else raise."""
    if not isinstance(name, str) or not _LABEL_NAME.match(name):
        raise PromQLRefused(f"invalid label name: {name!r}")
    return name


def check_matchers(text: str) -> str:
    """Validate a comma-separated label-matcher list (``a="x", b=~"y.*"``)."""
    if not isinstance(text, str) or not text.strip():
        raise PromQLRefused("empty label matcher list")
    pos = 0
    while True:
        m = _MATCHER.match(text, pos)
        if not m:
            raise PromQLRefused(f"not a label matcher list: {text!r}")
        pos = m.end()
        if pos == len(text):
            return text.strip()
        if text[pos] != ",":
            raise PromQLRefused(f"not a label matcher list: {text!r}")
        pos += 1


def check_promql(expr: Any) -> str:
    """Return the stripped expression, or raise :class:`PromQLRefused`."""
    if not isinstance(expr, str):
        raise PromQLRefused("the query must be a string")
    text = expr.strip()
    if not text:
        raise PromQLRefused("empty query")
    if len(text) > MAX_QUERY_CHARS:
        raise PromQLRefused(f"query longer than {MAX_QUERY_CHARS} characters")
    stack: list[str] = []
    code: list[str] = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch in "\"'`":
            j = i + 1
            while j < n and text[j] != ch:
                if text[j] == "\\" and ch != "`":
                    j += 1
                elif text[j] in "\n\r" and ch != "`":
                    break
                j += 1
            if j >= n or text[j] != ch:
                raise PromQLRefused("unterminated string literal")
            body = text[i + 1:j]
            if any(ord(c) < 32 and c not in "\t" for c in body):
                raise PromQLRefused("control character in a string literal")
            code.append(" ")
            i = j + 1
            continue
        if ch == "#":  # MetricsQL line comment
            while i < n and text[i] != "\n":
                i += 1
            continue
        if ord(ch) < 32 and ch not in "\t\n\r":
            raise PromQLRefused("control character in the query")
        if ch in "([{":
            stack.append(ch)
        elif ch in ")]}":
            if not stack or stack.pop() != _PAIRS[ch]:
                raise PromQLRefused("unbalanced brackets")
        code.append(ch)
        i += 1
    if stack:
        raise PromQLRefused("unbalanced brackets")
    rest = "".join(code)
    if not rest.strip():
        raise PromQLRefused("the query has no expression")
    if not _CODE_CHARS.match(rest):
        bad = sorted({c for c in rest if not _CODE_CHARS.match(c)})
        raise PromQLRefused(f"characters MetricsQL does not use: {''.join(bad)!r}")
    return text


def check_request(query: Any) -> dict[str, Any]:
    """Normalise a caller request to ``{kind, query, ...}`` or raise.

    A string is an instant query at the server's "now". A dict carries
    ``query`` plus either an optional ``time`` (instant) or all of
    ``start``/``end``/``step`` (range). Unknown keys are refused.
    """
    if isinstance(query, str):
        return {"kind": "instant", "query": check_promql(query)}
    if not isinstance(query, dict):
        raise PromQLRefused("pass a PromQL string or a {query, ...} object")
    extra = set(query) - REQUEST_KEYS
    if extra:
        raise PromQLRefused(f"unsupported request keys: {sorted(map(str, extra))}")
    expr = check_promql(query.get("query"))
    ranged = [k for k in ("start", "end", "step") if k in query]
    if ranged:
        if len(ranged) != 3:
            raise PromQLRefused("a range query needs start, end and step")
        if "time" in query:
            raise PromQLRefused("pass time (instant) or start/end/step (range), not both")
        for k in ("start", "end"):
            _check_time(query[k], k)
        step = str(query["step"])
        if not _STEP.match(step):
            raise PromQLRefused(f"invalid step: {step!r}")
        return {"kind": "range", "query": expr, "start": str(query["start"]),
                "end": str(query["end"]), "step": step}
    out: dict[str, Any] = {"kind": "instant", "query": expr}
    if "time" in query:
        out["time"] = _check_time(query["time"], "time")
    return out


def _check_time(value: Any, what: str) -> str:
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise PromQLRefused(f"invalid {what}: {value!r}")
    text = str(value)
    if not _TIME.match(text):
        raise PromQLRefused(f"invalid {what}: {value!r} (unix seconds or RFC 3339)")
    return text


__all__ = [
    "ALLOWED_ENDPOINTS", "MAX_QUERY_CHARS", "PromQLRefused", "REQUEST_KEYS", "check_label_name",
    "check_matchers", "check_metric_name", "check_promql", "check_request", "endpoint_path",
]
