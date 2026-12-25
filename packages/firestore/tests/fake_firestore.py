"""In-memory stand-in for the slice of ``google-cloud-firestore``'s AsyncClient
the connector touches: collection / collection_group references, where with
FieldFilter / And / Or, order_by, select, offset, limit, stream, and
count / sum / avg aggregation queries.

It evaluates the real filter objects the connector builds, so the tests prove
the connector's compilation, not a mocked call sequence.
"""

from __future__ import annotations

import copy
from typing import Any

from google.cloud.firestore_v1.base_aggregation import AggregationResult
from google.cloud.firestore_v1.base_query import And, FieldFilter, Or
from google.cloud.firestore_v1.types import StructuredQuery

_MISSING = object()
_UNARY = StructuredQuery.UnaryFilter.Operator


def _get(doc: dict, path: str) -> Any:
    cur: Any = doc
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return _MISSING
        cur = cur[part]
    return cur


def _match(flt: Any, doc_id: str, data: dict) -> bool:
    if isinstance(flt, And):
        return all(_match(f, doc_id, data) for f in flt.filters)
    if isinstance(flt, Or):
        return any(_match(f, doc_id, data) for f in flt.filters)
    if isinstance(flt, FieldFilter):
        value = doc_id if flt.field_path == "__name__" else _get(data, flt.field_path)
        op = flt.op_string
        if op == _UNARY.IS_NULL:
            return value is None
        if op == _UNARY.IS_NOT_NULL:
            return value is not _MISSING and value is not None
        if value is _MISSING:
            return False
        target = flt.value
        try:
            if op == "==":
                return value == target
            if op == "!=":
                return value != target
            if op == "<":
                return value < target
            if op == "<=":
                return value <= target
            if op == ">":
                return value > target
            if op == ">=":
                return value >= target
            if op == "in":
                return value in target
            if op == "not-in":
                return value not in target
            if op == "array-contains":
                return isinstance(value, list) and target in value
            if op == "array-contains-any":
                return isinstance(value, list) and any(t in value for t in target)
        except TypeError:
            return False
        raise ValueError(f"fake firestore: unknown op {op!r}")
    raise ValueError(f"fake firestore: unknown filter {flt!r}")


class FakeRef:
    def __init__(self, path: str) -> None:
        self.path = path
        self.id = path.rsplit("/", 1)[-1]


class FakeSnap:
    def __init__(self, path: str, data: dict) -> None:
        self.reference = FakeRef(path)
        self.id = self.reference.id
        self._data = data

    def to_dict(self) -> dict:
        return copy.deepcopy(self._data)


class FakeAgg:
    def __init__(self, query: "FakeQuery") -> None:
        self._query = query
        self._specs: list[tuple[str, str | None, str]] = []

    def _add(self, fn: str, field: str | None, alias: str) -> "FakeAgg":
        self._specs.append((fn, field, alias))
        return self

    def count(self, alias: str | None = None) -> "FakeAgg":
        return self._add("count", None, alias or "count")

    def sum(self, field: str, alias: str | None = None) -> "FakeAgg":
        return self._add("sum", field, alias or "sum")

    def avg(self, field: str, alias: str | None = None) -> "FakeAgg":
        return self._add("avg", field, alias or "avg")

    async def get(self, timeout: float | None = None) -> list[list[AggregationResult]]:
        self._query.client.calls.append(("aggregate", tuple(self._specs), self._query._limit))
        docs = self._query._evaluate()
        out = []
        for fn, field, alias in self._specs:
            if fn == "count":
                value: Any = len(docs)
            else:
                nums = [
                    v for _, d in docs
                    if isinstance(v := _get(d, field), (int, float)) and not isinstance(v, bool)
                ]
                if fn == "sum":
                    value = sum(nums)
                else:
                    value = (sum(nums) / len(nums)) if nums else None
            out.append(AggregationResult(alias=alias, value=value))
        return [out]


class FakeQuery:
    def __init__(self, client: "FakeClient", prefix: str, group: bool = False) -> None:
        self.client = client
        self._prefix = prefix
        self._group = group
        self._filters: list[Any] = []
        self._orders: list[tuple[str, str]] = []
        self._select: list[str] | None = None
        self._offset = 0
        self._limit: int | None = None

    def _copy(self) -> "FakeQuery":
        new = copy.copy(self)
        new._filters = list(self._filters)
        new._orders = list(self._orders)
        return new

    def where(self, filter: Any = None) -> "FakeQuery":
        new = self._copy()
        new._filters.append(filter)
        return new

    def order_by(self, field: str, direction: str = "ASCENDING") -> "FakeQuery":
        new = self._copy()
        new._orders.append((field, direction))
        return new

    def select(self, fields: list[str]) -> "FakeQuery":
        new = self._copy()
        new._select = list(fields)
        return new

    def offset(self, n: int) -> "FakeQuery":
        new = self._copy()
        new._offset = n
        return new

    def limit(self, n: int) -> "FakeQuery":
        new = self._copy()
        new._limit = n
        return new

    def _candidates(self) -> list[tuple[str, dict]]:
        out = []
        for path, data in self.client.docs.items():
            parent = path.rsplit("/", 1)[0]
            if self._group:
                if parent.rsplit("/", 1)[-1] == self._prefix:
                    out.append((path, data))
            elif parent == self._prefix:
                out.append((path, data))
        return sorted(out)

    def _evaluate(self) -> list[tuple[str, dict]]:
        docs = [
            (p, d) for p, d in self._candidates()
            if all(_match(f, p.rsplit("/", 1)[-1], d) for f in self._filters)
        ]
        for field, direction in reversed(self._orders):
            if field != "__name__":
                docs = [(p, d) for p, d in docs if _get(d, field) is not _MISSING]
            docs.sort(
                key=lambda pd, f=field: (0, pd[0]) if f == "__name__" else (
                    (0, 0) if _get(pd[1], f) is None else (1, _get(pd[1], f))
                ),
                reverse=direction == "DESCENDING",
            )
        docs = docs[self._offset:]
        if self._limit is not None:
            docs = docs[: self._limit]
        return docs

    async def stream(self, timeout: float | None = None):
        self.client.calls.append(("stream", self._prefix, self._limit, self._offset))
        for path, data in self._evaluate():
            if self._select is not None:
                data = {k: v for k, v in data.items() if any(
                    k == s.split(".")[0] for s in self._select)}
            yield FakeSnap(path, data)

    def count(self, alias: str | None = None) -> FakeAgg:
        return FakeAgg(self).count(alias)

    def sum(self, field: str, alias: str | None = None) -> FakeAgg:
        return FakeAgg(self).sum(field, alias)

    def avg(self, field: str, alias: str | None = None) -> FakeAgg:
        return FakeAgg(self).avg(field, alias)


class FakeCollectionId:
    def __init__(self, cid: str) -> None:
        self.id = cid


class FakeClient:
    """``docs`` maps a full document path (``a/1`` or ``a/1/b/2``) to its data."""

    def __init__(self, docs: dict[str, dict]) -> None:
        self.docs = docs
        self.calls: list[tuple] = []
        self.closed = False

    def collection(self, *path: str) -> FakeQuery:
        return FakeQuery(self, "/".join(path))

    def collection_group(self, cid: str) -> FakeQuery:
        return FakeQuery(self, cid, group=True)

    async def collections(self):
        roots = sorted({p.split("/", 1)[0] for p in self.docs})
        for r in roots:
            yield FakeCollectionId(r)

    def close(self) -> None:
        self.closed = True
