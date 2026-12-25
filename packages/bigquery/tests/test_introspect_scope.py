"""``introspect_scope()`` returns BigQuery dataset list for the setup wizard.

Every per-DB driver returns the per-DB scope as ``{"databases": [...]}``.
The default ``introspect_scope`` raises ``NotImplementedError``; this
driver implements the BigQuery override.

The tests stub the BigQuery ``Client`` so we exercise the result-
shaping logic and the dataset filter without touching GCP.

Test matrix:
- Shape: result is ``{"databases": [...]}``; each entry has
  ``name`` / ``schema_count`` / ``table_count``; ``schema_count``
  is always 1 (BQ datasets have no sub-schemas).
- ``_*`` dataset filter: ``_cloudaudit``, ``_session``, anything
  starting with ``_`` is excluded.
- Hidden flag: datasets reporting ``hidden=True`` are excluded.
- Table counts: per-dataset count comes from ``list_tables`` on the
  dataset reference.
- Empty result: zero non-internal datasets returns
  ``{"databases": []}``, not an error.
- ``connect()`` is invoked when the client is ``None`` (lazy
  bootstrap).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any

import pytest

from datalic_bigquery.connector import BigQueryConnector, _is_internal_dataset


def run(coro):
    return asyncio.run(coro)


# ─── Stub BigQuery client / dataset / table refs ──────────────────────


@dataclass
class StubDatasetRef:
    """Stand-in for ``DatasetReference``. The connector uses this only
    as an opaque key into ``StubClient.tables_by_ref``."""
    dataset_id: str


@dataclass
class StubDatasetListItem:
    """Stand-in for ``DatasetListItem`` — the type ``list_datasets``
    yields. Has ``dataset_id`` (short name), a ``reference`` for
    ``list_tables(ds.reference)``, and an optional ``hidden`` flag."""
    dataset_id: str
    hidden: bool = False
    reference: StubDatasetRef = field(init=False)

    def __post_init__(self) -> None:
        self.reference = StubDatasetRef(self.dataset_id)


@dataclass
class StubTableRef:
    """Opaque key ``get_table`` receives — the tuple identifies a table
    within its dataset so the stub can return a matching ``StubTable``."""
    dataset_id: str
    index: int


@dataclass
class StubTableListItem:
    """Stand-in for the ``TableListItem`` that ``list_tables`` yields.
    Carries the ``reference`` ``get_table`` needs and the ``table_id``
    that lands in the object taxonomy."""
    dataset_id: str
    index: int
    reference: StubTableRef = field(init=False)

    def __post_init__(self) -> None:
        self.reference = StubTableRef(self.dataset_id, self.index)

    @property
    def table_id(self) -> str:
        return f"{self.dataset_id}_t{self.index}"


@dataclass
class StubTable:
    """Stand-in for a fully-fetched ``Table`` (what ``get_table``
    returns): the object taxonomy reads ``table_type`` and ``num_rows``."""
    table_type: str = "TABLE"
    num_rows: int = 0


class StubBQClient:
    """In-memory BigQuery client.

    ``datasets``: scripted list of ``StubDatasetListItem`` returned
    from ``list_datasets``.
    ``tables_by_dataset``: dataset name → list of placeholder table
    objects. Only the *count* of that list is significant to these
    tests, so ``list_tables`` wraps it into that many real
    ``StubTableListItem`` entries (each with a reference/table_id) and
    ``get_table`` returns a default ``StubTable`` — enough to drive the
    object-taxonomy pass without every test spelling out table shapes.
    Per-dataset ``table_type`` / ``num_rows`` overrides are supplied via
    ``tables_meta`` for the tests that assert taxonomy content.
    """

    def __init__(
        self,
        datasets: list[StubDatasetListItem],
        tables_by_dataset: dict[str, list[Any]] | None = None,
        tables_meta: dict[str, list[StubTable]] | None = None,
    ) -> None:
        self._datasets = datasets
        self._tables_by_dataset = tables_by_dataset or {}
        self._tables_meta = tables_meta or {}
        self.list_datasets_calls: list[dict[str, Any]] = []
        self.list_tables_calls: list[str] = []
        self.get_table_calls: list[StubTableRef] = []

    def list_datasets(self, project: str | None = None) -> list[StubDatasetListItem]:
        self.list_datasets_calls.append({"project": project})
        return list(self._datasets)

    def list_tables(self, dataset_ref: StubDatasetRef) -> list[StubTableListItem]:
        self.list_tables_calls.append(dataset_ref.dataset_id)
        raw = self._tables_by_dataset.get(dataset_ref.dataset_id, [])
        return [
            StubTableListItem(dataset_ref.dataset_id, i) for i in range(len(raw))
        ]

    def get_table(self, ref: StubTableRef) -> StubTable:
        self.get_table_calls.append(ref)
        meta = self._tables_meta.get(ref.dataset_id)
        if meta and ref.index < len(meta):
            return meta[ref.index]
        return StubTable()


def _make_connector(
    datasets: list[StubDatasetListItem],
    tables_by_dataset: dict[str, list[Any]] | None = None,
    project: str = "my-project",
    tables_meta: dict[str, list[StubTable]] | None = None,
) -> tuple[BigQueryConnector, StubBQClient]:
    """Build a ``BigQueryConnector`` with a stubbed client. Returns the
    connector and the stub so tests can assert call patterns."""
    stub = StubBQClient(datasets, tables_by_dataset, tables_meta)
    c = BigQueryConnector({"project": project, "dataset": "analytics"})
    c._client = stub  # type: ignore[assignment]
    return c, stub


# ─── Tests ────────────────────────────────────────────────────────────


class TestInternalDatasetHelper:
    """The ``_*`` filter is a pure helper so we can pin the rule
    independently of the connector lifecycle."""

    @pytest.mark.parametrize("name", [
        "_cloudaudit", "_session", "_temp", "_anything",
    ])
    def test_underscore_prefix_is_internal(self, name: str):
        assert _is_internal_dataset(name) is True

    @pytest.mark.parametrize("name", [
        "analytics", "auth", "billing", "events_2025",
        # Underscore-containing-but-not-prefixed is OK:
        "user_events", "raw_data",
    ])
    def test_normal_names_are_not_internal(self, name: str):
        assert _is_internal_dataset(name) is False

    def test_empty_string_is_not_internal(self):
        """Edge: empty string can't start with ``_`` — guard against
        a NoneType-like crash if BigQuery ever returns an empty id."""
        assert _is_internal_dataset("") is False


class TestIntrospectScopeShape:
    """Result must follow the wire shape: ``{"databases":
    [{"name", "schema_count", "table_count"}, ...]}``."""

    def test_returns_dict_with_databases_key(self):
        c, _ = _make_connector(
            datasets=[StubDatasetListItem("analytics")],
            tables_by_dataset={"analytics": [object()] * 12},
        )
        result = run(c.introspect_scope())
        assert isinstance(result, dict)
        assert set(result.keys()) == {"databases", "objects"}

    def test_each_entry_has_name_schema_count_table_count(self):
        c, _ = _make_connector(
            datasets=[
                StubDatasetListItem("analytics"),
                StubDatasetListItem("auth"),
            ],
            tables_by_dataset={
                "analytics": [object()] * 247,
                "auth": [object()] * 18,
            },
        )
        result = run(c.introspect_scope())
        for entry in result["databases"]:
            assert set(entry.keys()) == {"name", "schema_count", "table_count"}
            assert isinstance(entry["name"], str)
            assert isinstance(entry["schema_count"], int)
            assert isinstance(entry["table_count"], int)

    def test_schema_count_is_always_one(self):
        """BQ datasets have no sub-schemas, so ``schema_count`` is 1
        by definition. The field exists for cross-dialect wire-shape
        symmetry with Postgres / SQL Server."""
        c, _ = _make_connector(
            datasets=[
                StubDatasetListItem("analytics"),
                StubDatasetListItem("hr"),
                StubDatasetListItem("billing"),
            ],
            tables_by_dataset={
                "analytics": [object()],
                "hr": [object()],
                "billing": [object()],
            },
        )
        result = run(c.introspect_scope())
        assert all(d["schema_count"] == 1 for d in result["databases"])

    def test_databases_preserves_list_datasets_order(self):
        """No sort applied — the wizard renders in the order BigQuery
        returns datasets so users see what they'd see in the GCP
        console."""
        c, _ = _make_connector(
            datasets=[
                StubDatasetListItem("zeta"),
                StubDatasetListItem("alpha"),
                StubDatasetListItem("mu"),
            ],
            tables_by_dataset={
                "zeta": [object()],
                "alpha": [object()],
                "mu": [object()],
            },
        )
        result = run(c.introspect_scope())
        names = [d["name"] for d in result["databases"]]
        assert names == ["zeta", "alpha", "mu"]


class TestInternalDatasetFilter:
    """Datasets starting with ``_`` are BigQuery-internal (e.g.,
    ``_cloudaudit`` for audit logs, ``_session`` for session-scoped
    temp data) and must never appear in the wizard."""

    @pytest.mark.parametrize("internal_name", [
        "_cloudaudit", "_session", "_anything",
    ])
    def test_each_internal_dataset_is_filtered(self, internal_name: str):
        c, _ = _make_connector(
            datasets=[
                StubDatasetListItem(internal_name),
                StubDatasetListItem("analytics"),
            ],
            tables_by_dataset={
                internal_name: [object()] * 100,
                "analytics": [object()] * 5,
            },
        )
        result = run(c.introspect_scope())
        names = [d["name"] for d in result["databases"]]
        assert internal_name not in names
        assert "analytics" in names

    def test_multiple_internal_datasets_filtered_together(self):
        c, _ = _make_connector(
            datasets=[
                StubDatasetListItem("_cloudaudit"),
                StubDatasetListItem("_session"),
                StubDatasetListItem("analytics"),
                StubDatasetListItem("billing"),
            ],
            tables_by_dataset={
                "_cloudaudit": [object()] * 80,
                "_session": [object()] * 1,
                "analytics": [object()] * 247,
                "billing": [object()] * 12,
            },
        )
        result = run(c.introspect_scope())
        names = [d["name"] for d in result["databases"]]
        assert names == ["analytics", "billing"]


class TestHiddenDatasetFilter:
    """Datasets the BigQuery API marks ``hidden=True`` are
    system-managed and must not surface in the wizard."""

    def test_hidden_dataset_filtered(self):
        c, _ = _make_connector(
            datasets=[
                StubDatasetListItem("analytics"),
                StubDatasetListItem("system_managed", hidden=True),
            ],
            tables_by_dataset={
                "analytics": [object()] * 5,
                "system_managed": [object()] * 100,
            },
        )
        result = run(c.introspect_scope())
        names = [d["name"] for d in result["databases"]]
        assert "system_managed" not in names
        assert "analytics" in names

    def test_hidden_false_keeps_dataset(self):
        c, _ = _make_connector(
            datasets=[StubDatasetListItem("analytics", hidden=False)],
            tables_by_dataset={"analytics": [object()] * 5},
        )
        result = run(c.introspect_scope())
        assert result["databases"][0]["name"] == "analytics"


class TestTableCounts:
    """Per-dataset ``table_count`` comes from ``list_tables`` on the
    dataset reference."""

    def test_table_count_reflects_list_tables(self):
        c, stub = _make_connector(
            datasets=[
                StubDatasetListItem("analytics"),
                StubDatasetListItem("auth"),
            ],
            tables_by_dataset={
                "analytics": [object()] * 247,
                "auth": [object()] * 18,
            },
        )
        result = run(c.introspect_scope())
        by_name = {d["name"]: d for d in result["databases"]}
        assert by_name["analytics"]["table_count"] == 247
        assert by_name["auth"]["table_count"] == 18
        assert "analytics" in stub.list_tables_calls
        assert "auth" in stub.list_tables_calls

    def test_table_count_zero_when_dataset_empty(self):
        c, _ = _make_connector(
            datasets=[StubDatasetListItem("empty_ds")],
            tables_by_dataset={},
        )
        result = run(c.introspect_scope())
        assert result["databases"][0]["table_count"] == 0

    def test_no_list_tables_call_for_filtered_internal(self):
        """Optimisation: skip the per-dataset ``list_tables`` for
        ``_*`` datasets since they're filtered anyway. Avoids
        unnecessary GCP round trips on every introspect."""
        c, stub = _make_connector(
            datasets=[
                StubDatasetListItem("_cloudaudit"),
                StubDatasetListItem("_session"),
                StubDatasetListItem("analytics"),
            ],
            tables_by_dataset={"analytics": [object()] * 5},
        )
        run(c.introspect_scope())
        assert stub.list_tables_calls == ["analytics"]

    def test_no_list_tables_call_for_filtered_hidden(self):
        """Same optimisation for hidden datasets."""
        c, stub = _make_connector(
            datasets=[
                StubDatasetListItem("system", hidden=True),
                StubDatasetListItem("analytics"),
            ],
            tables_by_dataset={"analytics": [object()] * 5},
        )
        run(c.introspect_scope())
        assert stub.list_tables_calls == ["analytics"]


class TestEmptyResult:
    """The credential may legitimately see zero datasets in the
    project (e.g., a brand-new project, or a SA limited to a project
    with only system datasets). The contract returns an empty list,
    not an error."""

    def test_no_datasets_returns_empty_list(self):
        c, _ = _make_connector(datasets=[])
        result = run(c.introspect_scope())
        assert result == {"databases": [], "objects": []}

    def test_only_internal_datasets_returns_empty_list(self):
        c, _ = _make_connector(
            datasets=[
                StubDatasetListItem("_cloudaudit"),
                StubDatasetListItem("_session"),
            ],
            tables_by_dataset={
                "_cloudaudit": [object()] * 80,
                "_session": [object()] * 1,
            },
        )
        result = run(c.introspect_scope())
        assert result == {"databases": [], "objects": []}

    def test_only_hidden_datasets_returns_empty_list(self):
        c, _ = _make_connector(
            datasets=[
                StubDatasetListItem("h1", hidden=True),
                StubDatasetListItem("h2", hidden=True),
            ],
        )
        result = run(c.introspect_scope())
        assert result == {"databases": [], "objects": []}


class TestObjectTaxonomy:
    """The per-DB IntrospectedObject taxonomy rides the same
    single ``list_tables`` pass as the dataset scope. Earlier the objects
    were built in a second loop that re-listed every dataset's tables
    (an extra GCP round trip each) via the deprecated ``Client.dataset``;
    these tests pin that the taxonomy is present, correct, and costs no
    second ``list_tables`` call per dataset.
    """

    def test_objects_classify_by_table_type(self):
        c, _ = _make_connector(
            datasets=[StubDatasetListItem("analytics")],
            tables_by_dataset={"analytics": [object()] * 4},
            tables_meta={
                "analytics": [
                    StubTable("TABLE", 100),
                    StubTable("VIEW", 0),
                    StubTable("EXTERNAL", 0),
                    StubTable("SNAPSHOT", 5),
                ],
            },
        )
        result = run(c.introspect_scope())
        objs = result["objects"]
        assert [o["object_type"] for o in objs] == [
            "table", "view", "external_table", "snapshot",
        ]
        table_obj = objs[0]
        assert table_obj["database"] == "analytics"
        assert table_obj["is_writable_target"] is True
        assert table_obj["is_federation_route"] is False
        assert table_obj["row_count"] == 100
        # EXTERNAL is a federation route and not a writable target.
        assert objs[2]["is_federation_route"] is True
        assert objs[2]["is_writable_target"] is False

    def test_taxonomy_costs_one_list_tables_per_dataset(self):
        c, stub = _make_connector(
            datasets=[StubDatasetListItem("analytics")],
            tables_by_dataset={"analytics": [object()] * 3},
        )
        run(c.introspect_scope())
        # One list_tables per dataset feeds both table_count and the
        # object taxonomy — no second per-dataset listing.
        assert stub.list_tables_calls == ["analytics"]
        assert len(stub.get_table_calls) == 3


class TestProjectScoping:
    """``list_datasets`` must be called with the connection's project
    so cross-project datasets don't leak into the wizard."""

    def test_list_datasets_called_with_configured_project(self):
        c, stub = _make_connector(
            datasets=[StubDatasetListItem("analytics")],
            tables_by_dataset={"analytics": []},
            project="prod-data-warehouse",
        )
        run(c.introspect_scope())
        assert stub.list_datasets_calls == [{"project": "prod-data-warehouse"}]

    def test_list_datasets_called_with_none_when_project_blank(self):
        """Empty-string project on the config falls back to ``None``
        so the BQ client uses the credential's default project. This
        matches the SDK contract."""
        c, stub = _make_connector(
            datasets=[StubDatasetListItem("analytics")],
            tables_by_dataset={"analytics": []},
            project="",
        )
        run(c.introspect_scope())
        assert stub.list_datasets_calls == [{"project": None}]


class TestLazyConnect:
    """The connector client may be ``None`` when the wizard calls
    ``introspect_scope`` (no prior query). The method must
    auto-connect rather than raising — the wizard expects a usable
    answer immediately after credential test."""

    def test_calls_connect_when_client_is_none(self):
        c = BigQueryConnector({"project": "p", "dataset": "d"})
        assert c._client is None
        connect_calls: list[bool] = []

        async def fake_connect() -> None:
            connect_calls.append(True)
            c._client = StubBQClient(  # type: ignore[assignment]
                datasets=[StubDatasetListItem("analytics")],
                tables_by_dataset={"analytics": [object()] * 5},
            )

        c.connect = fake_connect  # type: ignore[method-assign]
        result = run(c.introspect_scope())
        assert connect_calls == [True]
        assert result["databases"][0]["name"] == "analytics"


class TestProtocolSurface:
    """The method must be exposed on the connector class and return
    the documented dict shape."""

    def test_method_exists_on_connector(self):
        assert hasattr(BigQueryConnector, "introspect_scope")
        assert callable(BigQueryConnector.introspect_scope)

    def test_helper_exposed_at_module_level(self):
        """``_is_internal_dataset`` is the rule — keeping it at module
        level lets future code (e.g., the table-list extension in
        BQ-3) reuse the same set without importing connector
        internals."""
        from datalic_bigquery import connector as mod
        assert hasattr(mod, "_is_internal_dataset")
        assert callable(mod._is_internal_dataset)
