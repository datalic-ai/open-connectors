"""Multi-tenancy: a query against a tenancy-enabled collection without a
tenant is a loud error listing the tenants; with a tenant, the query runs
on the tenant-scoped collection. list_tables exposes tenants in the
TableRef mapping form."""

import asyncio

import pytest

from tests.fake_client import (
    FakeWeaviateClient,
    collection_config,
    make_connector,
    obj,
)


def _run(coro):
    return asyncio.new_event_loop().run_until_complete(coro)


def _fake() -> FakeWeaviateClient:
    fake = FakeWeaviateClient()
    fake.add_collection(
        "TenantDocs",
        config=collection_config(mt_enabled=True),
        tenant_names=["acme", "globex"],
        query_objects=[obj("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", {"title": "x"})],
    )
    fake.add_collection("Articles", config=collection_config())
    return fake


def test_query_without_tenant_errors_loudly_with_tenant_list():
    conn = make_connector(_fake())
    with pytest.raises(ValueError) as exc:
        _run(conn.execute({"op": "fetch", "collection": "TenantDocs"}))
    message = str(exc.value)
    assert "multi-tenancy" in message
    assert "acme" in message and "globex" in message


def test_query_with_tenant_runs_on_tenant_scoped_collection():
    fake = _fake()
    resp = _run(make_connector(fake).execute({
        "op": "fetch", "collection": "TenantDocs", "tenant": "acme",
    }))
    assert fake.last_call("with_tenant")["tenant"] == "acme"
    assert fake.last_call("fetch_objects")["_tenant"] == "acme"
    assert resp.row_count == 1


def test_blank_tenant_rejected():
    conn = make_connector(_fake())
    with pytest.raises(ValueError, match="tenant"):
        _run(conn.execute({
            "op": "fetch", "collection": "TenantDocs", "tenant": "  ",
        }))


def test_non_tenant_collection_needs_no_tenant():
    fake = _fake()
    _run(make_connector(fake).execute({"op": "fetch", "collection": "Articles"}))
    assert fake.last_call("fetch_objects")["_tenant"] is None


def test_list_tables_exposes_tenants_in_mapping_form():
    fake = _fake()
    tables = _run(make_connector(fake).list_tables())
    by_name = {t["name"]: t for t in tables}
    assert by_name["TenantDocs"]["multi_tenancy"] is True
    assert by_name["TenantDocs"]["tenants"] == ["acme", "globex"]
    assert "multi_tenancy" not in by_name["Articles"]
    assert by_name["Articles"] == {
        "name": "Articles", "schema": None, "fully_qualified": "Articles",
    }


def test_multi_tenancy_flag_is_cached_per_collection():
    """The tenancy check costs one config round-trip per collection, not
    one per query."""
    fake = _fake()
    conn = make_connector(fake)
    _run(conn.execute({"op": "fetch", "collection": "Articles"}))
    _run(conn.execute({"op": "fetch", "collection": "Articles"}))
    config_calls = [c for c in fake.calls if c[0] == "config.get"]
    assert len(config_calls) == 1
