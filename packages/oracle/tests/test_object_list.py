"""Oracle object catalog: SupportsObjectList taxonomy + dictionary SQL.

No live database — a fake ``_execute_stats_query`` records the composed SQL and
returns canned ``list[dict]`` rows (keyed by oracledb's upper-case column
names) so we can pin Oracle's own object taxonomy and the ALL_*/DBA_* data
dictionary queries without a server. Unknown categories must raise.
"""

import asyncio

import pytest

from datalic_db_core import SupportsObjectList
from datalic_oracle.connector import OracleConnector


# Canned rows keyed by the upper-case column alias each query projects (the
# mixin aliases every projected column to NAME / TBL, matching oracledb's
# upper-cased cursor keys).
_CANNED: dict[str, list[dict]] = {
    "all_users": [{"NAME": "APP"}, {"NAME": "REPORTING"}],
    "all_tables": [{"NAME": "ORDERS"}, {"NAME": "CUSTOMERS"}],
    "all_views": [{"NAME": "V_ACTIVE"}],
    "all_mviews": [{"NAME": "MV_SALES"}],
    "all_objects": [{"NAME": "PKG_BILLING"}],
    "all_triggers": [{"NAME": "TRG_AUDIT"}],
    "all_sequences": [{"NAME": "ORDER_SEQ"}],
    "all_synonyms": [{"NAME": "SYN_ORDERS"}],
    "all_indexes": [{"NAME": "IDX_ORDERS_DT", "TBL": "ORDERS"}],
    "all_types": [{"NAME": "ADDRESS_T"}],
    "all_db_links": [{"NAME": "REMOTE.WORLD"}],
    "dba_roles": [{"NAME": "DBA"}, {"NAME": "RESOURCE"}],
}


def _connector(*, schema="APP", canned=None, fail_dba_roles=False) -> OracleConnector:
    c = OracleConnector.__new__(OracleConnector)
    c.config = {}
    c._schema = schema
    c._pool = object()  # truthy so _run() doesn't try to connect()
    c.calls = []
    canned = canned if canned is not None else _CANNED

    async def fake_exec(query, params=None):
        c.calls.append(query)
        if fail_dba_roles and "dba_roles" in query:
            raise RuntimeError("ORA-00942: table or view does not exist")
        for key, rows in canned.items():
            if key in query:
                return list(rows)
        return []

    c._execute_stats_query = fake_exec  # type: ignore[assignment]
    return c


_EXPECTED_KEYS = [
    "schemas", "tables", "views", "matviews", "packages", "procedures",
    "functions", "triggers", "sequences", "synonyms", "indexes", "types",
    "db_links", "roles",
]


def test_connector_satisfies_protocol():
    assert isinstance(_connector(), SupportsObjectList)


def test_category_keys_exact_ordered_list():
    c = _connector()
    cats = asyncio.run(c.list_object_categories())
    assert [cat.key for cat in cats] == _EXPECTED_KEYS


def test_category_metadata_has_children_and_native_terms():
    c = _connector()
    cats = {cat.key: cat for cat in asyncio.run(c.list_object_categories())}
    # Browsable parents per the spec.
    for key in ("schemas", "tables", "views", "matviews"):
        assert cats[key].has_children is True
    # Leaf categories.
    for key in ("packages", "sequences", "indexes", "roles", "db_links"):
        assert cats[key].has_children is False
    assert cats["matviews"].native_term == "MATERIALIZED VIEW"
    assert cats["packages"].native_term == "PACKAGE"
    assert cats["db_links"].native_term == "DATABASE LINK"


def test_unknown_category_raises():
    c = _connector()
    with pytest.raises(ValueError, match="unknown object category: bogus"):
        asyncio.run(c.list_objects("bogus"))


def test_tables_query_scopes_owner():
    c = _connector()
    objs = asyncio.run(c.list_objects("tables"))
    assert c.calls[-1] == (
        "SELECT table_name AS NAME FROM all_tables "
        "WHERE owner = 'APP' ORDER BY table_name"
    )
    assert [o.name for o in objs] == ["ORDERS", "CUSTOMERS"]
    assert objs[0].category == "tables"
    assert objs[0].namespace == "APP"
    assert objs[0].native_type == "TABLE"


def test_matviews_query_uses_all_mviews():
    c = _connector()
    objs = asyncio.run(c.list_objects("matviews"))
    assert "FROM all_mviews" in c.calls[-1]
    assert "WHERE owner = 'APP'" in c.calls[-1]
    assert objs[0].native_type == "MATERIALIZED VIEW"


def test_packages_query_filters_object_type():
    c = _connector()
    objs = asyncio.run(c.list_objects("packages"))
    assert "FROM all_objects" in c.calls[-1]
    assert "object_type = 'PACKAGE'" in c.calls[-1]
    assert objs[0].native_type == "PACKAGE"


def test_procedures_and_functions_filter_object_type():
    c = _connector()
    asyncio.run(c.list_objects("procedures"))
    assert "object_type = 'PROCEDURE'" in c.calls[-1]
    asyncio.run(c.list_objects("functions"))
    assert "object_type = 'FUNCTION'" in c.calls[-1]


def test_sequences_query_uses_sequence_owner():
    c = _connector()
    objs = asyncio.run(c.list_objects("sequences"))
    assert "FROM all_sequences" in c.calls[-1]
    assert "sequence_owner = 'APP'" in c.calls[-1]
    assert objs[0].name == "ORDER_SEQ"


def test_indexes_carry_table_meta():
    c = _connector()
    objs = asyncio.run(c.list_objects("indexes"))
    assert "FROM all_indexes" in c.calls[-1]
    assert objs[0].meta == {"table": "ORDERS"}


def test_db_links_query_is_instance_wide():
    c = _connector()
    objs = asyncio.run(c.list_objects("db_links"))
    assert c.calls[-1] == "SELECT db_link AS NAME FROM all_db_links ORDER BY db_link"
    assert objs[0].category == "db_links"
    assert objs[0].native_type == "DATABASE LINK"


def test_schemas_skip_oracle_maintained():
    c = _connector()
    objs = asyncio.run(c.list_objects("schemas"))
    assert "oracle_maintained = 'N'" in c.calls[-1]
    assert [o.name for o in objs] == ["APP", "REPORTING"]


def test_namespace_override_is_uppercased():
    c = _connector()
    asyncio.run(c.list_objects("tables", namespace="reporting"))
    assert "WHERE owner = 'REPORTING'" in c.calls[-1]


def test_roles_falls_back_to_user_role_privs_when_dba_roles_denied():
    c = _connector(fail_dba_roles=True, canned={
        "user_role_privs": [{"NAME": "CONNECT"}],
    })
    objs = asyncio.run(c.list_objects("roles"))
    # First attempt hits dba_roles (and is denied), then falls back.
    assert any("dba_roles" in q for q in c.calls)
    assert "user_role_privs" in c.calls[-1]
    assert [o.name for o in objs] == ["CONNECT"]
