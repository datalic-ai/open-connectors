"""Tests for feature capability declarations."""

import pytest

from datalic_db_core.capabilities import FeatureCapability, capabilities_for
from datalic_db_core.registry import ConnectorRegistry


class TestFeatureCapability:
    def test_defaults(self):
        cap = FeatureCapability()
        assert cap.explain is False
        assert cap.database_stats is True  # Most DBs support this
        assert cap.sample is True
        assert cap.write is False  # Safety default
        assert cap.paging is False  # Conservative: no Next button until declared

    def test_paging_opt_in(self):
        # A paging-capable connection drives the grid's "Next"; the default
        # stays off so a driver that can't page never offers a Next that errors.
        assert FeatureCapability(paging=True).paging is True

    def test_postgresql_like(self):
        cap = FeatureCapability(
            explain=True, explain_analyze=True, indexes=True,
            table_stats=True, ddl=True, slow_queries=True,
            running_queries=True, streaming=True,
        )
        assert cap.explain is True
        assert cap.slow_queries is True
        assert cap.write is False  # Still safe by default

    def test_redis_like(self):
        cap = FeatureCapability(
            sample=False, data_structures=True,
        )
        assert cap.data_structures is True
        assert cap.explain is False
        assert cap.sample is False

    def test_frozen(self):
        cap = FeatureCapability()
        with pytest.raises(AttributeError):
            cap.explain = True  # type: ignore


class TestCapabilitiesFor:
    """capabilities_for resolves the connector's declared capabilities.

    The UI gates features on this, so an unknown or capability-less driver
    must resolve to the conservative defaults — never raise or over-claim.
    """

    def test_unknown_database_type_returns_defaults(self):
        caps = capabilities_for("no_such_db_xyz")
        assert isinstance(caps, FeatureCapability)
        assert caps.explain is False
        assert caps.ddl is False
        assert caps.write is False

    def test_connector_without_capabilities_returns_defaults(self, monkeypatch):
        class _BareConnector:
            database_type = "bare_db"

        monkeypatch.setattr(
            ConnectorRegistry, "get", classmethod(lambda cls, t: _BareConnector)
        )
        assert capabilities_for("bare_db") == FeatureCapability()

    def test_postgresql_declares_its_capabilities(self):
        pytest.importorskip("datalic_postgresql")
        caps = capabilities_for("postgresql")
        assert caps.explain is True
        assert caps.ddl is True
        assert caps.constraints is True

    def test_a_class_level_capabilities_wins(self, monkeypatch):
        mine = FeatureCapability(explain=True)

        class _Declaring:
            database_type = "declaring_db"
            CAPABILITIES = mine

        monkeypatch.setattr(
            ConnectorRegistry, "get", classmethod(lambda cls, t: _Declaring)
        )
        assert capabilities_for("declaring_db") is mine

    @pytest.mark.parametrize("key,family_module,attr", [
        ("synapse", "datalic_sqlserver.capabilities", "SYNAPSE_CAPABILITIES"),
        ("fabric", "datalic_sqlserver.capabilities", "FABRIC_CAPABILITIES"),
        ("motherduck", "datalic_duckdb.capabilities", "MOTHERDUCK_CAPABILITIES"),
        ("tidb", "datalic_mysql.capabilities", "TIDB_CAPABILITIES"),
        ("aurora-postgres", "datalic_postgresql.capabilities", "AURORA_POSTGRES_CAPABILITIES"),
    ])
    def test_wrapper_keys_get_their_own_capabilities_not_the_familys(
        self, key, family_module, attr,
    ):
        """A wrapper key served by a family driver read the family's package-wide
        CAPABILITIES. Symptom that motivated this: Fabric (no plan-cache DMVs)
        was offered SQL Server's slow-query panel, which then errored."""
        import importlib

        try:
            module = importlib.import_module(family_module)
        except ImportError:
            pytest.skip(f"{family_module} not installed")
        if ConnectorRegistry.get(key) is None:
            pytest.skip(f"{key} connector not installed")
        assert capabilities_for(key) is getattr(module, attr)

    def test_fabric_does_not_offer_slow_queries(self):
        pytest.importorskip("datalic_sqlserver")
        if ConnectorRegistry.get("fabric") is None:
            pytest.skip("fabric connector not installed")
        assert capabilities_for("fabric").slow_queries is False
        assert capabilities_for("sqlserver").slow_queries is True
