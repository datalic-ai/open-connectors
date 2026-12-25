"""Per-dialect object-ref namespace-depth normalization + over-level rejection."""

import pytest

from datalic_db_core import (
    ConnectorRegistry,
    GrantExceedsDialectLevels,
    ObjectRef,
    assert_object_grant_levels,
    assert_schema_grant_supported,
    canonical_ref,
    object_ref_levels,
)
from datalic_db_core.ref_levels import DEFAULT_OBJECT_REF_LEVELS


class _ThreeLevel:
    database_type = "fake3"
    OBJECT_REF_LEVELS = 3


class _TwoLevel:
    database_type = "fake2"
    OBJECT_REF_LEVELS = 2


class _OneLevel:
    database_type = "fake1"
    OBJECT_REF_LEVELS = 1


class _NoDeclaration:
    database_type = "fakedefault"


@pytest.fixture(autouse=True)
def _register_fakes():
    for cls in (_ThreeLevel, _TwoLevel, _OneLevel, _NoDeclaration):
        ConnectorRegistry.register(cls.database_type, cls)
    yield
    # Leave the registry as tests found it; register() only adds, so drop ours.
    for cls in (_ThreeLevel, _TwoLevel, _OneLevel, _NoDeclaration):
        ConnectorRegistry._connectors.pop(cls.database_type, None)


class TestObjectRefLevels:
    def test_reads_declared_level_off_connector(self):
        assert object_ref_levels("fake3") == 3
        assert object_ref_levels("fake2") == 2
        assert object_ref_levels("fake1") == 1

    def test_connector_without_declaration_uses_sql_family_default(self):
        assert object_ref_levels("fakedefault") == DEFAULT_OBJECT_REF_LEVELS == 3

    def test_unknown_dialect_falls_back_to_default(self):
        # A control-plane process may carry db-core without the driver package;
        # it must still answer, with the Postgres-shaped default.
        assert object_ref_levels("not-installed-anywhere") == 3


class TestCanonicalRef:
    def test_three_level_keeps_schema(self):
        ref = canonical_ref(3, database="shop", schema="public", name="customers")
        assert ref == ObjectRef(database="shop", name="customers", schema="public")

    def test_two_level_drops_schema(self):
        ref = canonical_ref(2, database="shop", schema="public", name="customers")
        assert ref == ObjectRef(database="shop", name="customers", schema=None)

    def test_two_level_no_schema_is_stable(self):
        ref = canonical_ref(2, database="shop", schema=None, name="customers")
        assert ref == ObjectRef(database="shop", name="customers", schema=None)

    def test_one_level_drops_database_and_schema(self):
        ref = canonical_ref(1, database="shop", schema="public", name="orders")
        assert ref == ObjectRef(database="", name="orders", schema=None)

    def test_grant_and_runtime_side_meet_for_two_level(self):
        # The authored grant carries "public"; the driver reports the attached
        # "main" (SQLite) or no schema (MySQL). Both canonicalize to the same key.
        authored = canonical_ref(2, database="shop", schema="public", name="customers")
        from_driver = canonical_ref(2, database="shop", schema="main", name="customers")
        assert authored == from_driver

    def test_grant_and_runtime_side_meet_for_one_level(self):
        # The grant may carry a database for routing; the driver reports the
        # index name alone. Both canonicalize to (name,).
        authored = canonical_ref(1, database="shop", schema="public", name="orders")
        from_driver = canonical_ref(1, database="es-shop", schema=None, name="orders")
        assert authored == from_driver

    def test_unknown_level_count_raises(self):
        with pytest.raises(ValueError):
            canonical_ref(0, database="d", schema=None, name="x")


class TestAssertObjectGrantLevels:
    def test_two_level_with_schema_is_rejected(self):
        with pytest.raises(GrantExceedsDialectLevels) as e:
            assert_object_grant_levels(
                2, db_type="mysql", database="shop", schema="public", name="customers"
            )
        assert "mysql" in str(e.value)
        assert "customers" in str(e.value)

    def test_one_level_with_schema_is_rejected(self):
        with pytest.raises(GrantExceedsDialectLevels):
            assert_object_grant_levels(
                1, db_type="elasticsearch", database="shop", schema="public", name="orders"
            )

    def test_two_level_without_schema_is_allowed(self):
        assert_object_grant_levels(
            2, db_type="mysql", database="shop", schema=None, name="customers"
        )

    def test_one_level_with_database_only_is_allowed(self):
        # database doubles as connection routing; only schema is rejected.
        assert_object_grant_levels(
            1, db_type="elasticsearch", database="shop", schema=None, name="orders"
        )

    def test_three_level_with_schema_is_allowed(self):
        assert_object_grant_levels(
            3, db_type="postgresql", database="shop", schema="public", name="customers"
        )


class TestAssertSchemaGrantSupported:
    def test_schema_grant_rejected_below_three_levels(self):
        with pytest.raises(GrantExceedsDialectLevels):
            assert_schema_grant_supported(2, db_type="mysql", schema="public")

    def test_schema_grant_allowed_at_three_levels(self):
        assert_schema_grant_supported(3, db_type="postgresql", schema="public")


# ── the declared table and the connectors must never disagree ─────────


class TestDeclaredTableMatchesTheConnectors:
    """The connector owns its level count; the table mirrors it.

    A control plane carries db-core without any driver package, so it reads
    the table instead of the connector. If the two ever disagree, the console
    projects a policy with one shape and the runtime enforces another — the
    grant matches nothing and enforces nothing, silently. These tests make the
    drift impossible to land.
    """

    def test_every_installed_connector_agrees_with_the_table(self):
        from datalic_db_core.ref_levels import (
            DEFAULT_OBJECT_REF_LEVELS,
            _DECLARED_OBJECT_REF_LEVELS,
        )
        from datalic_db_core.registry import ConnectorRegistry

        disagreements = []
        for db_type, declared in sorted(_DECLARED_OBJECT_REF_LEVELS.items()):
            connector_cls = ConnectorRegistry.get(db_type)
            if connector_cls is None:
                continue  # driver not installed in this venv — nothing to compare
            actual = getattr(
                connector_cls, "OBJECT_REF_LEVELS", DEFAULT_OBJECT_REF_LEVELS
            )
            if int(actual) != declared:
                disagreements.append(
                    f"{db_type}: connector says {actual}, table says {declared}"
                )
        assert not disagreements, (
            "a connector and the declared level table disagree; the control "
            f"plane would project the wrong ref shape: {disagreements}"
        )

    def test_every_connector_declaring_a_level_count_is_in_the_table(self):
        """A new two- or one-level connector must add its entry.

        Read from source rather than by importing: most driver packages are
        not installed in any single venv, and an unimportable connector must
        not be able to slip past this guard.
        """
        import re
        from pathlib import Path

        from datalic_db_core.ref_levels import _DECLARED_OBJECT_REF_LEVELS

        # <monorepo>/db-core/tests/ -> <monorepo>
        monorepo = Path(__file__).resolve().parents[2]
        pattern = re.compile(r"^\s*OBJECT_REF_LEVELS\s*=\s*(\d+)", re.MULTILINE)

        missing = []
        for connector_py in sorted(monorepo.glob("*/datalic_*/connector.py")):
            match = pattern.search(connector_py.read_text(errors="ignore"))
            if match is None:
                continue  # inherits the three-level default; no entry needed
            levels = int(match.group(1))
            if levels == DEFAULT_OBJECT_REF_LEVELS:
                continue
            package = connector_py.parents[1].name  # e.g. "mysql"
            if _DECLARED_OBJECT_REF_LEVELS.get(package) != levels:
                missing.append(
                    f"{package}: connector.py declares {levels}, table has "
                    f"{_DECLARED_OBJECT_REF_LEVELS.get(package)!r}"
                )
        assert not missing, (
            "a connector declares a non-default OBJECT_REF_LEVELS but the "
            f"declared table does not match: {missing}"
        )


class TestResolutionWithoutAnyDriverInstalled:
    """The control-plane case: db-core alone, no connector packages."""

    def test_a_two_level_dialect_resolves_without_its_driver(self, monkeypatch):
        from datalic_db_core import ref_levels
        from datalic_db_core.registry import ConnectorRegistry

        monkeypatch.setattr(ConnectorRegistry, "get", staticmethod(lambda _dt: None))
        assert ref_levels.object_ref_levels("mysql") == 2
        assert ref_levels.object_ref_levels("mongodb") == 2

    def test_a_one_level_dialect_resolves_without_its_driver(self, monkeypatch):
        from datalic_db_core import ref_levels
        from datalic_db_core.registry import ConnectorRegistry

        monkeypatch.setattr(ConnectorRegistry, "get", staticmethod(lambda _dt: None))
        assert ref_levels.object_ref_levels("elasticsearch") == 1
        assert ref_levels.object_ref_levels("redis") == 1

    def test_a_three_level_dialect_still_defaults(self, monkeypatch):
        """Postgres needs no entry anywhere — the default is already right."""
        from datalic_db_core import ref_levels
        from datalic_db_core.registry import ConnectorRegistry

        monkeypatch.setattr(ConnectorRegistry, "get", staticmethod(lambda _dt: None))
        assert ref_levels.object_ref_levels("postgresql") == 3
        assert ref_levels.object_ref_levels("snowflake") == 3

    def test_an_unknown_dialect_falls_back_to_the_sql_family_shape(self, monkeypatch):
        from datalic_db_core import ref_levels
        from datalic_db_core.registry import ConnectorRegistry

        monkeypatch.setattr(ConnectorRegistry, "get", staticmethod(lambda _dt: None))
        assert ref_levels.object_ref_levels("not-a-dialect") == 3

    def test_a_mysql_grant_with_a_schema_is_rejected_without_the_driver(
        self, monkeypatch
    ):
        """The console-plane behaviour that motivated the table.

        Before: no driver installed, so MySQL resolved to three levels, the
        schema was kept, and the grant published inert. Now it is refused.
        """
        from datalic_db_core import ref_levels
        from datalic_db_core.registry import ConnectorRegistry

        monkeypatch.setattr(ConnectorRegistry, "get", staticmethod(lambda _dt: None))
        levels = ref_levels.object_ref_levels("mysql")
        with pytest.raises(ref_levels.GrantExceedsDialectLevels) as exc:
            ref_levels.assert_object_grant_levels(
                levels, db_type="mysql", database="shop",
                schema="public", name="customers",
            )
        assert "mysql" in str(exc.value)
        assert "no schema" in str(exc.value)


class TestConnectorStillWins:
    def test_an_installed_connector_overrides_the_table(self, monkeypatch):
        from datalic_db_core import ref_levels
        from datalic_db_core.registry import ConnectorRegistry

        class _Fake:
            OBJECT_REF_LEVELS = 1

        monkeypatch.setattr(ConnectorRegistry, "get", staticmethod(lambda _dt: _Fake))
        # The table says mysql is two-level; the installed connector wins.
        assert ref_levels.object_ref_levels("mysql") == 1

    def test_a_nonsense_level_count_warns_and_defaults(self, monkeypatch, caplog):
        import logging

        from datalic_db_core import ref_levels
        from datalic_db_core.registry import ConnectorRegistry

        class _Broken:
            OBJECT_REF_LEVELS = "two"

        monkeypatch.setattr(ConnectorRegistry, "get", staticmethod(lambda _dt: _Broken))
        with caplog.at_level(logging.WARNING):
            assert ref_levels.object_ref_levels("mysql") == 3
        assert "non-numeric" in caplog.text

    def test_a_zero_level_count_warns_and_defaults(self, monkeypatch, caplog):
        import logging

        from datalic_db_core import ref_levels
        from datalic_db_core.registry import ConnectorRegistry

        class _Broken:
            OBJECT_REF_LEVELS = 0

        monkeypatch.setattr(ConnectorRegistry, "get", staticmethod(lambda _dt: _Broken))
        with caplog.at_level(logging.WARNING):
            assert ref_levels.object_ref_levels("mysql") == 3
        assert "not a valid level count" in caplog.text
