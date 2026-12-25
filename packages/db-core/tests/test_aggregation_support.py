"""The aggregate-tier capability table, and the guard that keeps it honest.

The driver is normative; the table mirrors it for a control plane that carries
db-core and no driver packages. A test that let the two drift would hand the
console a table it could warn from and be wrong about.
"""

from __future__ import annotations

import pathlib
import re

import pytest

from datalic_db_core import ConnectorRegistry
from datalic_db_core.access_policy import Permission
from datalic_db_core.aggregation_support import (
    DECLARED_AGGREGATION_SUPPORT,
    aggregation_support,
)

# The monorepo root, when db-core is checked out beside its sibling drivers.
_MONOREPO = pathlib.Path(__file__).resolve().parents[2]

# `_SUPPORTED_AGGREGATION = frozenset({Permission.AGGREGATE})` — the only form
# that declares support. `frozenset()` declares none.
_DECLARES_SUPPORT = re.compile(
    r"^_SUPPORTED_AGGREGATION.*=\s*frozenset\(\{", re.MULTILINE
)


def _driver_sources() -> dict[str, pathlib.Path]:
    return {
        path.parts[-3]: path
        for path in _MONOREPO.glob("*/datalic_*/access_policy.py")
        if path.parts[-3] != "db-core"
    }


def test_the_source_walk_is_not_vacuous():
    assert len(_driver_sources()) > 10


def test_the_table_agrees_with_what_every_driver_declares_in_source():
    """Read from SOURCE: no virtualenv installs all two dozen drivers.

    A driver package directory is named for its dialect; wire-compatible
    wrappers (mariadb, documentdb, cockroachdb, …) ship no access_policy of
    their own and are covered by the family driver, so they appear in the table
    without a source file of their own.
    """
    declared_in_source = {
        dialect
        for dialect, path in _driver_sources().items()
        if _DECLARES_SUPPORT.search(path.read_text())
    }
    from_table = DECLARED_AGGREGATION_SUPPORT & set(_driver_sources())
    assert declared_in_source == from_table, (
        f"the capability table and the drivers disagree. Only in a driver: "
        f"{sorted(declared_in_source - from_table)}. Only in the table: "
        f"{sorted(from_table - declared_in_source)}."
    )


def test_the_three_dialects_that_render_the_tier_are_in_the_table():
    assert {"postgresql", "mysql", "mongodb"} <= DECLARED_AGGREGATION_SUPPORT


@pytest.mark.parametrize("dialect", ["postgresql", "mysql", "mongodb", "duckdb", "files"])
def test_a_rendering_dialect_reports_support(dialect: str):
    assert aggregation_support(dialect) is True


@pytest.mark.parametrize("dialect", ["sqlite", "elasticsearch", "redis"])
def test_a_refusing_dialect_reports_no_support(dialect: str):
    assert aggregation_support(dialect) is False


def test_an_unknown_dialect_reports_no_support():
    """Fail closed: never assume an unknown store can hide a small group."""
    assert aggregation_support("no-such-database") is False


@pytest.fixture
def fake_driver(monkeypatch):
    """Register a connector whose module declares `_SUPPORTED_AGGREGATION`.

    Synthetic rather than a real driver: no virtualenv installs all of them,
    and an installed package can lag the source tree. What is under test is the
    resolution order, not which packages happen to be importable.
    """
    import sys
    import types

    registered: list[str] = []

    def _register(dialect: str, declared) -> None:
        module = types.ModuleType(f"fake_{dialect}")
        if declared is not None:
            module._SUPPORTED_AGGREGATION = declared
        monkeypatch.setitem(sys.modules, module.__name__, module)
        connector = type("FakeConnector", (), {"__module__": module.__name__})
        ConnectorRegistry.register(dialect, connector)
        registered.append(dialect)

    yield _register
    # The registry is a process-wide singleton, so a leaked fake would show up
    # in the driver-coverage gate as a dialect that enforces nothing.
    for dialect in registered:
        ConnectorRegistry._connectors.pop(dialect, None)


def test_an_installed_connector_that_declares_support_reports_it(fake_driver):
    """The dialect owns the answer; the table is only for a driverless process."""
    fake_driver("fake-renders", frozenset({Permission.AGGREGATE}))
    assert aggregation_support("fake-renders") is True


def test_an_installed_connector_that_declares_nothing_reports_no_support(fake_driver):
    fake_driver("fake-refuses", frozenset())
    assert aggregation_support("fake-refuses") is False


def test_a_connector_declaring_no_constant_falls_back_to_the_table(fake_driver):
    """Silence is not "unsupported" — it means "ask the table" (then fail closed).

    Reading silence as a declaration would let a driver whose constant simply
    lives in another module be reported as refusing a tier it renders.
    """
    fake_driver("fake-silent", None)
    assert aggregation_support("fake-silent") is False  # not in the table either
