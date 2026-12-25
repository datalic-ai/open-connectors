"""A permanent gate: no dialect may be governed by a driver that enforces nothing.

The SDK registers whatever dialect a published contract names. A connection is
only really governed if that dialect's driver overrides ``apply_access_policy``
and composes the mask / row filter / column projection into its own native
query. A driver that inherits the base implementation raises rather than
returning an unenforced query — but a driver that is never consulted at all
would run every query wide open behind a policy that looks enforced.

So this gate answers one question for every dialect the monorepo ships: does
its connector class really implement enforcement, or is it explicitly marked
unsupported? Enforcement is never granted by omission.

Note that the gate enumerates DECLARED entry points, not
``ConnectorRegistry.list_available()``. ``discover()`` logs and skips a driver
whose module fails to import, so a registry-only gate would quietly shrink to
the drivers that happened to load and pass while saying nothing at all.
"""
from __future__ import annotations

import logging
from importlib.metadata import EntryPoint, entry_points

import pytest

from datalic_db_core import ConnectorRegistry
from datalic_db_core.access_policy_port import (
    ENFORCEMENT_UNSUPPORTED,
    AccessPolicyPort,
    EnforcementUnsupported,
    driver_enforces_access_policy,
)

logger = logging.getLogger(__name__)

ENTRY_POINT_GROUP = "datalic.connectors"

# Dialects whose driver dependencies are light enough that every dev machine
# and CI job has them. If one of these stops loading, the gate has lost its
# teeth for the dialects that matter most, so failing to import IS a failure.
# (postgresql, mysql and elasticsearch are the dialects the demo contract
# names; sqlite and duckdb back the in-process tests.)
REQUIRED_COVERAGE = frozenset({
    "postgresql", "mysql", "mariadb", "sqlite", "duckdb", "mongodb", "redis", "elasticsearch",
    "clickhouse", "neo4j",
})


def _declared_entry_points() -> list[EntryPoint]:
    """Every connector entry point declared by an installed datalic package."""
    return sorted(entry_points().select(group=ENTRY_POINT_GROUP), key=lambda e: e.name)


def _load(entry_point: EntryPoint) -> tuple[type | None, Exception | None]:
    try:
        return entry_point.load(), None
    except Exception as e:  # noqa: BLE001 — the caller classifies the failure
        return None, e


@pytest.fixture(scope="module")
def coverage() -> dict[str, list]:
    """Classify every declared dialect: covered, uncovered, or not importable."""
    covered: list[str] = []
    uncovered: list[str] = []
    unimportable: list[tuple[str, Exception]] = []
    for entry_point in _declared_entry_points():
        connector_cls, error = _load(entry_point)
        if connector_cls is None:
            unimportable.append((entry_point.name, error))
            continue
        if driver_enforces_access_policy(connector_cls):
            covered.append(entry_point.name)
        else:
            uncovered.append(entry_point.name)
    # No silent caps: say exactly what was and was not checked.
    logger.info(
        "[policy-coverage] covered=%d %s | uncovered=%d %s | not importable=%d %s",
        len(covered), sorted(covered),
        len(uncovered), sorted(uncovered),
        len(unimportable), sorted(name for name, _ in unimportable),
    )
    return {"covered": covered, "uncovered": uncovered, "unimportable": unimportable}


def test_at_least_one_driver_is_declared() -> None:
    """A gate over an empty set proves nothing — catch a broken install first."""
    assert _declared_entry_points(), (
        f"no {ENTRY_POINT_GROUP} entry points are installed, so the coverage "
        f"gate would pass vacuously; install the driver packages"
    )


def test_every_importable_dialect_enforces_or_is_explicitly_unsupported(coverage) -> None:
    """The gate. An uncovered dialect must be a deliberate, recorded decision."""
    unexpected = sorted(set(coverage["uncovered"]) - ENFORCEMENT_UNSUPPORTED)
    assert not unexpected, (
        f"these dialects inherit the base apply_access_policy, which raises, so "
        f"a governed connection on them would enforce nothing: {unexpected}. "
        f"Either implement the override in the driver, or add the dialect to "
        f"ENFORCEMENT_UNSUPPORTED so registration refuses it fail-closed."
    )


def test_every_required_dialect_was_actually_checked(coverage) -> None:
    """"Could not import" and "does not enforce" need DIFFERENT fixes.

    They used to read the same, so a real coverage hole looked like a missing
    dependency — and this gate stayed red long enough to be treated as
    background noise, which is exactly how a real hole slips through.

    This half answers: was the dialect even looked at?
    """
    checked = set(coverage["covered"]) | set(coverage["uncovered"])
    unimportable = dict(coverage["unimportable"])
    missing = sorted(REQUIRED_COVERAGE - checked)
    assert not missing, (
        "MISSING DEPENDENCY, not a coverage hole. These required dialects could "
        "not be imported, so their enforcement was never checked: "
        + "; ".join(
            f"{name} ({type(unimportable[name]).__name__}: {unimportable[name]})"
            if name in unimportable
            else f"{name} (no entry point declared — is the package installed?)"
            for name in missing
        )
        + ". Install the driver package. Do NOT remove the dialect from "
        "REQUIRED_COVERAGE: that converts a real signal into a green light."
    )


def test_every_required_dialect_enforces(coverage) -> None:
    """This half answers: does the dialect that WAS looked at really enforce?"""
    unenforcing = sorted(REQUIRED_COVERAGE - set(coverage["covered"]))
    assert not unenforcing, (
        f"COVERAGE HOLE, not a missing dependency. These required dialects "
        f"imported fine and do NOT implement apply_access_policy, so a governed "
        f"connection on them would enforce nothing: {unenforcing}. Implement the "
        f"override in the driver."
    )


def test_the_gate_classified_something(coverage) -> None:
    """A green gate that checked nothing is worse than a red one."""
    classified = (
        len(coverage["covered"])
        + len(coverage["uncovered"])
        + len(coverage["unimportable"])
    )
    assert classified, (
        "the coverage gate classified zero dialects, so it passed vacuously; "
        "the driver packages are not installed"
    )


# --- the gate also checks MASKING, not just that enforcement exists ---------
#
# A driver can implement `apply_access_policy` and still render no mask style,
# which refuses every masked read on that dialect. Before this, masking could
# have regressed to Postgres-only without turning the gate red.


def test_every_required_dialect_declares_its_mask_support(coverage) -> None:
    """Explicitly. `frozenset()` is a valid answer; silence is not."""
    from datalic_db_core.mask_support import _connector_mask_support

    undeclared = []
    for dialect in sorted(REQUIRED_COVERAGE & set(coverage["covered"])):
        connector_cls = ConnectorRegistry.get(dialect)
        if connector_cls is None:
            continue
        if _connector_mask_support(connector_cls) is None:
            undeclared.append(dialect)
    assert not undeclared, (
        f"these dialects declare no _SUPPORTED_MASKS, so they refuse every "
        f"masked policy while telling the author only that access was denied: "
        f"{undeclared}. Declare the styles the projection renders, or "
        f"frozenset() with a comment saying why the store cannot transform a "
        f"value on read. (If the source clearly declares it, an EDITABLE "
        f"INSTALL is shadowing this source tree — check "
        f"`python -c 'import datalic_{undeclared[0]}.access_policy as m; "
        f"print(m.__file__)'`.)"
    )


def test_every_required_dialects_declaration_matches_the_capability_table(
    coverage,
) -> None:
    """The console warns from the table; the driver decides. They must agree."""
    from datalic_db_core.mask_support import DECLARED_MASK_SUPPORT, mask_support

    disagreements = {}
    for dialect in sorted(REQUIRED_COVERAGE & set(coverage["covered"])):
        if ConnectorRegistry.get(dialect) is None:
            continue
        driver = mask_support(dialect)
        table = DECLARED_MASK_SUPPORT.get(dialect, frozenset())
        if driver != table:
            disagreements[dialect] = (
                sorted(s.value for s in driver),
                sorted(s.value for s in table),
            )
    assert not disagreements, (
        f"the driver and DECLARED_MASK_SUPPORT disagree (driver, table): "
        f"{disagreements}. The console reads the table and installs no driver, "
        f"so a disagreement means it refuses a mask the dialect renders, or "
        f"publishes one it does not."
    )


def test_the_postgres_driver_still_renders_every_style() -> None:
    """Regression: postgresql's mask support must not shrink unnoticed."""
    from datalic_db_core.access_policy import MaskStyle
    from datalic_db_core.mask_support import mask_support

    pytest.importorskip("datalic_postgresql")
    ConnectorRegistry.discover()
    assert mask_support("postgresql") == frozenset(MaskStyle)


def test_a_dialect_that_cannot_be_imported_is_only_ever_a_missing_client_library(
    coverage,
) -> None:
    """An import failure must be an absent optional driver dep, nothing else.

    That is the one failure this gate tolerates without checking coverage. Any
    other error (a syntax error, a bad re-export, a broken class hierarchy)
    could be hiding a dialect that enforces nothing, so it fails here.
    """
    suspicious = [
        (name, f"{type(error).__name__}: {error}")
        for name, error in coverage["unimportable"]
        if not isinstance(error, (ImportError, ModuleNotFoundError))
    ]
    assert not suspicious, (
        f"these dialects failed to import for a reason other than a missing "
        f"client library, so their enforcement could not be verified: {suspicious}"
    )


def test_unsupported_dialects_are_not_silently_also_uncovered(coverage) -> None:
    """A dialect marked unsupported must genuinely not enforce.

    Otherwise the marker is stale: registration would refuse a dialect whose
    driver actually enforces fine, and nobody would notice.
    """
    wrongly_marked = sorted(ENFORCEMENT_UNSUPPORTED & set(coverage["covered"]))
    assert not wrongly_marked, (
        f"these dialects are in ENFORCEMENT_UNSUPPORTED but DO override "
        f"apply_access_policy: {wrongly_marked}. Remove the marker."
    )


def test_the_registry_never_resolves_an_unenforced_dialect() -> None:
    """The map ``add_connection`` routes through carries no unenforced driver
    unless the dialect is explicitly marked unsupported (and so refused when
    governed) — enforcement is never granted by omission."""
    ConnectorRegistry.discover()
    unenforced = [
        dialect
        for dialect in ConnectorRegistry.list_available()
        if not ConnectorRegistry.enforces_access_policy(dialect)
        and dialect not in ENFORCEMENT_UNSUPPORTED
    ]
    assert not unenforced, (
        f"the registry resolves these dialects to drivers that cannot enforce "
        f"an access policy: {unenforced}"
    )


# --- the capability API the SDK refuses on -------------------------------


class _Enforcing(AccessPolicyPort):
    def apply_access_policy(self, obj, policy, available_columns, action=None, subject=None):
        return "native scoped query"


class _Inheriting(AccessPolicyPort):
    """A driver that forgot to override — the failure mode this gate exists for."""


class _Wrapper(_Enforcing):
    """A wire-compatible wrapper (CockroachDB over PostgreSQL) inherits enforcement."""


def test_driver_enforces_access_policy_sees_an_override() -> None:
    assert driver_enforces_access_policy(_Enforcing) is True


def test_driver_enforces_access_policy_sees_the_raising_base() -> None:
    assert driver_enforces_access_policy(_Inheriting) is False


def test_a_wrapper_inherits_its_familys_enforcement() -> None:
    """Resolution is through the MRO, not the class's own __dict__."""
    assert driver_enforces_access_policy(_Wrapper) is True


def test_a_class_without_the_method_at_all_does_not_enforce() -> None:
    assert driver_enforces_access_policy(object) is False


def test_the_base_implementation_raises_rather_than_returning_unenforced() -> None:
    """The whole reason omission is detectable: the base never returns quietly."""
    with pytest.raises(NotImplementedError, match="dialect-specific"):
        _Inheriting().apply_access_policy(None, None, [])


def test_registry_reports_an_unknown_dialect_as_unenforced() -> None:
    """Nothing can be enforced by a driver that is not installed (fail closed)."""
    assert ConnectorRegistry.enforces_access_policy("no-such-database") is False


def test_registry_honors_the_unsupported_marker(monkeypatch) -> None:
    """A marked dialect reports unenforced even though its class overrides."""
    ConnectorRegistry.register("fake-marked", _Enforcing)
    monkeypatch.setattr(
        "datalic_db_core.access_policy_port.ENFORCEMENT_UNSUPPORTED",
        frozenset({"fake-marked"}),
    )
    try:
        assert ConnectorRegistry.enforces_access_policy("fake-marked") is False
    finally:
        ConnectorRegistry._connectors.pop("fake-marked", None)


def test_enforcement_unsupported_names_the_dialect_and_says_why() -> None:
    error = EnforcementUnsupported("mydb")
    assert error.database_type == "mydb"
    message = str(error)
    assert "mydb" in message
    assert "fail closed" in message
    assert "apply_access_policy" in message
