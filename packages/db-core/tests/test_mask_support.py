"""The mask-support capability table, and the guard that keeps it honest.

A masked column stays queryable, but only its transformed value ever leaves the
driver. Rendering that transformation is dialect work, so a driver that cannot
render a style refuses the whole read (fail closed).

The refusal happens at query time, inside the customer's process. The table
exists so a control plane — which carries db-core and, by design, installs no
driver — can refuse the mask at PUBLISH time instead, while the author can
still change it.
"""

from __future__ import annotations

import pathlib
import re

import pytest

from datalic_db_core import ConnectorRegistry
from datalic_db_core.access_policy import (
    AccessPolicy,
    MaskStyle,
    ObjectPolicy,
    ObjectRef,
    Permission,
)
from datalic_db_core.access_policy_port import AccessDenied, resolve_read_scope
from datalic_db_core.mask_support import (
    DECLARED_MASK_SUPPORT,
    mask_support,
    unsupported_mask_styles,
)

CUSTOMERS = ObjectRef(database="shop", schema=None, name="customers")
COLUMNS = ["id", "email"]

# The monorepo root, when db-core is checked out beside its sibling drivers.
_MONOREPO = pathlib.Path(__file__).resolve().parents[2]


def _driver_sources() -> dict[str, pathlib.Path]:
    return {
        path.parts[-3]: path
        for path in _MONOREPO.glob("*/datalic_*/access_policy.py")
        if path.parts[-3] != "db-core"
    }


def _declared_in_source(text: str) -> frozenset[MaskStyle] | None:
    """Parse `_SUPPORTED_MASKS = ...` out of a driver's source.

    Read from SOURCE, not by importing: no virtualenv installs all two dozen
    driver packages, and an installed package can lag the tree.
    """
    match = re.search(r"^_SUPPORTED_MASKS.*?=\s*(.+)$", text, re.MULTILINE)
    if match is None:
        return None
    literal = match.group(1).strip()
    if literal in ("frozenset()", "frozenset(MaskStyle)"):
        return frozenset() if literal == "frozenset()" else frozenset(MaskStyle)
    if literal == "_ALL":
        return frozenset(MaskStyle)
    styles = {
        MaskStyle[name] for name in re.findall(r"MaskStyle\.(\w+)", literal)
    }
    return frozenset(styles)


def test_the_source_walk_is_not_vacuous():
    assert len(_driver_sources()) > 10


@pytest.mark.parametrize("dialect", sorted(_driver_sources()))
def test_every_driver_declares_its_mask_support_explicitly(dialect: str):
    """Silence is what made masking a Postgres-and-Mongo-only feature.

    A driver that declares nothing already refuses every masked policy, so the
    silence was safe — and invisible. The declaration forces an answer, and the
    answer is what the console reads at publish time.
    """
    source = _driver_sources()[dialect].read_text()
    assert "_SUPPORTED_MASKS" in source, (
        f"{dialect} does not declare _SUPPORTED_MASKS. Declare the styles its "
        f"projection can render, or frozenset() with a comment saying why the "
        f"store cannot transform a value on read."
    )


@pytest.mark.parametrize("dialect", sorted(_driver_sources()))
def test_the_table_agrees_with_what_the_driver_declares(dialect: str):
    """A table the console can warn from must not be able to be wrong."""
    declared = _declared_in_source(_driver_sources()[dialect].read_text())
    assert declared is not None, f"{dialect} declares no _SUPPORTED_MASKS"
    from_table = DECLARED_MASK_SUPPORT.get(dialect, frozenset())
    assert declared == from_table, (
        f"{dialect} declares {sorted(s.value for s in declared)} but "
        f"DECLARED_MASK_SUPPORT says {sorted(s.value for s in from_table)}"
    )


def test_the_sql_family_renders_redact_and_null_everywhere():
    """Neither needs a dialect function: a constant literal and a typed NULL."""
    sql_family = {
        "postgresql", "mysql", "sqlite", "duckdb", "sqlserver", "oracle",
        "snowflake", "bigquery", "redshift", "clickhouse", "trino", "athena",
        "databricks",
    }
    for dialect in sql_family:
        supported = DECLARED_MASK_SUPPORT[dialect]
        assert MaskStyle.REDACT in supported, dialect
        assert MaskStyle.NULL in supported, dialect


def test_sqlite_declares_no_hash_because_it_has_no_hash_function():
    """Verified against a live SQLite: `SELECT sha256('x')` → no such function."""
    assert MaskStyle.HASH not in DECLARED_MASK_SUPPORT["sqlite"]
    assert MaskStyle.LAST4 in DECLARED_MASK_SUPPORT["sqlite"]


def test_mongodb_declares_no_hash_because_the_pipeline_has_no_hash_operator():
    assert MaskStyle.HASH not in DECLARED_MASK_SUPPORT["mongodb"]


def test_a_hash_mask_is_inconsistent_across_dialects_and_the_table_says_so():
    """Accepted on Postgres, refused on Mongo, from the same published policy.

    That asymmetry is real and it is not going away — Mongo's aggregation
    language has no cryptographic hash operator. The point of the table is that
    an author can be TOLD, at publish, rather than discovering it per-query.
    """
    assert MaskStyle.HASH in mask_support("postgresql")
    assert MaskStyle.HASH not in mask_support("mongodb")


@pytest.mark.parametrize(
    "dialect", ["elasticsearch", "redis", "dynamodb", "neo4j", "qdrant"]
)
def test_a_store_that_cannot_transform_a_value_renders_nothing(dialect: str):
    assert mask_support(dialect) == frozenset()


def test_an_unknown_dialect_renders_nothing():
    """Fail closed: never assume an unknown store can hide a value."""
    assert mask_support("no-such-database") == frozenset()


def test_a_wire_compatible_wrapper_inherits_its_familys_support():
    assert mask_support("mariadb") == mask_support("mysql")
    assert mask_support("cockroachdb") == mask_support("postgresql")
    assert mask_support("documentdb") == mask_support("mongodb")


class TestUnsupportedStyles:
    def test_it_names_only_what_the_dialect_cannot_render(self):
        styles = frozenset({MaskStyle.HASH, MaskStyle.REDACT})
        assert unsupported_mask_styles("mongodb", styles) == [MaskStyle.HASH]

    def test_a_fully_supported_policy_names_nothing(self):
        styles = frozenset({MaskStyle.HASH, MaskStyle.REDACT})
        assert unsupported_mask_styles("postgresql", styles) == []

    def test_a_store_that_renders_nothing_names_every_style(self):
        styles = frozenset({MaskStyle.HASH, MaskStyle.REDACT})
        assert unsupported_mask_styles("redis", styles) == [
            MaskStyle.HASH, MaskStyle.REDACT
        ]


class TestRefusalMessage:
    def _policy(self, style: MaskStyle) -> AccessPolicy:
        return AccessPolicy(
            objects={
                CUSTOMERS: ObjectPolicy(
                    permission=Permission.READ, mask_columns={"email": style}
                )
            }
        )

    def test_a_driver_declaring_nothing_still_refuses_a_masked_policy(self):
        with pytest.raises(AccessDenied):
            resolve_read_scope(self._policy(MaskStyle.REDACT), CUSTOMERS, COLUMNS)

    def test_the_refusal_names_the_column(self):
        with pytest.raises(AccessDenied, match="email"):
            resolve_read_scope(self._policy(MaskStyle.REDACT), CUSTOMERS, COLUMNS)

    def test_the_refusal_names_the_style(self):
        with pytest.raises(AccessDenied, match="redact"):
            resolve_read_scope(self._policy(MaskStyle.REDACT), CUSTOMERS, COLUMNS)

    def test_the_refusal_names_the_dialect_when_the_driver_gives_one(self):
        with pytest.raises(AccessDenied, match="mysql driver"):
            resolve_read_scope(
                self._policy(MaskStyle.HASH), CUSTOMERS, COLUMNS, dialect="mysql"
            )

    def test_the_refusal_says_a_mask_caused_it_and_how_to_fix_it(self):
        """The old message named neither the column, the style, nor the fix —
        so a published mask read as a permissions bug."""
        with pytest.raises(AccessDenied) as e:
            resolve_read_scope(self._policy(MaskStyle.HASH), CUSTOMERS, COLUMNS)
        message = str(e.value)
        assert "masks" in message
        assert "fail closed" in message
        assert "Change the mask style" in message

    def test_a_supported_style_composes_and_never_refuses(self):
        decision, visible = resolve_read_scope(
            self._policy(MaskStyle.REDACT),
            CUSTOMERS,
            COLUMNS,
            supported_masks=frozenset({MaskStyle.REDACT}),
            dialect="postgresql",
        )
        assert visible == COLUMNS
        assert decision.column_mask("email") is MaskStyle.REDACT

    def test_a_masked_column_stays_in_the_projection(self):
        """db-core, verbatim: the returned column list INCLUDES masked columns."""
        _, visible = resolve_read_scope(
            self._policy(MaskStyle.REDACT),
            CUSTOMERS,
            COLUMNS,
            supported_masks=frozenset(MaskStyle),
        )
        assert "email" in visible


def test_the_installed_connectors_agree_with_the_table():
    """Whatever this venv happens to install, the driver wins over the table."""
    ConnectorRegistry.discover()
    for dialect in sorted(DECLARED_MASK_SUPPORT):
        if ConnectorRegistry.get(dialect) is None:
            continue
        assert mask_support(dialect) == DECLARED_MASK_SUPPORT[dialect], dialect
