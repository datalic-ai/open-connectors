"""databricks renders every mask style inside its own SELECT projection.

`apply_access_policy` is a pure SQL builder, so these tests assert on the
emitted statement. NOTHING HERE IS EXECUTED: no live databricks server is
reachable, and none is claimed. What is proved is that each style composes the
dialect's own function, that a masked column is never emitted as a bare
identifier (which would return the raw value), and that it keeps its name so
joins and grouping still resolve.

The two dialects where masks ARE executed end to end are DuckDB
(`duckdb/tests/test_mask_execution.py`, all four styles against a real engine)
and SQLite (`sqlite/tests/test_mask_execution.py`, which also proves the
no-hash refusal). Both share this family's shape and run in-process.
"""

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    MaskStyle,
    ObjectPolicy,
    ObjectRef,
    Permission,
)
from datalic_databricks.connector import DatabricksConnector
from datalic_databricks.access_policy import _SUPPORTED_MASKS

CUSTOMERS = ObjectRef(database="shop", schema='public', name="customers")
COLUMNS = ["id", "email"]
QUOTED = '`email`'


def _connector():
    return DatabricksConnector({"catalog": "shop", "schema": "public"})


def _term(style):
    return _connector()._projection_term("email", style)


def _sql(**masks):
    policy = AccessPolicy(
        objects={
            CUSTOMERS: ObjectPolicy(
                permission=Permission.READ, mask_columns=dict(masks)
            )
        }
    )
    return _connector().apply_access_policy(CUSTOMERS, policy, COLUMNS)


def test_the_driver_declares_every_mask_style():
    assert _SUPPORTED_MASKS == frozenset(MaskStyle)


def test_redact_projects_a_constant_literal():
    assert _term(MaskStyle.REDACT) == "'***' AS " + QUOTED


def test_null_projects_a_typed_null():
    assert _term(MaskStyle.NULL) == "NULL AS " + QUOTED


def test_hash_projects_the_dialects_own_hash_function():
    assert 'sha2(CAST(`email` AS string), 256)' in _term(MaskStyle.HASH)


def test_last4_projects_the_dialects_own_string_functions():
    assert 'right(CAST(`email` AS string), 4)' in _term(MaskStyle.LAST4)


@pytest.mark.parametrize("style", sorted(MaskStyle, key=lambda s: s.value))
def test_a_masked_column_is_never_emitted_as_a_bare_identifier(style):
    """A bare identifier in the SELECT list returns the raw value."""
    assert _term(style) != QUOTED


@pytest.mark.parametrize("style", sorted(MaskStyle, key=lambda s: s.value))
def test_a_masked_column_keeps_its_name(style):
    """So joins and grouping on the masked column still resolve."""
    assert _term(style).endswith("AS " + QUOTED)


def test_an_unmasked_column_is_emitted_as_a_bare_identifier():
    assert _term(None) == QUOTED


def test_every_masked_term_reaches_the_emitted_select():
    sql = _sql(email=MaskStyle.HASH)
    assert _term(MaskStyle.HASH) in sql
    assert sql.startswith("SELECT ")


def test_a_denied_object_still_raises_before_any_sql_is_composed():
    policy = AccessPolicy(
        objects={CUSTOMERS: ObjectPolicy(permission=Permission.NONE)}
    )
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(CUSTOMERS, policy, COLUMNS)


def test_an_unknown_style_raises_rather_than_projecting_the_raw_column():
    """Exhaustive dispatch. Reaching the fallthrough is a driver bug, and it
    must not degrade into returning the value the mask exists to hide."""
    with pytest.raises(ValueError, match="unsupported databricks mask style"):
        _term("not-a-style")
