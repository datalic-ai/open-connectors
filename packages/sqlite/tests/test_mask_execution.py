"""The SQL the mask composes is RUN, against a real SQLite engine.

Every other driver's mask tests assert on the emitted string, because no live
server for that dialect is reachable. SQLite is in the standard library, so its
masks can be proved the only way that really counts: compose the policy-scoped
SELECT with the real `apply_access_policy`, execute it, and look at what comes
back.

A mask that composes valid SQL and still returns the raw value would pass a
string assertion and leak in production. This file cannot be fooled that way.
"""

from __future__ import annotations

import sqlite3

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    MaskStyle,
    ObjectPolicy,
    ObjectRef,
    Permission,
)
from datalic_sqlite.access_policy import _SUPPORTED_MASKS
from datalic_sqlite.connector import SQLiteConnector

CUSTOMERS = ObjectRef(database="main", schema=None, name="customers")
COLUMNS = ["id", "email", "card"]

RAW_EMAIL = "ada@example.com"
RAW_CARD = "4111111111111234"


@pytest.fixture
def db() -> sqlite3.Connection:
    connection = sqlite3.connect(":memory:")
    connection.execute("CREATE TABLE customers (id INTEGER, email TEXT, card TEXT)")
    connection.execute(
        "INSERT INTO customers VALUES (1, ?, ?)", (RAW_EMAIL, RAW_CARD)
    )
    connection.commit()
    yield connection
    connection.close()


def _policy(**masks: MaskStyle) -> AccessPolicy:
    return AccessPolicy(
        objects={
            CUSTOMERS: ObjectPolicy(permission=Permission.READ, mask_columns=dict(masks))
        }
    )


def _run(db: sqlite3.Connection, policy: AccessPolicy) -> dict:
    """Compose with the REAL driver, then execute against the REAL engine."""
    sql = SQLiteConnector({"database": ":memory:"}).apply_access_policy(
        CUSTOMERS, policy, COLUMNS
    )
    cursor = db.execute(sql)
    names = [d[0] for d in cursor.description]
    return dict(zip(names, cursor.fetchone()))


def test_the_driver_declares_what_this_file_proves():
    assert _SUPPORTED_MASKS == frozenset(
        {MaskStyle.REDACT, MaskStyle.NULL, MaskStyle.LAST4}
    )


def test_redact_returns_a_placeholder_not_the_value(db):
    row = _run(db, _policy(email=MaskStyle.REDACT))
    assert row["email"] == "***"
    assert RAW_EMAIL not in str(row)


def test_null_returns_nothing_at_all(db):
    row = _run(db, _policy(email=MaskStyle.NULL))
    assert row["email"] is None


def test_last4_returns_only_the_last_four_characters(db):
    row = _run(db, _policy(card=MaskStyle.LAST4))
    assert row["card"] == "****1234"
    assert RAW_CARD not in str(row)


def test_last4_of_a_numeric_column_does_not_error(db):
    """The column is CAST to text first, so a numeric card number still masks."""
    row = _run(db, _policy(id=MaskStyle.LAST4))
    assert row["id"] == "****1"


def test_a_masked_column_keeps_its_name_so_joins_still_resolve(db):
    row = _run(db, _policy(email=MaskStyle.REDACT))
    assert set(row) == {"id", "email", "card"}


def test_an_unmasked_column_is_untouched(db):
    row = _run(db, _policy(email=MaskStyle.REDACT))
    assert row["card"] == RAW_CARD


def test_every_mask_at_once(db):
    row = _run(db, _policy(email=MaskStyle.REDACT, card=MaskStyle.LAST4))
    assert row == {"id": 1, "email": "***", "card": "****1234"}


def test_a_hash_mask_is_refused_because_sqlite_has_no_hash_function(db):
    """Proved, not assumed: `SELECT sha256('x')` raises "no such function"."""
    with pytest.raises(sqlite3.OperationalError, match="no such function"):
        db.execute("SELECT sha256('x')")
    with pytest.raises(AccessDenied) as e:
        SQLiteConnector({"database": ":memory:"}).apply_access_policy(
            CUSTOMERS, _policy(email=MaskStyle.HASH), COLUMNS
        )
    assert "email" in str(e.value)
    assert "hash" in str(e.value)
    assert "sqlite driver" in str(e.value)


def test_a_denied_column_never_reaches_the_projection(db):
    """Regression: masking must not resurrect a denied column."""
    policy = AccessPolicy(
        objects={
            CUSTOMERS: ObjectPolicy(
                permission=Permission.READ,
                deny_columns=frozenset({"card"}),
                mask_columns={"email": MaskStyle.REDACT},
            )
        }
    )
    row = _run(db, policy)
    assert "card" not in row
    assert RAW_CARD not in str(row)


def test_the_row_filter_still_applies_alongside_a_mask(db):
    policy = AccessPolicy(
        objects={
            CUSTOMERS: ObjectPolicy(
                permission=Permission.READ,
                mask_columns={"email": MaskStyle.REDACT},
                row_filters=("id = 99",),
            )
        }
    )
    sql = SQLiteConnector({"database": ":memory:"}).apply_access_policy(
        CUSTOMERS, policy, COLUMNS
    )
    assert db.execute(sql).fetchone() is None
