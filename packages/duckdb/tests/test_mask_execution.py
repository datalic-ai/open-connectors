"""The SQL the mask composes is RUN, against a real DuckDB engine.

DuckDB is in-process, so — like SQLite — its masks can be proved the only way
that counts: compose the policy-scoped SELECT with the real
`apply_access_policy`, execute it, and look at what comes back.

Unlike SQLite, DuckDB ships a `sha256`, so this file is also the ONE place the
`HASH` style is proved to hash rather than merely to compose valid SQL.
"""

from __future__ import annotations

import hashlib

import pytest

duckdb = pytest.importorskip("duckdb")

from datalic_db_core import (
    AccessPolicy,
    MaskStyle,
    ObjectPolicy,
    ObjectRef,
    Permission,
)
from datalic_duckdb.access_policy import _SUPPORTED_MASKS
from datalic_duckdb.connector import DuckDBConnector

CUSTOMERS = ObjectRef(database="memory", schema="main", name="customers")
COLUMNS = ["id", "email", "card"]

RAW_EMAIL = "ada@example.com"
RAW_CARD = "4111111111111234"


@pytest.fixture
def db():
    connection = duckdb.connect()
    connection.execute(
        "CREATE TABLE main.customers (id INTEGER, email VARCHAR, card VARCHAR)"
    )
    connection.execute(
        "INSERT INTO main.customers VALUES (1, ?, ?)", [RAW_EMAIL, RAW_CARD]
    )
    yield connection
    connection.close()


def _policy(**masks: MaskStyle) -> AccessPolicy:
    return AccessPolicy(
        objects={
            CUSTOMERS: ObjectPolicy(permission=Permission.READ, mask_columns=dict(masks))
        }
    )


def _run(db, policy: AccessPolicy) -> dict:
    """Compose with the REAL driver, then execute against the REAL engine."""
    sql = DuckDBConnector({"database": ":memory:"}).apply_access_policy(
        CUSTOMERS, policy, COLUMNS
    )
    cursor = db.execute(sql)
    names = [d[0] for d in cursor.description]
    return dict(zip(names, cursor.fetchone()))


def test_the_driver_declares_every_style_and_this_file_proves_each():
    assert _SUPPORTED_MASKS == frozenset(MaskStyle)


def test_redact_returns_a_placeholder_not_the_value(db):
    row = _run(db, _policy(email=MaskStyle.REDACT))
    assert row["email"] == "***"
    assert RAW_EMAIL not in str(row)


def test_null_returns_nothing_at_all(db):
    assert _run(db, _policy(email=MaskStyle.NULL))["email"] is None


def test_last4_returns_only_the_last_four_characters(db):
    row = _run(db, _policy(card=MaskStyle.LAST4))
    assert row["card"] == "****1234"
    assert RAW_CARD not in str(row)


def test_hash_returns_the_sha256_digest_of_the_value(db):
    """The one dialect where HASH is executed, not merely composed.

    Determinism is the point of the style: equality joins and
    COUNT(DISTINCT ...) keep working on the hash while the raw value is hidden.
    """
    row = _run(db, _policy(email=MaskStyle.HASH))
    assert row["email"] == hashlib.sha256(RAW_EMAIL.encode()).hexdigest()
    assert RAW_EMAIL not in str(row)


def test_hash_is_deterministic_so_equality_still_works(db):
    db.execute("INSERT INTO main.customers VALUES (2, ?, 'x')", [RAW_EMAIL])
    sql = DuckDBConnector({"database": ":memory:"}).apply_access_policy(
        CUSTOMERS, _policy(email=MaskStyle.HASH), COLUMNS
    )
    hashes = {row[1] for row in db.execute(sql).fetchall()}
    assert len(hashes) == 1  # two rows, one raw value, one hash


def test_hash_of_a_numeric_column_does_not_error(db):
    row = _run(db, _policy(id=MaskStyle.HASH))
    assert row["id"] == hashlib.sha256(b"1").hexdigest()


def test_last4_of_a_numeric_column_does_not_error(db):
    assert _run(db, _policy(id=MaskStyle.LAST4))["id"] == "****1"


def test_a_masked_column_keeps_its_name_so_joins_still_resolve(db):
    assert set(_run(db, _policy(email=MaskStyle.REDACT))) == {"id", "email", "card"}


def test_an_unmasked_column_is_untouched(db):
    assert _run(db, _policy(email=MaskStyle.REDACT))["card"] == RAW_CARD


def test_every_mask_at_once(db):
    row = _run(db, _policy(email=MaskStyle.HASH, card=MaskStyle.LAST4, id=MaskStyle.NULL))
    assert row["id"] is None
    assert row["email"] == hashlib.sha256(RAW_EMAIL.encode()).hexdigest()
    assert row["card"] == "****1234"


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


def test_this_dialect_used_to_refuse_every_masked_read(db):
    """The widening this card ships, stated as a test.

    Before DuckDB declared its styles, `resolve_read_scope` refused any masked
    policy on it — the whole read, not just the column. It now answers.
    """
    assert _run(db, _policy(email=MaskStyle.REDACT))["email"] == "***"
