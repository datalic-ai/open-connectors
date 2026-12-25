"""Tests for the constraint-inspection protocol (SupportsConstraints)."""

import pytest

from datalic_db_core import (
    CONSTRAINT_CHECK,
    CONSTRAINT_FOREIGN_KEY,
    CONSTRAINT_KINDS,
    CONSTRAINT_PRIMARY_KEY,
    CONSTRAINT_UNIQUE,
    ConstraintInfo,
    SupportsConstraints,
)


class _MockConstraintLister:
    async def get_constraints(self, table, schema=None):
        return [
            ConstraintInfo(name=f"{table}_pkey", kind=CONSTRAINT_PRIMARY_KEY,
                           table=table, columns=["id"]),
            ConstraintInfo(name=f"{table}_customer_fk", kind=CONSTRAINT_FOREIGN_KEY,
                           table=table, columns=["customer_id"],
                           referenced_table="customers", referenced_columns=["id"],
                           on_delete="CASCADE"),
        ]


class _NotAConstraintLister:
    async def get_indexes(self, table, schema=None):
        return []


def test_isinstance_gate_recognizes_implementer():
    assert isinstance(_MockConstraintLister(), SupportsConstraints)


def test_isinstance_gate_excludes_non_implementer():
    # An index lister is not a constraint lister — the gates are independent so
    # the UI can offer one affordance without the other.
    assert not isinstance(_NotAConstraintLister(), SupportsConstraints)


def test_constraint_kinds_vocabulary_is_the_four_relational_kinds():
    assert CONSTRAINT_KINDS == (
        CONSTRAINT_PRIMARY_KEY, CONSTRAINT_FOREIGN_KEY,
        CONSTRAINT_UNIQUE, CONSTRAINT_CHECK,
    )


@pytest.mark.asyncio
async def test_get_constraints_returns_typed_constraints():
    cons = await _MockConstraintLister().get_constraints("orders")
    assert {c.kind for c in cons} == {CONSTRAINT_PRIMARY_KEY, CONSTRAINT_FOREIGN_KEY}
    fk = next(c for c in cons if c.kind == CONSTRAINT_FOREIGN_KEY)
    assert fk.referenced_table == "customers"
    assert fk.referenced_columns == ["id"]
    assert fk.on_delete == "CASCADE"


def test_constraintinfo_lists_default_to_empty_per_instance():
    a, b = ConstraintInfo("x", CONSTRAINT_UNIQUE), ConstraintInfo("y", CONSTRAINT_UNIQUE)
    a.columns.append("email")
    assert b.columns == []  # each instance gets its own list, no shared mutable default
