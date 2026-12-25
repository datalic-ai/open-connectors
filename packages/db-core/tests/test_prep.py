"""The in-database prep contract now lives in db-core.

These contracts (the result dataclasses, ``PrepMixin``, ``PrepOp``) used to live in
connector-lib. The per-DB connectors import them but most did not declare
connector-lib as a dependency, so a fresh install fell through an incomplete
import fallback and prep exploded at runtime with a bare ``NameError`` for a
result class. db-core is the base every connector already depends on, so hosting
the contracts here makes the import always resolve. These tests pin that the
contracts exist here and that the base mixin fails closed.
"""

from __future__ import annotations

import pytest

from datalic_db_core.prep import (
    PrepCommitResult,
    PrepDiffResult,
    PrepExecResult,
    PrepMixin,
    PrepNotSupportedError,
    PrepOp,
)


def test_prep_op_is_backend_agnostic_with_defaults():
    op = PrepOp(op="change_case", columns=["country"], params={"mode": "upper"})
    assert op.op == "change_case"
    assert op.columns == ["country"] and op.params == {"mode": "upper"}
    # defaults so an op with no columns/params still constructs
    assert PrepOp(op="trim").columns == [] and PrepOp(op="trim").params == {}


def test_result_dataclasses_construct():
    exec_r = PrepExecResult(table="t", ops_applied=2, rows_affected=5, duration_ms=1)
    assert exec_r.native_queries == [] and exec_r.warnings == []
    diff = PrepDiffResult(original_table="t", temp_table="t_tmp", sample_size=10,
                          rows_changed=3, columns_changed=["a"])
    assert diff.sample_diffs == []
    commit = PrepCommitResult(original_table="t", backup_table="t_bak")
    assert commit.success is True and commit.committed_at is not None


async def test_prep_mixin_base_fails_closed_on_every_method():
    """A connector that hasn't implemented prep must raise a clear typed error on
    each step — never silently no-op, and never a bare NameError."""
    mixin = PrepMixin()
    assert mixin.supports_prep() is False
    assert mixin.supported_prep_ops() == set()
    with pytest.raises(PrepNotSupportedError):
        await mixin.prep_copy("t", "t_tmp")
    with pytest.raises(PrepNotSupportedError):
        await mixin.prep_execute("t", [])
    with pytest.raises(PrepNotSupportedError):
        await mixin.prep_diff("t", "t_tmp")
    with pytest.raises(PrepNotSupportedError):
        await mixin.prep_commit("t", "t_tmp")
    with pytest.raises(PrepNotSupportedError):
        await mixin.prep_rollback("t_tmp")


