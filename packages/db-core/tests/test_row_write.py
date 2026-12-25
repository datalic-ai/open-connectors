"""Tests for the editable-grid row-write protocol (SupportsRowWrite)."""

import pytest

from datalic_db_core import (
    ROW_WRITE_DELETE,
    ROW_WRITE_INSERT,
    ROW_WRITE_KINDS,
    ROW_WRITE_UPDATE,
    RowEdit,
    RowWritePreview,
    SupportsRowWrite,
)


class _MockRowWriter:
    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return RowWritePreview(sql="UPDATE t SET a=$1 WHERE id=$2", params=[1, 5],
                               kind=edit.kind, table=edit.table)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        return 1


class _NotARowWriter:
    async def read_rows(self, table, limit, offset=0, order_by=None, order_dir="asc"):
        return None


def test_isinstance_gate_recognizes_implementer():
    assert isinstance(_MockRowWriter(), SupportsRowWrite)


def test_isinstance_gate_excludes_non_implementer():
    # A row reader is not a row writer — the editable-grid affordance gates
    # independently of the read-only browse path.
    assert not isinstance(_NotARowWriter(), SupportsRowWrite)


def test_row_write_kinds_vocabulary():
    assert ROW_WRITE_KINDS == (ROW_WRITE_UPDATE, ROW_WRITE_INSERT, ROW_WRITE_DELETE)


def test_rowedit_dicts_default_per_instance():
    a = RowEdit(table="t", kind=ROW_WRITE_UPDATE)
    b = RowEdit(table="t", kind=ROW_WRITE_UPDATE)
    a.pk["id"] = 1
    assert b.pk == {} and a.values == {}  # no shared mutable defaults


@pytest.mark.asyncio
async def test_preview_then_apply():
    w = _MockRowWriter()
    edit = RowEdit(table="users", kind=ROW_WRITE_UPDATE, pk={"id": 5}, values={"a": 1})
    pv = await w.preview_row_edit(edit)
    assert pv.params == [1, 5] and pv.kind == ROW_WRITE_UPDATE and pv.table == "users"
    assert await w.apply_row_edit(edit) == 1
