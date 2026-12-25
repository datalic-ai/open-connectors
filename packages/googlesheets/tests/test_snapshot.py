"""Header detection and column typing — pure functions over cell rows."""

from __future__ import annotations

import datetime as dt

import pytest

from datalic_googlesheets.snapshot import (
    column_letter,
    detect_header,
    infer_column_type,
    to_arrow,
    type_sheet,
)


def test_header_detected_over_typed_rows():
    rows = [["SKU", "Units", "Price"], ["T-1", 3, 349.0], ["P-2", 1, 189.5]]
    assert detect_header(rows) == 0


def test_header_after_blank_and_title_rows_is_found():
    rows = [[], ["", ""], ["Store", "Revenue"], ["Boulder", 1200], ["Portland", 900]]
    assert detect_header(rows) == 2


def test_numeric_first_row_is_not_a_header():
    assert detect_header([[1, 2], [3, 4]]) is None
    assert detect_header([["2024", "2025"], [1, 2]]) is None


def test_duplicate_labels_still_form_a_header():
    assert detect_header([["a", "a"], [1, 2]]) == 0


def test_narrow_title_row_is_skipped():
    assert detect_header([["Report"], ["x", "y", "z"], [1, 2, 3]]) == 1


def test_text_only_rows_without_full_labels_have_no_header():
    assert detect_header([["Boulder", ""], ["Portland", "west"]]) is None


def test_all_text_list_with_labels():
    rows = [["City", "Region"], ["Boulder", "west"], ["Burlington", "east"]]
    assert detect_header(rows) == 0


def test_empty_sheet():
    assert detect_header([]) is None
    t = type_sheet([])
    assert t.columns == [] and t.rows == []


@pytest.mark.parametrize("values,expected", [
    ([True, False, None], "BOOLEAN"),
    ([1, 2, 3.0], "BIGINT"),
    ([1, 2.5], "DOUBLE"),
    (["2024-01-31", "2024-02-01", ""], "DATE"),
    (["1/31/2024", "2/1/2024"], "DATE"),
    (["2024-01-31 10:00:00", "2024-02-01"], "TIMESTAMP"),
    ([1, "N/A"], "VARCHAR"),
    ([True, 1], "VARCHAR"),
    ([None, ""], "VARCHAR"),
])
def test_infer_column_type(values, expected):
    assert infer_column_type(values) == expected


def test_type_sheet_builds_typed_rows_and_names():
    rows = [
        ["Order", "Date", "", "Amount", "Amount"],
        [1001, "2024-03-01", "x", 349, 1],
        [],
        [1002, "2024-03-02", "", 189.5],
    ]
    t = type_sheet(rows)
    assert t.header_row == 1
    assert t.columns == ["Order", "Date", "C", "Amount", "Amount_2"]
    assert t.types == ["BIGINT", "DATE", "VARCHAR", "DOUBLE", "BIGINT"]
    assert t.rows[0][1] == dt.date(2024, 3, 1)
    assert t.rows[1][4] is None and len(t.rows) == 2
    tbl = to_arrow(t)
    assert tbl.num_rows == 2 and str(tbl.schema.field("Date").type) == "date32[day]"


def test_explicit_header_row_and_none():
    rows = [["junk"], ["a", "b"], [1, 2]]
    assert type_sheet(rows, header_row=2).columns == ["a", "b"]
    assert type_sheet(rows, header_row="none").columns == ["A", "B"]


def test_unknown_header_row_raises():
    with pytest.raises(ValueError, match="header_row"):
        type_sheet([["a"]], header_row="sometimes")
    with pytest.raises(ValueError):
        type_sheet([["a"]], header_row=True)


def test_column_letter():
    assert [column_letter(i) for i in (0, 25, 26, 701)] == ["A", "Z", "AA", "ZZ"]
