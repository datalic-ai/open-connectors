"""row_get — case-tolerant catalog result-row access.

Pins that handlers can read a column regardless of the case the driver returns
it in (the bug class that emptied MySQL's object tree: KeyError 'schema_name'
when the server returned SCHEMA_NAME).
"""

import pytest

from datalic_db_core import row_get


def test_exact_match_fast_path():
    assert row_get({"table_name": "orders"}, "table_name") == "orders"


def test_uppercase_match():
    assert row_get({"SCHEMA_NAME": "shop"}, "schema_name") == "shop"


def test_mixed_case_match():
    assert row_get({"Routine_Name": "f"}, "routine_name") == "f"


def test_first_present_candidate_wins():
    assert row_get({"NAME": "a"}, "label", "name") == "a"


def test_default_when_absent():
    assert row_get({"name": "x"}, "missing", default=None) is None


def test_missing_without_default_raises_with_context():
    with pytest.raises(KeyError, match="available columns"):
        row_get({"a": 1, "b": 2}, "schema_name")
