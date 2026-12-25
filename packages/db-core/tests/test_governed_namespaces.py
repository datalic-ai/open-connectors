"""The shared system-namespace refusal for governed connections.

Symptom that motivated this module: the governed object scan only sees
objects the driver lists, so a query touching ONLY a system catalog
(``pg_catalog``, ``information_schema``, Mongo ``admin``) ran unscoped
on a governed connection and could reveal every hidden object's name.
The refusal logic is defined once here; each driver declares its own
dialect's namespace list.
"""

from __future__ import annotations

import pytest

from datalic_db_core import AccessDenied, assert_no_denied_namespaces
from datalic_db_core.governed_namespaces import payload_text_form

PG_NAMESPACES = ("pg_catalog", "information_schema")


def test_referencing_a_denied_namespace_is_refused():
    with pytest.raises(AccessDenied) as e:
        assert_no_denied_namespaces(
            "SELECT * FROM pg_catalog.pg_tables", PG_NAMESPACES
        )
    assert "pg_catalog" in str(e.value)


def test_match_is_case_insensitive():
    with pytest.raises(AccessDenied):
        assert_no_denied_namespaces(
            "SELECT * FROM INFORMATION_SCHEMA.TABLES", PG_NAMESPACES
        )


def test_whole_word_only_no_substring_false_positives():
    # 'org_information_schema_notes' contains the token as a substring
    # but is a legitimate user object — word boundaries must hold.
    assert_no_denied_namespaces(
        "SELECT * FROM org_information_schema_notes", PG_NAMESPACES
    )
    assert_no_denied_namespaces("SELECT * FROM my_pg_catalog_copy", PG_NAMESPACES)


def test_quoted_references_still_match():
    with pytest.raises(AccessDenied):
        assert_no_denied_namespaces(
            'SELECT * FROM "pg_catalog"."pg_tables"', PG_NAMESPACES
        )


def test_structured_payloads_scan_their_serialization():
    pipeline = [{"$lookup": {"from": "admin.system.users"}}]
    with pytest.raises(AccessDenied):
        assert_no_denied_namespaces(pipeline, ("admin", "local", "config"))


def test_clean_payloads_pass():
    assert_no_denied_namespaces(
        "SELECT region, SUM(total) FROM orders GROUP BY region",
        PG_NAMESPACES,
    )
    assert_no_denied_namespaces([{"$match": {"region": "east"}}], ("admin",))


def test_empty_namespace_entries_are_ignored():
    assert_no_denied_namespaces("SELECT 1", ("", None and "" or ""))


def test_payload_text_form_shapes():
    assert payload_text_form("SELECT 1") == "SELECT 1"
    assert "match" in payload_text_form([{"$match": {}}])
    # Unserializable objects fall back to str() — the scan always has text.
    class Odd:
        def __repr__(self):
            return "odd-payload"
    assert "odd" in payload_text_form({("a",): Odd()})
