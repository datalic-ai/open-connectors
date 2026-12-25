"""Chroma SupportsAccessPolicy — native scope from an AccessPolicy.

No live server: ``apply_access_policy`` is a pure scope builder, so these
tests assert on the emitted scope document
(``{"where": <clause or None>, "fields": [names...]}``):

- a denied field NEVER appears in ``fields`` (column mask);
- policy row filters become Chroma where clauses, AND-combined via ``$and``
  so one filter can never widen another;
- a denied read raises AccessDenied instead of emitting a scope (fail closed);
- a non-JSON / non-object row filter is refused, not silently dropped;
- a policy that masks ``id`` is refused — Chroma returns the record id with
  every hit, outside metadata, so the mask cannot suppress it;
- a ":subject"-templated filter binds the per-request subject as a string
  value at any nesting depth; a templated filter with no subject is refused.
"""

from __future__ import annotations

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectPolicy,
    ObjectRef,
    Permission,
    SupportsAccessPolicy,
)

from tests.conftest import make_connector


ARTICLES = ObjectRef(database="default_database", name="articles")
FIELDS = ["id", "topic", "year", "tenant_id", "document"]


def _policy(**kwargs) -> AccessPolicy:
    return AccessPolicy(
        objects={ARTICLES: ObjectPolicy(permission=Permission.READ, **kwargs)}
    )


def test_connector_satisfies_the_protocol():
    assert isinstance(make_connector(), SupportsAccessPolicy)


# --- Column mask (visible-field list) ---


def test_denied_field_never_appears_in_fields():
    scope = make_connector().apply_access_policy(
        ARTICLES, _policy(deny_columns=frozenset({"tenant_id"})), FIELDS
    )
    assert "tenant_id" not in scope["fields"]
    assert scope["fields"] == ["id", "topic", "year", "document"]


def test_allow_list_includes_only_allowed_fields():
    scope = make_connector().apply_access_policy(
        ARTICLES, _policy(allow_columns=frozenset({"id", "topic"})), FIELDS
    )
    assert scope["fields"] == ["id", "topic"]


def test_masked_id_is_refused_not_half_enforced():
    """Chroma returns the record id with every hit, outside metadata — a
    field mask cannot suppress it, so the scope must be refused, never
    emitted leaky."""
    with pytest.raises(AccessDenied, match="id"):
        make_connector().apply_access_policy(
            ARTICLES, _policy(deny_columns=frozenset({"id"})), FIELDS
        )


# --- Row filters (where clauses) ---


def test_no_row_filters_yields_none_where_with_mask():
    scope = make_connector().apply_access_policy(
        ARTICLES, _policy(deny_columns=frozenset({"tenant_id"})), FIELDS
    )
    assert scope["where"] is None


def test_single_row_filter_becomes_bare_where_clause():
    """Chroma's $and needs two or more clauses — one filter passes bare."""
    scope = make_connector().apply_access_policy(
        ARTICLES,
        _policy(row_filters=('{"tenant_id": {"$eq": "t-1"}}',)),
        FIELDS,
    )
    assert scope["where"] == {"tenant_id": {"$eq": "t-1"}}


def test_multiple_row_filters_and_combined():
    scope = make_connector().apply_access_policy(
        ARTICLES,
        _policy(row_filters=(
            '{"tenant_id": {"$eq": "t-1"}}',
            '{"year": {"$gte": 2024}}',
        )),
        FIELDS,
    )
    assert scope["where"] == {"$and": [
        {"tenant_id": {"$eq": "t-1"}},
        {"year": {"$gte": 2024}},
    ]}


def test_non_json_row_filter_is_refused_not_dropped():
    with pytest.raises(AccessDenied, match="fail closed"):
        make_connector().apply_access_policy(
            ARTICLES, _policy(row_filters=("tenant_id = 42",)), FIELDS
        )


def test_non_object_row_filter_is_refused():
    with pytest.raises(AccessDenied, match="fail closed"):
        make_connector().apply_access_policy(
            ARTICLES, _policy(row_filters=('["not", "a", "clause"]',)), FIELDS
        )


# --- Denied read ---


def test_denied_read_raises_no_scope():
    policy = AccessPolicy(
        objects={ARTICLES: ObjectPolicy(permission=Permission.NONE)}
    )
    with pytest.raises(AccessDenied):
        make_connector().apply_access_policy(ARTICLES, policy, FIELDS)


# --- Subject binding ---


def test_templated_filter_binds_subject_as_string_value():
    scope = make_connector().apply_access_policy(
        ARTICLES,
        _policy(row_filters=('{"tenant_id": {"$eq": ":subject"}}',)),
        FIELDS,
        subject="t-42",
    )
    assert scope["where"] == {"tenant_id": {"$eq": "t-42"}}


def test_templated_filter_without_subject_is_refused():
    with pytest.raises(AccessDenied):
        make_connector().apply_access_policy(
            ARTICLES,
            _policy(row_filters=('{"tenant_id": {"$eq": ":subject"}}',)),
            FIELDS,
        )


def test_untemplated_filters_pass_through_unchanged_with_subject():
    scope = make_connector().apply_access_policy(
        ARTICLES,
        _policy(row_filters=('{"topic": {"$eq": "storage"}}',)),
        FIELDS,
        subject="t-42",
    )
    assert scope["where"] == {"topic": {"$eq": "storage"}}
