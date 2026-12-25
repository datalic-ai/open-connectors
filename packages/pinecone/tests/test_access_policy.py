"""apply_access_policy: scope composition, subject binding, fail-closed refusals."""

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectPolicy,
    ObjectRef,
    Permission,
)
from datalic_pinecone import PineconeConnector

OBJ = ObjectRef(database="pinecone", name="products")
NS_OBJ = ObjectRef(database="pinecone", name="articles", schema="products")
COLUMNS = ["id", "score", "brand", "price", "tenant_id"]


def _conn():
    return PineconeConnector({"api_key": "k"})


def _policy(obj=OBJ, **kwargs):
    return AccessPolicy(objects={obj: ObjectPolicy(**kwargs)})


class TestScopeComposition:
    def test_row_filters_become_clause_list(self):
        policy = _policy(
            permission=Permission.READ,
            row_filters=('{"tenant_id": {"$eq": "t1"}}',),
        )
        scope = _conn().apply_access_policy(OBJ, policy, COLUMNS)
        assert scope["filter"] == [{"tenant_id": {"$eq": "t1"}}]
        assert set(scope["visible_fields"]) == set(COLUMNS)

    def test_column_mask_becomes_visible_fields(self):
        policy = _policy(
            permission=Permission.READ,
            allow_columns=frozenset({"id", "brand"}),
        )
        scope = _conn().apply_access_policy(OBJ, policy, COLUMNS)
        assert set(scope["visible_fields"]) == {"id", "brand"}

    def test_namespace_entry_scopes_independently(self):
        policy = _policy(obj=NS_OBJ, permission=Permission.READ)
        scope = _conn().apply_access_policy(NS_OBJ, policy, COLUMNS)
        assert scope["visible_fields"]


class TestSubjectBinding:
    def test_subject_bound_structurally(self):
        policy = _policy(
            permission=Permission.READ,
            row_filters=('{"tenant_id": {"$eq": ":subject"}}',),
        )
        scope = _conn().apply_access_policy(OBJ, policy, COLUMNS, subject="t-42")
        assert scope["filter"] == [{"tenant_id": {"$eq": "t-42"}}]

    def test_templated_filter_without_subject_refused(self):
        policy = _policy(
            permission=Permission.READ,
            row_filters=('{"tenant_id": {"$eq": ":subject"}}',),
        )
        with pytest.raises(AccessDenied, match="no subject"):
            _conn().apply_access_policy(OBJ, policy, COLUMNS)

    def test_keys_never_substituted(self):
        policy = _policy(
            permission=Permission.READ,
            row_filters=('{":subject": {"$eq": "x"}}',),
        )
        # The placeholder appears as a KEY: the shared gate sees a template,
        # so a subject is required — but binding must leave the key alone.
        scope = _conn().apply_access_policy(OBJ, policy, COLUMNS, subject="t-1")
        assert scope["filter"] == [{":subject": {"$eq": "x"}}]


class TestFailClosed:
    def test_denied_read_refused(self):
        policy = _policy(permission=Permission.NONE)
        with pytest.raises(AccessDenied):
            _conn().apply_access_policy(OBJ, policy, COLUMNS)

    def test_fully_masked_object_refused(self):
        policy = _policy(
            permission=Permission.READ, allow_columns=frozenset()
        )
        with pytest.raises(AccessDenied):
            _conn().apply_access_policy(OBJ, policy, COLUMNS)

    def test_masking_id_refused(self):
        # Every Pinecone read is id-addressed; the driver cannot suppress the
        # record id, so a policy masking it must refuse, not half-enforce.
        policy = _policy(
            permission=Permission.READ,
            allow_columns=frozenset({"brand", "price"}),
            deny_columns=frozenset({"id"}),
        )
        with pytest.raises(AccessDenied, match="cannot suppress"):
            _conn().apply_access_policy(OBJ, policy, COLUMNS)

    def test_non_json_row_filter_refused(self):
        policy = _policy(
            permission=Permission.READ,
            row_filters=("tenant_id = 't1'",),
        )
        with pytest.raises(AccessDenied, match="not valid JSON"):
            _conn().apply_access_policy(OBJ, policy, COLUMNS)

    def test_non_object_row_filter_refused(self):
        policy = _policy(
            permission=Permission.READ,
            row_filters=('["not", "an", "object"]',),
        )
        with pytest.raises(AccessDenied, match="must decode"):
            _conn().apply_access_policy(OBJ, policy, COLUMNS)
