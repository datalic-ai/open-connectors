"""apply_access_policy: policy row filters compile to a Milvus expression
through the injection-safe compiler, the column mask survives, partition
grants become an allow-list, and every inexpressible shape refuses."""

from __future__ import annotations

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectPolicy,
    ObjectRef,
    Permission,
)

from tests.conftest import make_connector


COLLECTION = ObjectRef(database="default", name="articles", schema=None)
COLUMNS = ["article_id", "title", "topic", "year", "featured", "embedding"]


def policy_with(grant: ObjectPolicy, extra_objects=None) -> AccessPolicy:
    objects = {COLLECTION: grant}
    objects.update(extra_objects or {})
    return AccessPolicy(objects=objects)


def test_scope_shape_with_filter_and_mask():
    connector = make_connector()
    scope = connector.apply_access_policy(
        COLLECTION,
        policy_with(ObjectPolicy(
            permission=Permission.READ,
            allow_columns=frozenset({"article_id", "topic", "year"}),
            row_filters=('{"topic": {"$eq": "storage"}}',),
        )),
        COLUMNS,
    )
    assert scope["expr"] == 'topic == "storage"'
    assert scope["fields"] == ["article_id", "topic", "year"]
    assert scope["partitions"] is None


def test_multiple_filters_and_merge():
    connector = make_connector()
    scope = connector.apply_access_policy(
        COLLECTION,
        policy_with(ObjectPolicy(
            permission=Permission.READ,
            row_filters=(
                '{"topic": {"$eq": "storage"}}',
                '{"year": {"$gte": 2024}}',
            ),
        )),
        COLUMNS,
    )
    assert scope["expr"] == '(topic == "storage") and (year >= 2024)'


def test_no_filters_means_none_expr():
    connector = make_connector()
    scope = connector.apply_access_policy(
        COLLECTION,
        policy_with(ObjectPolicy(permission=Permission.READ)),
        COLUMNS,
    )
    assert scope["expr"] is None
    assert scope["fields"] == COLUMNS


def test_denied_read_refuses():
    connector = make_connector()
    with pytest.raises(AccessDenied):
        connector.apply_access_policy(
            COLLECTION,
            policy_with(ObjectPolicy(permission=Permission.NONE)),
            COLUMNS,
        )


def test_fully_masked_object_refuses():
    connector = make_connector()
    with pytest.raises(AccessDenied):
        connector.apply_access_policy(
            COLLECTION,
            policy_with(ObjectPolicy(
                permission=Permission.READ,
                allow_columns=frozenset(),
            )),
            COLUMNS,
        )


def test_invalid_json_filter_refuses():
    connector = make_connector()
    with pytest.raises(AccessDenied, match="not valid JSON"):
        connector.apply_access_policy(
            COLLECTION,
            policy_with(ObjectPolicy(
                permission=Permission.READ,
                row_filters=("tenant_id = 't1'",),  # SQL, not JSON
            )),
            COLUMNS,
        )


def test_non_object_filter_refuses():
    connector = make_connector()
    with pytest.raises(AccessDenied, match="must decode to a structured"):
        connector.apply_access_policy(
            COLLECTION,
            policy_with(ObjectPolicy(
                permission=Permission.READ,
                row_filters=('["not", "a", "dict"]',),
            )),
            COLUMNS,
        )


def test_inexpressible_filter_refuses():
    """A filter the expression grammar cannot compile is refused, never
    dropped or passed through unchecked."""
    connector = make_connector()
    with pytest.raises(AccessDenied, match="cannot be expressed"):
        connector.apply_access_policy(
            COLLECTION,
            policy_with(ObjectPolicy(
                permission=Permission.READ,
                row_filters=('{"topic": {"$regex": ".*"}}',),
            )),
            COLUMNS,
        )


class TestSubjectBinding:
    TEMPLATED = ObjectPolicy(
        permission=Permission.READ,
        row_filters=('{"tenant_id": {"$eq": ":subject"}}',),
    )

    def test_subject_bound_as_literal(self):
        connector = make_connector()
        scope = connector.apply_access_policy(
            COLLECTION, policy_with(self.TEMPLATED),
            COLUMNS + ["tenant_id"], subject="tenant-42",
        )
        assert scope["expr"] == 'tenant_id == "tenant-42"'

    def test_missing_subject_refuses(self):
        connector = make_connector()
        with pytest.raises(AccessDenied, match="no subject"):
            connector.apply_access_policy(
                COLLECTION, policy_with(self.TEMPLATED),
                COLUMNS + ["tenant_id"],
            )

    def test_unsafe_subject_refuses(self):
        """A quote-carrying subject fails the shared allow-list before it
        could ever reach the expression compiler."""
        connector = make_connector()
        with pytest.raises(AccessDenied, match="not safe"):
            connector.apply_access_policy(
                COLLECTION, policy_with(self.TEMPLATED),
                COLUMNS + ["tenant_id"], subject='t1" or true',
            )


class TestPartitionGrain:
    def test_partition_allow_list(self):
        connector = make_connector()
        scope = connector.apply_access_policy(
            COLLECTION,
            policy_with(
                ObjectPolicy(permission=Permission.READ),
                extra_objects={
                    ObjectRef(database="default", schema="articles",
                              name="archive"): ObjectPolicy(
                        permission=Permission.READ),
                    ObjectRef(database="default", schema="articles",
                              name="staging"): ObjectPolicy(
                        permission=Permission.NONE),
                },
            ),
            COLUMNS,
        )
        assert scope["partitions"] == ["archive"]

    def test_partition_entries_none_readable_refuses(self):
        connector = make_connector()
        with pytest.raises(AccessDenied, match="none grants read"):
            connector.apply_access_policy(
                COLLECTION,
                policy_with(
                    ObjectPolicy(permission=Permission.READ),
                    extra_objects={
                        ObjectRef(database="default", schema="articles",
                                  name="archive"): ObjectPolicy(
                            permission=Permission.NONE),
                    },
                ),
                COLUMNS,
            )

    def test_other_collections_partitions_ignored(self):
        connector = make_connector()
        scope = connector.apply_access_policy(
            COLLECTION,
            policy_with(
                ObjectPolicy(permission=Permission.READ),
                extra_objects={
                    ObjectRef(database="default", schema="other_collection",
                              name="p1"): ObjectPolicy(
                        permission=Permission.READ),
                },
            ),
            COLUMNS,
        )
        assert scope["partitions"] is None
