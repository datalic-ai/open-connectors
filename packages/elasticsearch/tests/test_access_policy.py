"""Elasticsearch SupportsAccessPolicy — native scope from an AccessPolicy.

No live cluster: ``apply_access_policy`` is a pure scope builder, so these
tests assert on the emitted scope document
(``{"filter": [clauses...], "source_includes": [fields...]}``):

- a denied field NEVER appears in ``source_includes`` (column mask);
- every policy row filter lands in the ``filter`` list, whose ``bool.filter``
  consumption is AND semantics (row filter);
- a denied read raises AccessDenied instead of emitting a scope (fail closed);
- a non-JSON / non-object row filter is refused, not silently dropped;
- a policy that masks ``_id`` is refused — execute() returns ``_id`` as hit
  metadata outside ``_source``, so the mask cannot suppress it;
- a ":subject"-templated filter binds the per-request subject as a string
  value at any nesting depth; a templated filter with no (safe) subject is
  refused, and non-templated filters pass through byte-for-byte.
"""

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    Action,
    ObjectPolicy,
    ObjectRef,
    Permission,
    SupportsAccessPolicy,
)
from datalic_elasticsearch import ElasticsearchConnector


# Elasticsearch has no logical schema — an index is a top-level name.
ORDERS = ObjectRef(database="es-cluster", name="orders")
FIELDS = ["_id", "name", "email", "ssn", "score"]


def _connector() -> ElasticsearchConnector:
    return ElasticsearchConnector({"host": "localhost"})


def _policy(**kwargs) -> AccessPolicy:
    return AccessPolicy(
        objects={ORDERS: ObjectPolicy(permission=Permission.READ, **kwargs)}
    )


def test_connector_satisfies_the_protocol():
    assert isinstance(_connector(), SupportsAccessPolicy)


# --- Column mask (_source inclusion list) ---


def test_denied_field_never_appears_in_source_includes():
    scope = _connector().apply_access_policy(
        ORDERS, _policy(deny_columns=frozenset({"ssn"})), FIELDS
    )
    assert "ssn" not in scope["source_includes"]
    assert scope["source_includes"] == ["_id", "name", "email", "score"]


def test_allow_list_includes_only_allowed_fields():
    scope = _connector().apply_access_policy(
        ORDERS,
        _policy(allow_columns=frozenset({"_id", "name", "score"})),
        FIELDS,
    )
    assert scope["source_includes"] == ["_id", "name", "score"]
    assert "email" not in scope["source_includes"]
    assert "ssn" not in scope["source_includes"]


def test_no_row_filters_yields_empty_filter_list_with_mask():
    scope = _connector().apply_access_policy(
        ORDERS, _policy(deny_columns=frozenset({"ssn"})), FIELDS
    )
    assert scope["filter"] == []


def test_masked_id_is_refused_not_half_enforced():
    """execute() copies hit-metadata _id into every row from outside
    _source, so a policy that masks _id cannot be enforced by the
    inclusion list — the scope must be refused, never emitted leaky."""
    with pytest.raises(AccessDenied, match="_id"):
        _connector().apply_access_policy(
            ORDERS, _policy(deny_columns=frozenset({"_id"})), FIELDS
        )


# --- Row filters (bool.filter clauses) ---


def test_row_filter_becomes_filter_clause():
    scope = _connector().apply_access_policy(
        ORDERS,
        _policy(row_filters=('{"term": {"tenant_id": "t-1"}}',)),
        FIELDS,
    )
    assert scope["filter"] == [{"term": {"tenant_id": "t-1"}}]


def test_multiple_row_filters_all_land_in_the_filter_list():
    scope = _connector().apply_access_policy(
        ORDERS,
        _policy(
            row_filters=(
                '{"term": {"tenant_id": "t-1"}}',
                '{"range": {"score": {"gte": 10}}}',
            )
        ),
        FIELDS,
    )
    # bool.filter AND-joins its clauses — both must be present, in order.
    assert scope["filter"] == [
        {"term": {"tenant_id": "t-1"}},
        {"range": {"score": {"gte": 10}}},
    ]


def test_non_json_row_filter_is_refused_not_dropped():
    with pytest.raises(AccessDenied, match="fail closed"):
        _connector().apply_access_policy(
            ORDERS, _policy(row_filters=("tenant_id = 42",)), FIELDS
        )


def test_non_object_row_filter_is_refused():
    with pytest.raises(AccessDenied, match="fail closed"):
        _connector().apply_access_policy(
            ORDERS, _policy(row_filters=('["term", "x"]',)), FIELDS
        )


# --- Fail-closed denials ---


def test_denied_read_raises_and_emits_no_scope():
    policy = AccessPolicy(
        objects={ORDERS: ObjectPolicy(permission=Permission.NONE)}
    )
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, policy, FIELDS)


def test_unlisted_index_is_denied_by_default():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ObjectRef(database="es-cluster", name="other"),
            _policy(),
            FIELDS,
        )


def test_fully_masked_index_raises():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ORDERS, _policy(deny_columns=frozenset(FIELDS)), FIELDS
        )


def test_write_action_denied_when_only_read_granted():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ORDERS, _policy(), FIELDS, action=Action.WRITE
        )


# --- Subject binding ---


TEMPLATED = _policy(row_filters=('{"term": {"tenant_id": ":subject"}}',))


def test_subject_template_binds_the_request_subject():
    scope = _connector().apply_access_policy(
        ORDERS, TEMPLATED, FIELDS, subject="tenant-42"
    )
    assert scope["filter"] == [{"term": {"tenant_id": "tenant-42"}}]


def test_subject_binds_at_any_nesting_depth():
    policy = _policy(
        row_filters=(
            '{"bool": {"should": [{"term": {"tenant_id": ":subject"}},'
            ' {"term": {"owner": ":subject"}}], "minimum_should_match": 1}}',
        )
    )
    scope = _connector().apply_access_policy(
        ORDERS, policy, FIELDS, subject="t-9"
    )
    assert scope["filter"] == [
        {
            "bool": {
                "should": [
                    {"term": {"tenant_id": "t-9"}},
                    {"term": {"owner": "t-9"}},
                ],
                "minimum_should_match": 1,
            }
        }
    ]


def test_templated_filter_without_subject_is_refused():
    with pytest.raises(AccessDenied, match="subject"):
        _connector().apply_access_policy(ORDERS, TEMPLATED, FIELDS)


def test_unsafe_subject_is_refused_never_escaped():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ORDERS, TEMPLATED, FIELDS, subject='t" OR 1=1'
        )


def test_placeholder_lookalike_value_is_not_substituted():
    policy = _policy(
        row_filters=(
            '{"term": {"tenant_id": ":subject"}, '
            '"prefix": {"kind": ":subject_kind"}}',
        )
    )
    scope = _connector().apply_access_policy(
        ORDERS, policy, FIELDS, subject="t-1"
    )
    assert scope["filter"] == [
        {"term": {"tenant_id": "t-1"}, "prefix": {"kind": ":subject_kind"}}
    ]


def test_a_key_named_subject_placeholder_is_never_touched():
    policy = _policy(
        row_filters=('{"term": {":subject": ":subject"}}',)
    )
    scope = _connector().apply_access_policy(
        ORDERS, policy, FIELDS, subject="t-1"
    )
    # Only the VALUE is bound; the key stays byte-for-byte.
    assert scope["filter"] == [{"term": {":subject": "t-1"}}]


def test_non_templated_filters_are_unchanged_with_or_without_subject():
    raw = '{"term": {"status": "active"}}'
    for subject in (None, "t-1"):
        scope = _connector().apply_access_policy(
            ORDERS, _policy(row_filters=(raw,)), FIELDS, subject=subject
        )
        assert scope["filter"] == [{"term": {"status": "active"}}]


def test_governed_denied_namespaces_are_declared_and_refused():
    """The dialect declares its system namespaces for the governed exec
    path's shared refusal. System catalogs are never in the driver's
    object listing, so the governed object scan alone cannot block
    them — a query touching only these would otherwise run unscoped and
    could reveal objects the access policy hides."""
    import pytest as _pytest

    from datalic_db_core import AccessDenied, assert_no_denied_namespaces

    from datalic_elasticsearch.access_policy import (
        GOVERNED_DENIED_NAMESPACES,
        ElasticsearchAccessPolicyMixin,
    )

    assert ElasticsearchAccessPolicyMixin.governed_denied_namespaces == GOVERNED_DENIED_NAMESPACES
    assert len(GOVERNED_DENIED_NAMESPACES) > 0
    with _pytest.raises(AccessDenied):
        assert_no_denied_namespaces("GET /.security/_search", GOVERNED_DENIED_NAMESPACES)
