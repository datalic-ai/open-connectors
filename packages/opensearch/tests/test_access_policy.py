"""OpenSearch SupportsAccessPolicy — native scope composed from an AccessPolicy.

No live cluster: ``apply_access_policy`` is a pure scope builder, so these
tests assert on the emitted ``{"filter": [...], "source_includes": [...]}``
shape. The guarantees pinned here:

- a denied field NEVER appears in ``source_includes`` (column mask, inclusion
  only), and the includes list preserves the available-columns order;
- every policy row filter is parsed into one Query DSL clause under
  ``filter`` (AND semantics come from ``bool.filter`` at execute time);
- a denied read, a fully-masked object, a masked ``_id`` (hit metadata the
  ``_source`` mask cannot suppress), and a masked child under a visible
  parent path all raise AccessDenied instead of emitting a scope
  (fail-closed);
- a non-JSON or non-object row filter is refused, not silently dropped
  (fail-closed);
- a ":subject"-templated filter binds the per-request subject as a string
  value at any nesting depth; a templated filter with no (safe) subject is
  refused, ":subject_kind" lookalikes are untouched, and non-templated
  filters pass through byte-for-byte.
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
from datalic_opensearch.connector import OpenSearchConnector


ORDERS = ObjectRef(database="cluster", name="orders")  # OpenSearch has no schema
FIELDS = ["_id", "name", "email", "ssn", "score"]


def _connector() -> OpenSearchConnector:
    return OpenSearchConnector({})


def _policy(**kwargs) -> AccessPolicy:
    return AccessPolicy(
        objects={ORDERS: ObjectPolicy(permission=Permission.READ, **kwargs)}
    )


def test_connector_satisfies_the_protocol():
    assert isinstance(_connector(), SupportsAccessPolicy)


# ── Column mask (source_includes) ────────────────────────────────────────


def test_denied_field_never_appears_in_source_includes():
    scope = _connector().apply_access_policy(
        ORDERS, _policy(deny_columns=frozenset({"ssn"})), FIELDS
    )
    assert "ssn" not in scope["source_includes"]
    assert scope["source_includes"] == ["_id", "name", "email", "score"]


def test_allow_list_includes_only_allowed_fields_in_available_order():
    scope = _connector().apply_access_policy(
        ORDERS, _policy(allow_columns=frozenset({"_id", "score", "name"})), FIELDS
    )
    # Order comes from available_columns, not the allow set.
    assert scope["source_includes"] == ["_id", "name", "score"]
    assert "email" not in scope["source_includes"]
    assert "ssn" not in scope["source_includes"]


def test_no_filters_yields_empty_filter_list_and_full_mask():
    scope = _connector().apply_access_policy(ORDERS, _policy(), FIELDS)
    assert scope == {"filter": [], "source_includes": FIELDS}


def test_denied_read_raises_instead_of_emitting_a_scope():
    policy = AccessPolicy(
        objects={ORDERS: ObjectPolicy(permission=Permission.NONE)}
    )
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(ORDERS, policy, FIELDS)


def test_unlisted_object_is_denied_by_default():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ObjectRef(database="cluster", name="other"), _policy(), FIELDS
        )


def test_fully_masked_object_is_refused():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ORDERS, _policy(deny_columns=frozenset(FIELDS)), FIELDS
        )


def test_masked_id_is_refused_because_hit_metadata_escapes_source():
    # _id rides on every hit outside _source (and the driver attaches it to
    # each row), so a mask that denies it cannot be enforced natively.
    with pytest.raises(AccessDenied, match="_id"):
        _connector().apply_access_policy(
            ORDERS, _policy(allow_columns=frozenset({"name", "score"})), FIELDS
        )


def test_masked_child_under_visible_parent_path_is_refused():
    # Including the visible parent object in _source would return the masked
    # nested field inside it — refuse rather than leak.
    fields = ["_id", "user", "user.name", "user.ssn"]
    with pytest.raises(AccessDenied, match="user.ssn"):
        _connector().apply_access_policy(
            ORDERS, _policy(deny_columns=frozenset({"user.ssn"})), fields
        )


def test_masked_child_with_masked_parent_is_fine():
    # When the parent path is masked along with the child, nothing visible
    # can leak the child — the scope is emitted with the surviving leaves.
    fields = ["_id", "user", "user.name", "user.ssn", "score"]
    scope = _connector().apply_access_policy(
        ORDERS,
        _policy(deny_columns=frozenset({"user", "user.ssn"})),
        fields,
    )
    assert scope["source_includes"] == ["_id", "user.name", "score"]


def test_dot_prefix_check_is_path_aware_not_string_prefix():
    # "user" is NOT an ancestor of "username" — only a '.'-delimited child
    # counts, so this mask is enforceable.
    fields = ["_id", "user", "username"]
    scope = _connector().apply_access_policy(
        ORDERS, _policy(deny_columns=frozenset({"username"})), fields
    )
    assert scope["source_includes"] == ["_id", "user"]


# ── Row filters (Query DSL clauses) ──────────────────────────────────────


def test_row_filter_becomes_a_parsed_query_clause():
    scope = _connector().apply_access_policy(
        ORDERS,
        _policy(row_filters=('{"term": {"tenant_id": "acme"}}',)),
        FIELDS,
    )
    assert scope["filter"] == [{"term": {"tenant_id": "acme"}}]


def test_multiple_row_filters_all_present_in_order():
    scope = _connector().apply_access_policy(
        ORDERS,
        _policy(
            row_filters=(
                '{"term": {"tenant_id": "acme"}}',
                '{"range": {"created": {"gte": "2026-01-01"}}}',
            )
        ),
        FIELDS,
    )
    # Every filter survives — execute_scoped puts them under bool.filter,
    # which is AND semantics, so none can widen another.
    assert scope["filter"] == [
        {"term": {"tenant_id": "acme"}},
        {"range": {"created": {"gte": "2026-01-01"}}},
    ]


def test_non_json_row_filter_is_refused_not_dropped():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ORDERS, _policy(row_filters=("tenant_id = 42",)), FIELDS
        )


def test_non_object_json_row_filter_is_refused():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ORDERS, _policy(row_filters=('["term"]',)), FIELDS
        )


# ── Subject-templated row filters (":subject" binding) ───────────────────


def test_subject_template_binds_the_request_subject():
    scope = _connector().apply_access_policy(
        ORDERS,
        _policy(row_filters=('{"term": {"tenant_id": ":subject"}}',)),
        FIELDS,
        subject="acme-42",
    )
    assert scope["filter"] == [{"term": {"tenant_id": "acme-42"}}]


def test_subject_binds_at_any_nesting_depth():
    # The placeholder can sit inside bool/should/terms lists — the binding
    # walks dicts AND lists, so every occurrence is bound.
    scope = _connector().apply_access_policy(
        ORDERS,
        _policy(
            row_filters=(
                '{"bool": {"should": ['
                '{"term": {"tenant_id": ":subject"}}, '
                '{"terms": {"shared_with": [":subject", "everyone"]}}'
                '], "minimum_should_match": 1}}',
            )
        ),
        FIELDS,
        subject="acme-7",
    )
    assert scope["filter"] == [
        {
            "bool": {
                "should": [
                    {"term": {"tenant_id": "acme-7"}},
                    {"terms": {"shared_with": ["acme-7", "everyone"]}},
                ],
                "minimum_should_match": 1,
            }
        }
    ]


def test_templated_filter_without_subject_is_refused():
    # Fail-closed: running the template unbound (or dropping the filter)
    # would widen access — no scope may be emitted.
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ORDERS,
            _policy(row_filters=('{"term": {"tenant_id": ":subject"}}',)),
            FIELDS,
        )


def test_unsafe_subject_is_refused_never_escaped():
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            ORDERS,
            _policy(row_filters=('{"term": {"tenant_id": ":subject"}}',)),
            FIELDS,
            subject='42" , "admin": true',
        )


def test_placeholder_lookalike_value_is_not_substituted():
    # ":subject_kind" is a different token — value substitution is exact-match
    # on the whole string, and the requires-subject gate is whole-token too,
    # so this filter neither needs nor receives a subject.
    filters = ('{"term": {"kind": ":subject_kind"}}',)
    without = _connector().apply_access_policy(
        ORDERS, _policy(row_filters=filters), FIELDS
    )
    with_subject = _connector().apply_access_policy(
        ORDERS, _policy(row_filters=filters), FIELDS, subject="42"
    )
    assert (
        without["filter"]
        == with_subject["filter"]
        == [{"term": {"kind": ":subject_kind"}}]
    )


def test_non_templated_filters_are_unchanged_with_or_without_subject():
    # Pin: subject binding must not perturb a filter that carries no
    # placeholder — same emitted clause whether a subject is passed or not.
    filters = ('{"term": {"tenant_id": 42}}',)
    without = _connector().apply_access_policy(
        ORDERS, _policy(row_filters=filters), FIELDS
    )
    with_subject = _connector().apply_access_policy(
        ORDERS, _policy(row_filters=filters), FIELDS, subject="ignored"
    )
    assert (
        without["filter"]
        == with_subject["filter"]
        == [{"term": {"tenant_id": 42}}]
    )


def test_a_key_named_subject_placeholder_is_never_touched():
    # Only string VALUES are substituted — a field literally named ":subject"
    # keeps its name. (The raw text does contain the placeholder token, so
    # the gate demands a subject; the binding still leaves the key alone.)
    scope = _connector().apply_access_policy(
        ORDERS,
        _policy(row_filters=('{"term": {":subject": "x"}}',)),
        FIELDS,
        subject="42",
    )
    assert scope["filter"] == [{"term": {":subject": "x"}}]


def test_subject_is_bound_as_a_string_not_coerced_to_number():
    # Pin current behavior: the subject is the verified token's string form
    # and binds as a STRING. An index with numeric tenant ids needs
    # string-typed ids or a filter written around that.
    scope = _connector().apply_access_policy(
        ORDERS,
        _policy(row_filters=('{"term": {"tenant_id": ":subject"}}',)),
        FIELDS,
        subject="42",
    )
    bound = scope["filter"][0]["term"]["tenant_id"]
    assert bound == "42" and isinstance(bound, str)
    assert bound != 42


def test_governed_denied_namespaces_are_declared_and_refused():
    """The dialect declares its system namespaces for the governed exec
    path's shared refusal. System catalogs are never in the driver's
    object listing, so the governed object scan alone cannot block
    them — a query touching only these would otherwise run unscoped and
    could reveal objects the access policy hides."""
    import pytest as _pytest

    from datalic_db_core import AccessDenied, assert_no_denied_namespaces

    from datalic_opensearch.access_policy import (
        GOVERNED_DENIED_NAMESPACES,
        OpenSearchAccessPolicyMixin,
    )

    assert OpenSearchAccessPolicyMixin.governed_denied_namespaces == GOVERNED_DENIED_NAMESPACES
    assert len(GOVERNED_DENIED_NAMESPACES) > 0
    with _pytest.raises(AccessDenied):
        assert_no_denied_namespaces("GET /.opendistro_security/_search", GOVERNED_DENIED_NAMESPACES)
