"""Neo4j SupportsAccessPolicy — native Cypher scoped read from an AccessPolicy.

No live DB: ``apply_access_policy`` is a pure scope builder, so these tests
assert on the emitted ``{"cypher", "params"}`` dict. The guarantees pinned:

- the RETURN projection names only the policy-visible properties and is
  never ``RETURN n`` (column mask);
- every structured row filter is AND-ed into the WHERE clause with its
  value bound as a parameter, never spliced as text (row filter);
- a ":subject"-templated filter binds the per-request subject as the
  ``$subject`` parameter; a templated filter with no (safe) subject is
  refused, and non-templated values pass through byte-for-byte;
- any filter outside the canonical {"property", "equals"} JSON form —
  including free-form Cypher text — is refused, not dropped (fail-closed);
- a denied read (or a fully-masked object) raises AccessDenied instead of
  emitting Cypher (fail-closed);
- labels and property names are backtick-quoted with backticks doubled so
  a hostile catalog name cannot escape its literal position.
"""

import pytest

from datalic_db_core import (
    AccessDenied,
    AccessPolicy,
    ObjectPolicy,
    ObjectRef,
    Permission,
    SupportsAccessPolicy,
)
from datalic_neo4j.connector import Neo4jConnector


CUSTOMER = ObjectRef(database="neo4j", name="Customer")  # Neo4j has no schema
PROPS = ["name", "email", "ssn", "score"]


def _connector() -> Neo4jConnector:
    return Neo4jConnector({"database": "neo4j"})


def _policy(**grant) -> AccessPolicy:
    return AccessPolicy(
        objects={CUSTOMER: ObjectPolicy(permission=Permission.READ, **grant)}
    )


def test_connector_satisfies_the_protocol():
    assert isinstance(_connector(), SupportsAccessPolicy)


def test_scope_shape_is_cypher_plus_params():
    scope = _connector().apply_access_policy(CUSTOMER, _policy(), PROPS)
    assert set(scope) == {"cypher", "params"}
    assert isinstance(scope["cypher"], str)
    assert isinstance(scope["params"], dict)


def test_unconstrained_read_projects_all_properties_never_the_node():
    scope = _connector().apply_access_policy(CUSTOMER, _policy(), PROPS)
    assert scope["cypher"] == (
        "MATCH (n:`Customer`) RETURN "
        "n.`name` AS `name`, n.`email` AS `email`, "
        "n.`ssn` AS `ssn`, n.`score` AS `score`"
    )
    assert scope["params"] == {}
    # The projection is explicit — returning the node would leak masked
    # properties on constrained reads, so the shape is pinned here too.
    assert "RETURN n," not in scope["cypher"]
    assert not scope["cypher"].rstrip().endswith("RETURN n")


def test_denied_property_never_appears_in_projection():
    policy = _policy(deny_columns=frozenset({"ssn"}))
    scope = _connector().apply_access_policy(CUSTOMER, policy, PROPS)
    assert "ssn" not in scope["cypher"]
    assert scope["cypher"].endswith(
        "RETURN n.`name` AS `name`, n.`email` AS `email`, n.`score` AS `score`"
    )


def test_allow_list_projects_only_allowed_properties():
    policy = _policy(allow_columns=frozenset({"name", "score"}))
    scope = _connector().apply_access_policy(CUSTOMER, policy, PROPS)
    assert "email" not in scope["cypher"]
    assert "ssn" not in scope["cypher"]
    assert scope["cypher"].endswith(
        "RETURN n.`name` AS `name`, n.`score` AS `score`"
    )


def test_structured_filter_composes_where_with_parameter_binding():
    policy = _policy(row_filters=('{"property": "region_key", "equals": "emea-1"}',))
    scope = _connector().apply_access_policy(CUSTOMER, policy, PROPS)
    assert scope["cypher"].startswith(
        "MATCH (n:`Customer`) WHERE n.`region_key` = $f0 RETURN "
    )
    # The comparison value rides as a parameter, never as Cypher text.
    assert "emea-1" not in scope["cypher"]
    assert scope["params"] == {"f0": "emea-1"}


def test_multiple_filters_are_anded():
    policy = _policy(
        row_filters=(
            '{"property": "tenant_id", "equals": ":subject"}',
            '{"property": "active", "equals": true}',
        )
    )
    scope = _connector().apply_access_policy(
        CUSTOMER, policy, PROPS, subject="acme-42"
    )
    assert (
        "WHERE n.`tenant_id` = $subject AND n.`active` = $f1" in scope["cypher"]
    )
    assert scope["params"] == {"subject": "acme-42", "f1": True}


def test_subject_template_binds_as_cypher_parameter():
    policy = _policy(row_filters=('{"property": "tenant_id", "equals": ":subject"}',))
    scope = _connector().apply_access_policy(
        CUSTOMER, policy, PROPS, subject="acme-42"
    )
    assert "n.`tenant_id` = $subject" in scope["cypher"]
    # The subject value never appears in the Cypher text — only in params.
    assert "acme-42" not in scope["cypher"]
    assert scope["params"] == {"subject": "acme-42"}


def test_subject_template_with_no_subject_is_refused():
    policy = _policy(row_filters=('{"property": "tenant_id", "equals": ":subject"}',))
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(CUSTOMER, policy, PROPS)


def test_unsafe_subject_is_refused_not_escaped():
    policy = _policy(row_filters=('{"property": "tenant_id", "equals": ":subject"}',))
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            CUSTOMER, policy, PROPS, subject="x' OR true // "
        )


def test_non_templated_value_passes_through_byte_for_byte():
    # ":subject_kind" is not the placeholder (whole-token match) — it stays a
    # literal parameter value even when a subject is provided, and no
    # $subject parameter is created.
    policy = _policy(
        row_filters=('{"property": "kind", "equals": ":subject_kind"}',)
    )
    scope = _connector().apply_access_policy(
        CUSTOMER, policy, PROPS, subject="acme-42"
    )
    assert scope["params"] == {"f0": ":subject_kind"}
    assert "$subject" not in scope["cypher"]


@pytest.mark.parametrize(
    "raw",
    [
        "n.tenant_id = 42",  # free-form Cypher text — injection surface
        '{"property": "tenant_id"}',  # missing "equals"
        '{"equals": 42}',  # missing "property"
        '{"property": "t", "equals": 1, "or": {}}',  # extra key
        '{"property": "t", "equals": {"$ne": null}}',  # non-scalar value
        '{"property": "t", "equals": null}',  # null is not an enforceable equality
        '{"property": "", "equals": 1}',  # empty property name
        '{"property": 7, "equals": 1}',  # non-string property name
        '["tenant_id", 42]',  # not an object
        "tenant_id = :subject",  # templated but still free-form text
    ],
)
def test_non_canonical_filter_is_refused_not_dropped(raw):
    policy = _policy(row_filters=(raw,))
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            CUSTOMER, policy, PROPS, subject="acme-42"
        )


def test_denied_read_raises_instead_of_emitting_cypher():
    policy = AccessPolicy(
        objects={CUSTOMER: ObjectPolicy(permission=Permission.NONE)}
    )
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(CUSTOMER, policy, PROPS)


def test_fully_masked_object_raises():
    policy = _policy(deny_columns=frozenset(PROPS))
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(CUSTOMER, policy, PROPS)


def test_label_and_property_backticks_are_escaped():
    weird = ObjectRef(database="neo4j", name="Weird`Label")
    policy = AccessPolicy(
        objects={weird: ObjectPolicy(permission=Permission.READ)}
    )
    scope = _connector().apply_access_policy(weird, policy, ["ok", "we`ird"])
    assert scope["cypher"].startswith("MATCH (n:`Weird``Label`)")
    assert "n.`we``ird` AS `we``ird`" in scope["cypher"]
