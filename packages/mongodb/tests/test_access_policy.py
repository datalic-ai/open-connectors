"""MongoDB SupportsAccessPolicy — native pipeline scoped by an AccessPolicy.

No live DB: ``apply_access_policy`` is a pure pipeline builder, so these tests
assert on the emitted stages. The two guarantees the driver must uphold are
pinned directly against the ``$project`` / ``$match`` stages:

- a denied field NEVER appears in the $project stage (column mask);
- every policy row filter is AND-ed into the $match stage (row filter);
- a denied read raises AccessDenied instead of emitting a pipeline (fail-closed);
- a non-JSON row filter is refused, not silently dropped (fail-closed);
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
from datalic_mongodb.connector import MongoDBConnector


USERS = ObjectRef(database="analytics", name="users")  # Mongo has no schema
FIELDS = ["_id", "name", "email", "ssn", "score"]


def _connector() -> MongoDBConnector:
    return MongoDBConnector({"database": "analytics"})


def _stage(pipeline, name):
    for stage in pipeline:
        if name in stage:
            return stage[name]
    return None


def test_connector_satisfies_the_protocol():
    assert isinstance(_connector(), SupportsAccessPolicy)


def test_denied_field_never_appears_in_project():
    policy = AccessPolicy(
        objects={
            USERS: ObjectPolicy(
                permission=Permission.READ,
                deny_columns=frozenset({"ssn"}),
            )
        }
    )
    pipeline = _connector().apply_access_policy(USERS, policy, FIELDS)
    project = _stage(pipeline, "$project")
    assert "ssn" not in project
    assert project == {"_id": 1, "name": 1, "email": 1, "score": 1}


def test_allow_list_project_lists_only_allowed_fields():
    policy = AccessPolicy(
        objects={
            USERS: ObjectPolicy(
                permission=Permission.READ,
                allow_columns=frozenset({"name", "score"}),
            )
        }
    )
    pipeline = _connector().apply_access_policy(USERS, policy, FIELDS)
    project = _stage(pipeline, "$project")
    assert "email" not in project
    assert "ssn" not in project
    # An inclusion projection; _id suppressed because it isn't allowed.
    assert project == {"name": 1, "score": 1, "_id": 0}


def test_project_is_inclusion_only_never_leaks_denied():
    # Every value in a $project mask is an inclusion (1) or the _id=0 guard —
    # there is no bare field that would ride along.
    policy = AccessPolicy(
        objects={
            USERS: ObjectPolicy(
                permission=Permission.READ,
                deny_columns=frozenset({"ssn", "_id"}),
            )
        }
    )
    pipeline = _connector().apply_access_policy(USERS, policy, FIELDS)
    project = _stage(pipeline, "$project")
    assert "ssn" not in project
    # _id denied -> explicitly suppressed so it can't leak.
    assert project["_id"] == 0


def test_row_filter_becomes_match_stage():
    policy = AccessPolicy(
        objects={
            USERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=('{"tenant_id": 42}',),
            )
        }
    )
    pipeline = _connector().apply_access_policy(USERS, policy, FIELDS)
    match = _stage(pipeline, "$match")
    assert match == {"tenant_id": 42}
    # $match precedes $project so masking happens after filtering.
    assert list(pipeline[0].keys()) == ["$match"]


def test_multiple_row_filters_are_anded():
    policy = AccessPolicy(
        objects={
            USERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=('{"tenant_id": 42}', '{"active": true}'),
            )
        }
    )
    pipeline = _connector().apply_access_policy(USERS, policy, FIELDS)
    match = _stage(pipeline, "$match")
    assert match == {"$and": [{"tenant_id": 42}, {"active": True}]}


def test_column_mask_and_row_filter_combine():
    policy = AccessPolicy(
        objects={
            USERS: ObjectPolicy(
                permission=Permission.READ,
                deny_columns=frozenset({"ssn"}),
                row_filters=('{"tenant_id": 42}',),
            )
        }
    )
    pipeline = _connector().apply_access_policy(USERS, policy, FIELDS)
    assert _stage(pipeline, "$match") == {"tenant_id": 42}
    assert "ssn" not in _stage(pipeline, "$project")


def test_no_filters_emits_no_match_stage():
    policy = AccessPolicy(objects={USERS: ObjectPolicy(permission=Permission.READ)})
    pipeline = _connector().apply_access_policy(USERS, policy, FIELDS)
    assert _stage(pipeline, "$match") is None
    assert len(pipeline) == 1  # $project only


def test_denied_read_raises_and_emits_no_pipeline():
    policy = AccessPolicy()  # deny by default
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(USERS, policy, FIELDS)


def test_fully_masked_object_raises():
    policy = AccessPolicy(
        objects={
            USERS: ObjectPolicy(
                permission=Permission.READ,
                allow_columns=frozenset(),
            )
        }
    )
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(USERS, policy, FIELDS)


def test_write_action_denied_when_only_read_granted():
    policy = AccessPolicy(objects={USERS: ObjectPolicy(permission=Permission.READ)})
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(USERS, policy, FIELDS, Action.WRITE)


def test_non_json_row_filter_is_refused_not_dropped():
    # Fail-closed: an unparseable filter must never silently widen access.
    policy = AccessPolicy(
        objects={
            USERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=("tenant_id = 42",),  # SQL-style, not JSON
            )
        }
    )
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(USERS, policy, FIELDS)


def test_non_object_row_filter_is_refused():
    policy = AccessPolicy(
        objects={
            USERS: ObjectPolicy(
                permission=Permission.READ,
                row_filters=("[1, 2, 3]",),  # valid JSON, but not a $match doc
            )
        }
    )
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(USERS, policy, FIELDS)


# ── Subject-templated row filters (":subject" binding) ──────────────────


def _templated_policy(*row_filters: str) -> AccessPolicy:
    return AccessPolicy(
        objects={
            USERS: ObjectPolicy(permission=Permission.READ, row_filters=row_filters)
        }
    )


def test_subject_template_binds_the_request_subject():
    policy = _templated_policy('{"tenant_id": ":subject"}')
    pipeline = _connector().apply_access_policy(USERS, policy, FIELDS, subject="42")
    assert _stage(pipeline, "$match") == {"tenant_id": "42"}


def test_subject_binds_at_any_nesting_depth():
    # The placeholder can appear inside $or / $and / $in — the binding walks
    # dicts AND lists, so every occurrence is bound, not just top-level values.
    policy = _templated_policy(
        '{"$or": [{"tenant_id": ":subject"}, '
        '{"shared_with": {"$in": [":subject", "everyone"]}}]}'
    )
    pipeline = _connector().apply_access_policy(
        USERS, policy, FIELDS, subject="acme-7"
    )
    assert _stage(pipeline, "$match") == {
        "$or": [
            {"tenant_id": "acme-7"},
            {"shared_with": {"$in": ["acme-7", "everyone"]}},
        ]
    }


def test_subject_binds_in_every_templated_filter_and_leaves_others_alone():
    policy = _templated_policy('{"tenant_id": ":subject"}', '{"active": true}')
    pipeline = _connector().apply_access_policy(USERS, policy, FIELDS, subject="42")
    assert _stage(pipeline, "$match") == {
        "$and": [{"tenant_id": "42"}, {"active": True}]
    }


def test_templated_filter_without_subject_is_refused():
    # Fail-closed: running the template unbound (or dropping the filter)
    # would widen access — no pipeline may be emitted.
    policy = _templated_policy('{"tenant_id": ":subject"}')
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(USERS, policy, FIELDS)


def test_unsafe_subject_is_refused_never_escaped():
    policy = _templated_policy('{"tenant_id": ":subject"}')
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(
            USERS, policy, FIELDS, subject='42" , "admin": true'
        )


def test_non_templated_filters_are_unchanged_with_or_without_subject():
    # Pin: subject binding must not perturb a filter that carries no
    # placeholder — same emitted document whether a subject is passed or not.
    policy = _templated_policy('{"tenant_id": 42, "active": true}')
    without = _connector().apply_access_policy(USERS, policy, FIELDS)
    with_subject = _connector().apply_access_policy(
        USERS, policy, FIELDS, subject="ignored"
    )
    assert (
        _stage(without, "$match")
        == _stage(with_subject, "$match")
        == {"tenant_id": 42, "active": True}
    )


def test_placeholder_lookalike_value_is_not_substituted():
    # ":subject_kind" is a different token — value substitution is exact-match
    # on the whole string, and the requires-subject gate is whole-token too,
    # so this filter neither needs nor receives a subject.
    policy = _templated_policy('{"kind": ":subject_kind"}')
    without = _connector().apply_access_policy(USERS, policy, FIELDS)
    with_subject = _connector().apply_access_policy(
        USERS, policy, FIELDS, subject="42"
    )
    assert (
        _stage(without, "$match")
        == _stage(with_subject, "$match")
        == {"kind": ":subject_kind"}
    )


def test_a_key_named_subject_placeholder_is_never_touched():
    # Only string VALUES are substituted — a field literally named ":subject"
    # keeps its name. (The raw text does contain the placeholder token, so the
    # gate demands a subject; the binding still leaves the key alone.)
    policy = _templated_policy('{":subject": "x"}')
    pipeline = _connector().apply_access_policy(USERS, policy, FIELDS, subject="42")
    assert _stage(pipeline, "$match") == {":subject": "x"}


def test_subject_is_bound_as_a_string_not_coerced_to_number():
    # Pin current behavior: the subject is the verified token's string form and
    # binds as a STRING. A collection with numeric tenant ids needs a filter
    # written around that (e.g. $expr with a conversion) or string-typed ids —
    # the driver never guesses a numeric coercion.
    policy = _templated_policy('{"tenant_id": ":subject"}')
    pipeline = _connector().apply_access_policy(USERS, policy, FIELDS, subject="42")
    bound = _stage(pipeline, "$match")["tenant_id"]
    assert bound == "42" and isinstance(bound, str)
    assert bound != 42


def test_governed_denied_namespaces_are_declared_and_refused():
    """The dialect declares its system namespaces for the governed exec
    path's shared refusal. System catalogs are never in the driver's
    object listing, so the governed object scan alone cannot block
    them — a query touching only these would otherwise run unscoped and
    could reveal objects the access policy hides."""
    import json
    import pytest as _pytest

    from datalic_db_core import AccessDenied, assert_no_denied_namespaces

    from datalic_mongodb.access_policy import (
        GOVERNED_DENIED_NAMESPACES,
        MongoAccessPolicyMixin,
    )

    assert MongoAccessPolicyMixin.governed_denied_namespaces == GOVERNED_DENIED_NAMESPACES
    assert len(GOVERNED_DENIED_NAMESPACES) > 0
    with _pytest.raises(AccessDenied):
        assert_no_denied_namespaces(json.loads('[{"$collStats": {}}]'), GOVERNED_DENIED_NAMESPACES)


# --- Column masking styles ---------------------------------------------------

from datalic_db_core import MaskStyle  # noqa: E402


def test_redact_mask_projects_a_fixed_literal():
    policy = AccessPolicy(objects={
        USERS: ObjectPolicy(
            permission=Permission.READ,
            mask_columns={"email": MaskStyle.REDACT},
        )
    })
    project = _stage(_connector().apply_access_policy(USERS, policy, FIELDS), "$project")
    assert project["email"] == {"$literal": "***"}
    assert project["name"] == 1  # unmasked stays inclusion form


def test_null_mask_projects_a_literal_null():
    policy = AccessPolicy(objects={
        USERS: ObjectPolicy(
            permission=Permission.READ,
            mask_columns={"email": MaskStyle.NULL},
        )
    })
    project = _stage(_connector().apply_access_policy(USERS, policy, FIELDS), "$project")
    assert project["email"] == {"$literal": None}


def test_last4_mask_projects_a_substr_expression():
    policy = AccessPolicy(objects={
        USERS: ObjectPolicy(
            permission=Permission.READ,
            mask_columns={"ssn": MaskStyle.LAST4},
        )
    })
    project = _stage(_connector().apply_access_policy(USERS, policy, FIELDS), "$project")
    expr = project["ssn"]
    assert expr["$concat"][0] == "****"
    assert "$substrCP" in expr["$concat"][1]


def test_hash_mask_is_refused_on_mongo():
    """Mongo aggregation has no hash operator, so a HASH policy fails closed
    rather than returning the raw value."""
    policy = AccessPolicy(objects={
        USERS: ObjectPolicy(
            permission=Permission.READ,
            mask_columns={"email": MaskStyle.HASH},
        )
    })
    with pytest.raises(AccessDenied):
        _connector().apply_access_policy(USERS, policy, FIELDS)
