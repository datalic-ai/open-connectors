"""Tests for security utilities."""

import pytest
from datalic_db_core.security import (
    validate_identifier,
    quote_identifier,
    enforce_read_only,
    enforce_read_only_mongo,
    validate_sqlite_path,
    scrub_config,
)


# ---------------------------------------------------------------------------
# Identifier Validation
# ---------------------------------------------------------------------------

class TestValidateIdentifier:
    def test_valid_simple(self):
        assert validate_identifier("users") == "users"

    def test_valid_underscore(self):
        assert validate_identifier("_private_table") == "_private_table"

    def test_valid_with_digits(self):
        assert validate_identifier("table_2024") == "table_2024"

    def test_valid_with_dots(self):
        assert validate_identifier("public.users") == "public.users"

    def test_valid_with_hyphen(self):
        assert validate_identifier("my-table") == "my-table"

    def test_empty_raises(self):
        with pytest.raises(ValueError, match="Empty"):
            validate_identifier("")

    def test_too_long_raises(self):
        with pytest.raises(ValueError, match="too long"):
            validate_identifier("a" * 200)

    def test_single_quote_blocked(self):
        with pytest.raises(ValueError, match="forbidden"):
            validate_identifier("users'--")

    def test_double_quote_blocked(self):
        with pytest.raises(ValueError, match="forbidden"):
            validate_identifier('users"--')

    def test_semicolon_blocked(self):
        with pytest.raises(ValueError, match="forbidden"):
            validate_identifier("users;DROP TABLE")

    def test_backtick_blocked(self):
        with pytest.raises(ValueError, match="forbidden"):
            validate_identifier("users`")

    def test_backslash_blocked(self):
        with pytest.raises(ValueError, match="forbidden"):
            validate_identifier("users\\n")

    # The validator's job is to block characters that would break identifier
    # quoting (SQL injection), not to enforce the old C-style identifier
    # shape. Datalic's core use case is cleaning dirty CSV / Excel / Sheets
    # data, whose headers routinely contain spaces, parentheses, pipes,
    # dollar/percent/currency signs, and leading digits. Connectors quote the
    # value before substituting it into a query, so these are all safe. A run
    # over a real Excel export used to fail with 'Invalid column name: "Order
    # Date"' on every aggregation until commit 96506fd loosened the validator;
    # the tests below pin that behaviour so a future tightening can't silently
    # break real spreadsheet headers again.
    def test_parentheses_allowed(self):
        assert validate_identifier("Total (USD)") == "Total (USD)"

    def test_pipe_allowed(self):
        assert validate_identifier("a|b") == "a|b"

    def test_dollar_allowed(self):
        assert validate_identifier("Total ($)") == "Total ($)"

    def test_percent_and_space_allowed(self):
        assert validate_identifier("% Discount") == "% Discount"

    def test_starts_with_digit_allowed(self):
        assert validate_identifier("2024_totals") == "2024_totals"


class TestQuoteIdentifier:
    def test_double_quote(self):
        assert quote_identifier("users") == '"users"'

    def test_backtick(self):
        assert quote_identifier("users", "`") == "`users`"

    def test_brackets(self):
        assert quote_identifier("users", "[") == "[users]"

    def test_invalid_raises(self):
        with pytest.raises(ValueError):
            quote_identifier("users'--")


# ---------------------------------------------------------------------------
# Read-Only Enforcement
# ---------------------------------------------------------------------------

class TestEnforceReadOnly:
    def test_select_allowed(self):
        enforce_read_only("SELECT * FROM users")

    def test_select_with_where_allowed(self):
        enforce_read_only("SELECT id FROM users WHERE age > 30")

    def test_explain_allowed(self):
        enforce_read_only("EXPLAIN SELECT * FROM users")

    def test_show_allowed(self):
        enforce_read_only("SHOW TABLES")

    def test_describe_allowed(self):
        enforce_read_only("DESCRIBE users")

    def test_drop_blocked(self):
        with pytest.raises(ValueError, match="Read-only mode"):
            enforce_read_only("DROP TABLE users")

    def test_delete_blocked(self):
        with pytest.raises(ValueError, match="Read-only mode"):
            enforce_read_only("DELETE FROM users WHERE id = 1")

    def test_insert_blocked(self):
        with pytest.raises(ValueError, match="Read-only mode"):
            enforce_read_only("INSERT INTO users VALUES (1, 'test')")

    def test_update_blocked(self):
        with pytest.raises(ValueError, match="Read-only mode"):
            enforce_read_only("UPDATE users SET name = 'hacked'")

    def test_truncate_blocked(self):
        with pytest.raises(ValueError, match="Read-only mode"):
            enforce_read_only("TRUNCATE TABLE users")

    def test_alter_blocked(self):
        with pytest.raises(ValueError, match="Read-only mode"):
            enforce_read_only("ALTER TABLE users ADD COLUMN evil TEXT")

    def test_create_blocked(self):
        with pytest.raises(ValueError, match="Read-only mode"):
            enforce_read_only("CREATE TABLE evil (id INT)")

    def test_grant_blocked(self):
        with pytest.raises(ValueError, match="Read-only mode"):
            enforce_read_only("GRANT ALL ON users TO hacker")

    def test_case_insensitive(self):
        with pytest.raises(ValueError, match="Read-only mode"):
            enforce_read_only("drop table users")

    def test_leading_whitespace(self):
        with pytest.raises(ValueError, match="Read-only mode"):
            enforce_read_only("  \n  DROP TABLE users")

    def test_empty_allowed(self):
        enforce_read_only("")
        enforce_read_only("   ")

    def test_redis_dangerous_blocked(self):
        with pytest.raises(ValueError, match="dangerous Redis"):
            enforce_read_only("FLUSHALL", query_type="redis_command")

    def test_redis_safe_allowed(self):
        enforce_read_only("GET mykey", query_type="redis_command")

    def test_merge_blocked(self):
        """Regression: MERGE is in the canonical destructive tuple. Pin it
        so a future refactor that re-localises the keyword list (and drops
        MERGE) fails loudly.
        """
        with pytest.raises(ValueError, match="Read-only mode"):
            enforce_read_only("MERGE INTO users USING staging ON users.id = staging.id WHEN MATCHED THEN UPDATE SET name = staging.name")


class TestDestructiveKeywordSource:
    """Pin the cross-repo vocabulary contract.

    The destructive-keyword tuple lives in this package
    (``datalic_db_core.sql_keywords``). ``security.py`` imports it from
    there — never redefines it. It is also importable via
    ``from datalic_db_core.read_only import DESTRUCTIVE_SQL_KEYWORDS``.

    Keeping it here avoids a circular dependency.

    If a future refactor tries to inline a local copy of the tuple (the
    original sin DBC-1 was fixing), these tests fail before the PR can land.
    """

    def test_security_imports_keywords_from_local_module(self):
        """``security.py`` reuses the in-package tuple by reference."""
        from datalic_db_core.sql_keywords import DESTRUCTIVE_SQL_KEYWORDS as src_keywords
        from datalic_db_core.security import DESTRUCTIVE_SQL_KEYWORDS as security_keywords

        assert security_keywords is src_keywords, (
            "datalic-db-core's security.py must reuse the local tuple by "
            "reference, not redefine its own."
        )

    def test_canonical_keyword_membership(self):
        """The canonical tuple still contains every keyword enforce_read_only
        is documented to block. Pinning the membership (not just the count)
        makes a silent removal a visible test failure here."""
        from datalic_db_core import DESTRUCTIVE_SQL_KEYWORDS

        for keyword in (
            "DROP", "DELETE", "UPDATE", "INSERT", "ALTER",
            "TRUNCATE", "CREATE", "GRANT", "REVOKE", "REPLACE", "MERGE",
        ):
            assert keyword in DESTRUCTIVE_SQL_KEYWORDS, (
                f"{keyword!r} was dropped from DESTRUCTIVE_SQL_KEYWORDS — "
                "datalic-db-core's enforce_read_only() relies on it."
            )


class TestEnforceReadOnlyMongo:
    def test_match_allowed(self):
        enforce_read_only_mongo([{"$match": {"status": "active"}}])

    def test_group_allowed(self):
        enforce_read_only_mongo([{"$group": {"_id": "$status"}}])

    def test_out_blocked(self):
        with pytest.raises(ValueError, match="Read-only mode.*\\$out"):
            enforce_read_only_mongo([{"$match": {}}, {"$out": "evil_collection"}])

    def test_merge_blocked(self):
        with pytest.raises(ValueError, match="Read-only mode.*\\$merge"):
            enforce_read_only_mongo([{"$merge": {"into": "other"}}])

    def test_empty_pipeline_allowed(self):
        enforce_read_only_mongo([])

    @pytest.mark.parametrize(
        "pipeline",
        [
            [{"$lookup": {"from": "a", "as": "x", "pipeline": [{"$merge": {"into": "b"}}]}}],
            [{"$facet": {"one": [{"$match": {}}], "two": [{"$out": "evil"}]}}],
            [{"$unionWith": {"coll": "a", "pipeline": [{"$out": "evil"}]}}],
            [{"$match": {"$where": "sleep(1000) || true"}}],
            [{"$match": {"$expr": {"$function": {"body": "x", "args": [], "lang": "js"}}}}],
            [{"$group": {"_id": None, "v": {"$accumulator": {"init": "x"}}}}],
            {"filter": {"$or": [{"a": 1}, {"$where": "true"}]}},
        ],
    )
    def test_nested_writes_and_javascript_are_blocked(self, pipeline):
        """The old check only looked at top-level stage names, so a
        ``$merge`` inside ``$lookup.pipeline`` or a ``$where`` inside
        ``$match`` passed as a read."""
        with pytest.raises(ValueError, match="Read-only mode"):
            enforce_read_only_mongo(pipeline)

    def test_nested_reads_are_allowed(self):
        enforce_read_only_mongo([
            {"$lookup": {"from": "a", "as": "x", "pipeline": [{"$match": {"$expr": {"$eq": ["$a", 1]}}}]}},
            {"$facet": {"n": [{"$count": "n"}]}},
        ])


class TestEnforceReadOnlyWrapper:
    """``enforce_read_only`` keeps its name and signature but SQL now goes
    through the AST guard instead of the keyword regex."""

    @pytest.mark.parametrize(
        "sql",
        [
            "WITH d AS (DELETE FROM orders RETURNING *) SELECT * FROM d",
            "SELECT * INTO copy FROM t",
            "SELECT 1; DROP TABLE t",
            "CALL p()",
        ],
    )
    def test_structural_bypasses_are_blocked(self, sql):
        with pytest.raises(ValueError, match="Read-only mode"):
            enforce_read_only(sql)

    def test_dialect_and_connector_functions_are_honoured(self):
        with pytest.raises(ValueError, match="pg_sleep"):
            enforce_read_only(
                "SELECT pg_sleep(5)", dialect="postgres", denied_functions={"pg_sleep"},
            )

    def test_cypher_keeps_the_keyword_layer(self):
        enforce_read_only("MATCH (n) RETURN n", query_type="cypher")
        with pytest.raises(ValueError, match="destructive"):
            enforce_read_only("DROP INDEX foo", query_type="cypher")

    def test_unknown_query_type_raises(self):
        with pytest.raises(ValueError, match="unknown query_type"):
            enforce_read_only("x", query_type="gremlin")


# ---------------------------------------------------------------------------
# SQLite Path Validation
# ---------------------------------------------------------------------------

class TestValidateSQLitePath:
    def test_memory_allowed(self):
        assert validate_sqlite_path(":memory:") == ":memory:"

    def test_home_dir_allowed(self):
        import os
        path = os.path.expanduser("~/test.db")
        result = validate_sqlite_path(path)
        assert result.endswith("test.db")

    def test_tmp_allowed(self):
        result = validate_sqlite_path("/tmp/test.db")
        assert "/tmp/test.db" in result

    def test_etc_blocked(self):
        with pytest.raises(ValueError, match="system directory"):
            validate_sqlite_path("/etc/passwd")

    def test_var_lib_blocked(self):
        with pytest.raises(ValueError, match="system directory"):
            validate_sqlite_path("/var/lib/something")

    def test_proc_blocked(self):
        with pytest.raises(ValueError, match="system directory"):
            validate_sqlite_path("/proc/self/environ")

    def test_root_blocked(self):
        with pytest.raises(ValueError, match="system directory"):
            validate_sqlite_path("/root/.ssh/id_rsa")


# ---------------------------------------------------------------------------
# Credential Scrubbing
# ---------------------------------------------------------------------------

class TestScrubConfig:
    def test_password_scrubbed(self):
        config = {"host": "localhost", "password": "secret123"}
        scrubbed = scrub_config(config)
        assert scrubbed["host"] == "localhost"
        assert scrubbed["password"] == "***"

    def test_multiple_sensitive_keys(self):
        config = {"token": "abc", "api_key": "xyz", "host": "localhost"}
        scrubbed = scrub_config(config)
        assert scrubbed["token"] == "***"
        assert scrubbed["api_key"] == "***"
        assert scrubbed["host"] == "localhost"

    def test_nested_dict(self):
        config = {"connection": {"password": "secret", "host": "db"}}
        scrubbed = scrub_config(config)
        assert scrubbed["connection"]["password"] == "***"
        assert scrubbed["connection"]["host"] == "db"

    def test_aws_keys_scrubbed(self):
        config = {"aws_secret_access_key": "ABC", "access_key": "XYZ"}
        scrubbed = scrub_config(config)
        assert scrubbed["aws_secret_access_key"] == "***"
        assert scrubbed["access_key"] == "***"

    def test_original_not_modified(self):
        config = {"password": "secret"}
        scrub_config(config)
        assert config["password"] == "secret"

    def test_empty_config(self):
        assert scrub_config({}) == {}

    def test_case_insensitive(self):
        config = {"Password": "abc", "TOKEN": "xyz"}
        scrubbed = scrub_config(config)
        assert scrubbed["Password"] == "***"
        assert scrubbed["TOKEN"] == "***"
