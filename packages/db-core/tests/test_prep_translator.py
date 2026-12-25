"""Tests for the prep translators prep translators — PrepOp → native query."""

import pytest

from datalic_db_core.prep_translators import PrepOp, get_prep_translator
from datalic_db_core.prep_translators.postgresql import PostgresPrepTranslator
from datalic_db_core.prep_translators.mysql import MysqlPrepTranslator
from datalic_db_core.prep_translators.mongodb import MongoPrepTranslator
from datalic_db_core.prep_translators.elasticsearch import ElasticsearchPrepTranslator


class TestPostgresPrepTranslator:
    def setup_method(self):
        self.t = PostgresPrepTranslator()

    def test_trim(self):
        ops = [PrepOp(op="trim", columns=["name", "email"])]
        result = self.t.translate(ops, "users_temp")
        assert len(result) == 1
        assert 'TRIM("name")' in result[0]
        assert 'TRIM("email")' in result[0]
        assert '"users_temp"' in result[0]

    def test_change_case_lower(self):
        ops = [PrepOp(op="change_case", columns=["email"], params={"mode": "lower"})]
        result = self.t.translate(ops, "users_temp")
        assert "LOWER" in result[0]

    def test_change_case_upper(self):
        ops = [PrepOp(op="change_case", columns=["name"], params={"mode": "upper"})]
        result = self.t.translate(ops, "users_temp")
        assert "UPPER" in result[0]

    def test_fill_nulls(self):
        ops = [PrepOp(op="fill_nulls", columns=["phone"], params={"value": "N/A"})]
        result = self.t.translate(ops, "t")
        assert "COALESCE" in result[0]
        assert "'N/A'" in result[0]

    def test_drop_nulls(self):
        ops = [PrepOp(op="drop_nulls", columns=["name"])]
        result = self.t.translate(ops, "t")
        assert "DELETE FROM" in result[0]
        assert "IS NULL" in result[0]

    def test_drop_empty_rows(self):
        ops = [PrepOp(op="drop_empty_rows", columns=["name", "email"])]
        result = self.t.translate(ops, "t")
        assert "DELETE FROM" in result[0]
        assert "TRIM" in result[0]

    def test_replace_value(self):
        ops = [PrepOp(op="replace_value", columns=["status"],
                       params={"old": "active", "new": "enabled"})]
        result = self.t.translate(ops, "t")
        assert "CASE WHEN" in result[0]
        assert "'active'" in result[0]
        assert "'enabled'" in result[0]

    def test_remove_columns(self):
        ops = [PrepOp(op="remove_columns", columns=["temp_col"])]
        result = self.t.translate(ops, "t")
        assert "DROP COLUMN" in result[0]

    def test_rename_column(self):
        ops = [PrepOp(op="rename_column", params={"old_name": "nm", "new_name": "name"})]
        result = self.t.translate(ops, "t")
        assert "RENAME COLUMN" in result[0]

    def test_multiple_ops(self):
        ops = [
            PrepOp(op="trim", columns=["name"]),
            PrepOp(op="change_case", columns=["email"], params={"mode": "lower"}),
            PrepOp(op="drop_nulls", columns=["phone"]),
        ]
        result = self.t.translate(ops, "users_temp")
        assert len(result) == 3

    def test_unsupported_op_skipped(self):
        ops = [PrepOp(op="fuzzy_dedupe", columns=["name"])]
        result = self.t.translate(ops, "t")
        assert len(result) == 0

    def test_schema_qualified(self):
        ops = [PrepOp(op="trim", columns=["name"])]
        result = self.t.translate(ops, "users_temp", schema="public")
        assert '"public"."users_temp"' in result[0]


class TestMysqlPrepTranslator:
    def test_backtick_quoting(self):
        t = MysqlPrepTranslator()
        ops = [PrepOp(op="trim", columns=["name"])]
        result = t.translate(ops, "users_temp")
        assert "`name`" in result[0]
        assert "`users_temp`" in result[0]


class TestMongoPrepTranslator:
    def setup_method(self):
        self.t = MongoPrepTranslator()

    def test_trim(self):
        ops = [PrepOp(op="trim", columns=["name"])]
        result = self.t.translate(ops, "users_temp")
        assert len(result) == 1
        cmd = result[0]
        assert cmd["method"] == "updateMany"
        assert "$trim" in str(cmd["update"])

    def test_change_case_lower(self):
        ops = [PrepOp(op="change_case", columns=["email"], params={"mode": "lower"})]
        result = self.t.translate(ops, "t")
        assert "$toLower" in str(result[0])

    def test_drop_nulls(self):
        ops = [PrepOp(op="drop_nulls", columns=["phone"])]
        result = self.t.translate(ops, "t")
        assert result[0]["method"] == "deleteMany"

    def test_remove_columns_unset(self):
        ops = [PrepOp(op="remove_columns", columns=["temp"])]
        result = self.t.translate(ops, "t")
        assert "$unset" in str(result[0])

    def test_rename_column(self):
        ops = [PrepOp(op="rename_column", params={"old_name": "nm", "new_name": "name"})]
        result = self.t.translate(ops, "t")
        assert "$rename" in str(result[0])

    def test_fill_nulls(self):
        ops = [PrepOp(op="fill_nulls", columns=["x"], params={"value": 0})]
        result = self.t.translate(ops, "t")
        assert "$ifNull" in str(result[0])


class TestElasticsearchPrepTranslator:
    def test_trim(self):
        t = ElasticsearchPrepTranslator()
        ops = [PrepOp(op="trim", columns=["title"])]
        result = t.translate(ops, "idx")
        assert result[0]["method"] == "update_by_query"
        assert "trim()" in result[0]["body"]["script"]["source"]

    def test_change_case(self):
        t = ElasticsearchPrepTranslator()
        ops = [PrepOp(op="change_case", columns=["title"], params={"mode": "upper"})]
        result = t.translate(ops, "idx")
        assert "toUpperCase()" in result[0]["body"]["script"]["source"]

    def test_drop_nulls(self):
        t = ElasticsearchPrepTranslator()
        ops = [PrepOp(op="drop_nulls", columns=["name"])]
        result = t.translate(ops, "idx")
        assert result[0]["method"] == "delete_by_query"


class TestGetPrepTranslator:
    def test_known_types(self):
        for dt in ["postgresql", "mysql", "mongodb", "elasticsearch", "sqlite",
                    "redshift", "snowflake", "bigquery", "clickhouse", "opensearch",
                    "duckdb"]:
            t = get_prep_translator(dt)
            assert t.supported_ops()

    def test_duckdb_maps_to_postgres_family(self):
        """Regression: uploaded files land in DuckDB; prep must dispatch.
        DuckDB SQL ~= Postgres (quotes identifiers with "...", supports
        CTEs, window functions), so it reuses PostgresPrepTranslator.
        """
        t = get_prep_translator("duckdb")
        assert isinstance(t, PostgresPrepTranslator)

        # Smoke: a representative op emits PG-flavored SQL that DuckDB parses.
        ops = [PrepOp(op="drop_empty_rows", columns=["name", "email"])]
        result = t.translate(ops, "dirty_employees_abc12345", schema="user_data")
        assert len(result) == 1
        assert '"user_data"."dirty_employees_abc12345"' in result[0]
        assert "DELETE FROM" in result[0]
        assert "TRIM" in result[0]

    def test_unknown_raises(self):
        with pytest.raises(ValueError, match="No prep translator"):
            get_prep_translator("cassandra")
