"""Tests for type normalization."""

import uuid as uuid_mod
from datetime import date, datetime, time
from decimal import Decimal

import pytest

from datalic_db_core.type_map import infer_token_from_value, normalize_type


class TestNormalizeTypeStrings:
    def test_varchar(self):
        assert normalize_type("varchar(255)") == "string"

    def test_text(self):
        assert normalize_type("text") == "string"
        assert normalize_type("TEXT") == "string"

    def test_char(self):
        assert normalize_type("char(10)") == "string"

    def test_nvarchar(self):
        assert normalize_type("nvarchar(100)") == "string"

    def test_keyword(self):
        assert normalize_type("keyword") == "string"

    def test_objectid(self):
        assert normalize_type("ObjectId") == "string"

    def test_citext(self):
        assert normalize_type("citext") == "string"

    def test_clob(self):
        assert normalize_type("CLOB") == "string"

    def test_enum(self):
        assert normalize_type("enum") == "string"


class TestNormalizeTypeIntegers:
    def test_int(self):
        assert normalize_type("int") == "integer"
        assert normalize_type("INT") == "integer"

    def test_bigint(self):
        assert normalize_type("bigint") == "integer"

    def test_smallint(self):
        assert normalize_type("smallint") == "integer"

    def test_integer(self):
        assert normalize_type("integer") == "integer"

    def test_serial(self):
        assert normalize_type("serial") == "integer"

    def test_int4(self):
        assert normalize_type("int4") == "integer"
        assert normalize_type("int8") == "integer"

    def test_tinyint(self):
        assert normalize_type("tinyint") == "integer"

    def test_mediumint(self):
        assert normalize_type("mediumint") == "integer"


class TestNormalizeTypeFloats:
    def test_double(self):
        assert normalize_type("double precision") == "float"

    def test_float(self):
        assert normalize_type("float") == "float"
        assert normalize_type("float8") == "float"

    def test_real(self):
        assert normalize_type("real") == "float"

    def test_half_float(self):
        assert normalize_type("half_float") == "float"


class TestNormalizeTypeDecimals:
    def test_decimal(self):
        assert normalize_type("decimal(10,2)") == "decimal"

    def test_numeric(self):
        assert normalize_type("numeric(18,4)") == "decimal"

    def test_money(self):
        assert normalize_type("money") == "decimal"

    def test_oracle_number(self):
        assert normalize_type("number(10,2)") == "decimal"


class TestNormalizeTypeBooleans:
    def test_boolean(self):
        assert normalize_type("boolean") == "boolean"
        assert normalize_type("bool") == "boolean"

    def test_bit(self):
        assert normalize_type("bit") == "boolean"


class TestNormalizeTypeDatetime:
    def test_timestamp(self):
        assert normalize_type("timestamp") == "datetime"
        assert normalize_type("timestamp with time zone") == "datetime"
        assert normalize_type("TIMESTAMP WITHOUT TIME ZONE") == "datetime"

    def test_datetime(self):
        assert normalize_type("datetime") == "datetime"

    def test_date(self):
        assert normalize_type("date") == "date"

    def test_time(self):
        assert normalize_type("time") == "time"

    def test_interval(self):
        assert normalize_type("interval") == "time"


class TestNormalizeTypeJson:
    def test_json(self):
        assert normalize_type("json") == "json"

    def test_jsonb(self):
        assert normalize_type("jsonb") == "json"

    def test_object(self):
        assert normalize_type("object") == "json"

    def test_nested(self):
        assert normalize_type("nested") == "json"


class TestNormalizeTypeArrays:
    def test_array(self):
        assert normalize_type("array") == "array"

    def test_pg_array(self):
        assert normalize_type("integer[]") == "array"
        assert normalize_type("text[]") == "array"

    def test_pg_array_prefix(self):
        assert normalize_type("_int4") == "array"
        assert normalize_type("_text") == "array"


class TestNormalizeTypeBinary:
    def test_bytea(self):
        assert normalize_type("bytea") == "binary"

    def test_blob(self):
        assert normalize_type("blob") == "binary"

    def test_binary(self):
        assert normalize_type("binary(16)") == "binary"
        assert normalize_type("varbinary(max)") == "binary"


class TestNormalizeTypeUuid:
    def test_uuid(self):
        assert normalize_type("uuid") == "uuid"

    def test_uniqueidentifier(self):
        assert normalize_type("uniqueidentifier") == "uuid"


class TestNormalizeTypeEdgeCases:
    def test_empty(self):
        assert normalize_type("") == "unknown"

    def test_unknown(self):
        assert normalize_type("geometry") == "unknown"

    def test_whitespace(self):
        assert normalize_type("  varchar(50)  ") == "string"


class TestInferTokenFromValue:
    """Value-based inference for raw query results (no declared types)."""

    def test_bool_is_boolean_not_integer(self):
        # bool subclasses int — if the int check ran first these would be
        # "integer" and the grid would right-align True/False as numbers.
        assert infer_token_from_value(True) == "boolean"
        assert infer_token_from_value(False) == "boolean"

    def test_integer(self):
        assert infer_token_from_value(42) == "integer"

    def test_float(self):
        assert infer_token_from_value(3.14) == "float"

    def test_decimal(self):
        assert infer_token_from_value(Decimal("9.99")) == "decimal"

    def test_datetime_before_date(self):
        # datetime subclasses date — must report "datetime", not "date".
        assert infer_token_from_value(datetime(2026, 5, 31, 12, 0)) == "datetime"

    def test_date(self):
        assert infer_token_from_value(date(2026, 5, 31)) == "date"

    def test_time(self):
        assert infer_token_from_value(time(12, 30)) == "time"

    def test_uuid(self):
        assert infer_token_from_value(uuid_mod.uuid4()) == "uuid"

    def test_bytes(self):
        assert infer_token_from_value(b"\x00\x01") == "binary"

    def test_dict_is_json(self):
        assert infer_token_from_value({"a": 1}) == "json"

    def test_list_is_array(self):
        assert infer_token_from_value([1, 2, 3]) == "array"

    def test_string(self):
        assert infer_token_from_value("hello") == "string"

    def test_none_is_unknown(self):
        # An all-null column has no value to infer from — stays unknown.
        assert infer_token_from_value(None) == "unknown"

    def test_returned_tokens_are_in_the_vocabulary(self):
        from datalic_db_core.type_map import NORMALIZED_TYPES

        for v in [True, 1, 1.0, Decimal("1"), datetime.now(), date.today(),
                  time(1), uuid_mod.uuid4(), b"x", {"k": 1}, [1], "s", None]:
            assert infer_token_from_value(v) in NORMALIZED_TYPES


class TestDecimalToNumber:
    """SQL drivers return NUMERIC as Decimal; callers saw strings ("2698.00")."""

    def test_exact_values_become_floats(self):
        from datalic_db_core import decimal_to_number

        assert decimal_to_number(Decimal("2698.00")) == 2698.0
        assert isinstance(decimal_to_number(Decimal("2698.00")), float)
        assert decimal_to_number(Decimal("0.1")) == 0.1
        assert decimal_to_number(Decimal("-5")) == -5.0

    def test_values_a_float_cannot_hold_stay_text(self):
        from datalic_db_core import decimal_to_number

        assert decimal_to_number(Decimal("12345678901234567890.12")) == "12345678901234567890.12"
        assert decimal_to_number(Decimal("NaN")) == "NaN"
        assert decimal_to_number(Decimal("Infinity")) == "Infinity"

    def test_rows_are_converted_cell_by_cell(self):
        from datalic_db_core import decimals_to_numbers

        rows = [{"a": Decimal("1.50"), "b": True, "c": "x", "d": None}]
        assert decimals_to_numbers(rows) == [{"a": 1.5, "b": True, "c": "x", "d": None}]


@pytest.mark.parametrize("native,expected", [
    # Solr point / trie / multi-valued field types
    ("pint", "integer"), ("plongs", "integer"), ("tlong", "integer"),
    ("pfloat", "float"), ("pdouble", "float"), ("pdate", "datetime"),
    ("text_general", "string"), ("strings", "string"), ("booleans", "boolean"),
    # Arrow (LanceDB, Dremio, Delta, Iceberg) and unsigned ints
    ("int64", "integer"), ("uint64", "integer"), ("float32", "float"),
    ("utf8", "string"), ("large_string", "string"), ("date32", "date"),
    ("date64", "datetime"), ("time64[us]", "time"), ("large_binary", "binary"),
    ("list<item: float>", "array"), ("fixed_size_list<item: float>[384]", "array"),
    ("struct<a: int64>", "json"),
    ("dictionary<values=string, indices=int32>", "string"),
    # Vector / embedding types
    ("dense_vector", "array"), ("knn_vector", "array"), ("vector(384)", "array"),
    ("float_vector", "array"), ("binary_vector", "array"), ("halfvec(3)", "array"),
    ("tensor<float>(x[384])", "array"),
    # Cassandra / ScyllaDB
    ("ascii", "string"), ("varint", "integer"), ("counter", "integer"),
    ("timeuuid", "uuid"), ("duration", "time"), ("set<text>", "array"),
    ("map<text, int>", "json"), ("frozen<list<int>>", "json"),
    # Enterprise SQL spellings
    ("BIG_DECIMAL", "decimal"), ("SECONDDATE", "datetime"), ("BYTEINT", "integer"),
    ("VARGRAPHIC(10)", "string"), ("LVARCHAR", "string"), ("SYMBOL", "string"),
    ("bigserial", "integer"),
])
def test_wider_connector_set_types_normalize(native, expected):
    """Types reported by the connectors added in the wider connector set used to
    fall through to ``unknown``, so the grid and the profiler treated numbers and
    vectors as opaque values."""
    assert normalize_type(native) == expected


@pytest.mark.parametrize("native,expected", [
    ("integer", "integer"), ("int", "integer"), ("text", "string"),
    ("keyword", "string"), ("date", "date"), ("time", "time"),
    ("interval", "time"), ("binary", "binary"), ("string[]", "array"),
])
def test_existing_spellings_unchanged_by_the_additions(native, expected):
    assert normalize_type(native) == expected
