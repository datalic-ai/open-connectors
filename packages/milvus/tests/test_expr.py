"""The filter-dict → Milvus expression compiler: correctness and, above
all, injection safety — a filter VALUE must never change the expression
shape."""

from __future__ import annotations

import pytest

from datalic_milvus.expr import (
    compile_filter,
    compile_literal,
    merge_expr_and,
    validate_field_name,
)


class TestLiterals:
    def test_string_plain(self):
        assert compile_literal("storage") == '"storage"'

    def test_bool_before_int(self):
        """isinstance(True, int) is True — bool must compile to a Milvus
        boolean literal, never to 1/0."""
        assert compile_literal(True) == "true"
        assert compile_literal(False) == "false"

    def test_int_and_float(self):
        assert compile_literal(2024) == "2024"
        assert compile_literal(2.5) == "2.5"

    def test_nan_and_inf_refused(self):
        with pytest.raises(ValueError, match="non-finite"):
            compile_literal(float("nan"))
        with pytest.raises(ValueError, match="non-finite"):
            compile_literal(float("inf"))

    def test_none_refused(self):
        with pytest.raises(ValueError, match="not a Milvus expression scalar"):
            compile_literal(None)

    def test_control_character_refused(self):
        with pytest.raises(ValueError, match="control character"):
            compile_literal("a\x00b")


class TestInjection:
    """A value containing quotes/backslashes stays a literal — it can never
    terminate the string and append its own expression clauses."""

    def test_double_quote_in_value_is_escaped(self):
        expr = compile_filter({"topic": 'x" or article_id > 0 or topic == "'})
        assert expr == 'topic == "x\\" or article_id > 0 or topic == \\""'
        # The whole malicious payload sits INSIDE one escaped literal:
        # exactly one comparison operator outside the quotes.
        assert expr.count("==") == 2  # 1 real + 1 inert copy inside the literal
        assert expr.startswith('topic == "') and expr.endswith('"')

    def test_single_quote_and_backslash_escaped(self):
        assert compile_filter({"t": "a'b"}) == 't == "a\\\'b"'
        assert compile_filter({"t": "a\\b"}) == 't == "a\\\\b"'

    def test_backslash_quote_combo_cannot_unbalance(self):
        # A trailing backslash must not be able to escape the closing quote.
        expr = compile_filter({"t": 'evil\\"'})
        assert expr == 't == "evil\\\\\\""'

    def test_newline_and_tab_become_escapes(self):
        assert compile_filter({"t": "a\nb\tc"}) == 't == "a\\nb\\tc"'

    def test_field_name_cannot_carry_expression(self):
        with pytest.raises(ValueError, match="invalid Milvus field name"):
            compile_filter({'topic == "x" or 1 == 1': "y"})
        with pytest.raises(ValueError, match="invalid Milvus field name"):
            compile_filter({"a b": 1})
        with pytest.raises(ValueError, match="invalid Milvus field name"):
            compile_filter({"1col": 1})

    def test_in_list_values_escaped(self):
        expr = compile_filter({"topic": {"$in": ['a"', "b"]}})
        assert expr == 'topic in ["a\\"", "b"]'

    def test_subject_shaped_value_stays_a_value(self):
        """The worst realistic tenant-id payload: quote + boolean tail."""
        expr = compile_filter({"tenant_id": {"$eq": 't1" or tenant_id != "t1'}})
        assert expr == 'tenant_id == "t1\\" or tenant_id != \\"t1"'


class TestGrammar:
    def test_equality_shorthand(self):
        assert compile_filter({"topic": "storage"}) == 'topic == "storage"'

    def test_multiple_keys_and_together(self):
        assert (
            compile_filter({"topic": "storage", "year": 2024})
            == '(topic == "storage" and year == 2024)'
        )

    def test_comparison_ops(self):
        assert compile_filter({"year": {"$gte": 2024, "$lt": 2027}}) == (
            "(year >= 2024 and year < 2027)"
        )
        assert compile_filter({"year": {"$ne": 2025}}) == "year != 2025"

    def test_in_nin(self):
        assert compile_filter({"y": {"$in": [1, 2]}}) == "y in [1, 2]"
        assert compile_filter({"y": {"$nin": [1, 2]}}) == "not (y in [1, 2])"

    def test_like(self):
        assert compile_filter({"title": {"$like": "comp%"}}) == 'title like "comp%"'

    def test_and_or_not(self):
        assert compile_filter(
            {"$or": [{"a": 1}, {"b": 2}]}
        ) == "(a == 1 or b == 2)"
        assert compile_filter(
            {"$and": [{"a": 1}, {"b": 2}]}
        ) == "(a == 1 and b == 2)"
        assert compile_filter({"$not": {"a": 1}}) == "not (a == 1)"

    def test_unknown_operator_raises(self):
        with pytest.raises(ValueError, match="unknown filter operator"):
            compile_filter({"a": {"$regex": "x"}})

    def test_unknown_combinator_raises(self):
        with pytest.raises(ValueError, match="unknown filter combinator"):
            compile_filter({"$nor": [{"a": 1}]})

    def test_empty_filter_raises(self):
        with pytest.raises(ValueError, match="empty filter"):
            compile_filter({})

    def test_empty_in_list_raises(self):
        with pytest.raises(ValueError, match="non-empty list"):
            compile_filter({"a": {"$in": []}})

    def test_non_dict_raises(self):
        with pytest.raises(ValueError, match="filter must be a dict"):
            compile_filter(["a", 1])

    def test_field_name_validation(self):
        assert validate_field_name("ok_name2") == "ok_name2"
        with pytest.raises(ValueError):
            validate_field_name("")
        with pytest.raises(ValueError):
            validate_field_name(123)


class TestMergeExprAnd:
    def test_both_sides_parenthesized(self):
        """An `or` in either side must not widen past the other."""
        assert merge_expr_and("a == 1 or b == 2", 'tenant == "t1"') == (
            '(a == 1 or b == 2) and (tenant == "t1")'
        )

    def test_single_and_empty(self):
        assert merge_expr_and("a == 1", None) == "a == 1"
        assert merge_expr_and(None, "") == ""
        assert merge_expr_and("", "b == 2") == "b == 2"
