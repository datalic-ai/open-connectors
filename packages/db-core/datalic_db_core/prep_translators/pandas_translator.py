"""PandasPrepTranslator — translate PrepOps into pandas operation descriptors.

Does NOT execute anything. Returns structured descriptors that
datalic-files' PandasPrepExecutor interprets and runs on DataFrames.

Same pattern as SQL translators:
  the prep translators translates → datalic-<db>/datalic-files executes.
"""

from __future__ import annotations

from datalic_db_core.prep_translators.base import BasePrepTranslator, PrepOp


class PandasPrepTranslator(BasePrepTranslator):
    """Translate PrepOps into pandas operation descriptors.

    Output format per op:
        {"method": "str.strip", "columns": ["name"], "params": {...}}

    The executor (in datalic-files) interprets these and calls the
    actual pandas methods.
    """

    @property
    def dialect_name(self):
        return "pandas"

    def supported_ops(self) -> set[str]:
        return {
            "trim", "change_case", "fill_nulls", "drop_nulls",
            "drop_empty_rows", "replace_value", "remove_columns",
            "rename_column", "dedupe", "sort", "query", "join",
            "pivot", "parse_date", "set_type", "split_column",
            "merge_columns",
        }

    def translate(self, ops, table, schema=None):
        return [self._translate_op(op) for op in ops if self._translate_op(op)]

    def _translate_op(self, op: PrepOp) -> dict | None:
        if op.op == "trim":
            return {"method": "str.strip", "columns": list(op.columns)}

        if op.op == "change_case":
            mode = op.params.get("mode", "lower")
            return {"method": f"str.{mode}", "columns": list(op.columns)}

        if op.op == "fill_nulls":
            return {"method": "fillna", "columns": list(op.columns),
                    "params": {"value": op.params.get("value", "")}}

        if op.op == "drop_nulls":
            return {"method": "dropna", "columns": list(op.columns)}

        if op.op == "drop_empty_rows":
            return {"method": "drop_empty", "columns": list(op.columns)}

        if op.op == "replace_value":
            return {"method": "replace", "columns": list(op.columns),
                    "params": {"old": op.params.get("old"),
                               "new": op.params.get("new", "")}}

        if op.op == "remove_columns":
            return {"method": "drop_columns", "columns": list(op.columns)}

        if op.op == "rename_column":
            return {"method": "rename", "params": {
                "old_name": op.params.get("old_name", ""),
                "new_name": op.params.get("new_name", ""),
            }}

        if op.op == "dedupe":
            return {"method": "drop_duplicates", "columns": list(op.columns),
                    "params": {"keep": op.params.get("keep", "first")}}

        if op.op == "sort":
            return {"method": "sort_values", "columns": list(op.columns),
                    "params": {"ascending": op.params.get("ascending", True)}}

        if op.op == "query":
            return {"method": "query", "params": {
                "expression": op.params.get("expression", "")}}

        if op.op == "join":
            return {"method": "merge", "params": {
                "with": op.params.get("with", ""),
                "on": op.params.get("on", ""),
                "how": op.params.get("how", "left"),
            }}

        if op.op == "pivot":
            return {"method": "pivot_table", "params": {
                "index": op.params.get("index"),
                "columns": op.params.get("columns"),
                "values": op.params.get("values"),
                "agg": op.params.get("agg", "sum"),
            }}

        if op.op == "parse_date":
            return {"method": "to_datetime", "columns": list(op.columns),
                    "params": {"format": op.params.get("format")}}

        if op.op == "set_type":
            return {"method": "astype", "columns": list(op.columns),
                    "params": {"type": op.params.get("type", "str")}}

        if op.op == "split_column":
            return {"method": "str.split", "columns": list(op.columns),
                    "params": {"separator": op.params.get("separator", ","),
                               "new_columns": op.params.get("new_columns")}}

        if op.op == "merge_columns":
            return {"method": "agg_join", "columns": list(op.columns),
                    "params": {"new_column": op.params.get("new_column", "merged"),
                               "separator": op.params.get("separator", " ")}}

        return None
