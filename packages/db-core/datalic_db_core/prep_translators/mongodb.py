"""MongoDB prep translator."""
from __future__ import annotations

from datalic_db_core.prep_translators.base import BasePrepTranslator, PrepOp


class MongoPrepTranslator(BasePrepTranslator):
    """Translates PrepOps to MongoDB updateMany/deleteMany commands."""

    @property
    def dialect_name(self):
        return "mongodb"

    def supported_ops(self) -> set[str]:
        return {
            "trim", "change_case", "fill_nulls", "drop_nulls",
            "drop_empty_rows", "replace_value", "remove_columns",
            "rename_column",
        }

    def translate(self, ops, table, schema=None):
        return [cmd for op in ops if (cmd := self._translate_op(op))]

    def _translate_op(self, op: PrepOp) -> dict | None:
        if op.op == "trim":
            if not op.columns:
                return None
            set_fields = {c: {"$trim": {"input": f"${c}"}} for c in op.columns}
            return {"method": "updateMany", "filter": {}, "update": [{"$set": set_fields}]}

        if op.op == "change_case":
            mode = op.params.get("mode", "lower")
            fn = "$toUpper" if mode == "upper" else "$toLower"
            if not op.columns:
                return None
            set_fields = {c: {fn: f"${c}"} for c in op.columns}
            return {"method": "updateMany", "filter": {}, "update": [{"$set": set_fields}]}

        if op.op == "fill_nulls":
            value = op.params.get("value", "")
            if not op.columns:
                return None
            set_fields = {c: {"$ifNull": [f"${c}", value]} for c in op.columns}
            return {"method": "updateMany", "filter": {}, "update": [{"$set": set_fields}]}

        if op.op == "drop_nulls":
            if not op.columns:
                return None
            return {"method": "deleteMany", "filter": {"$or": [{c: None} for c in op.columns]}}

        if op.op == "drop_empty_rows":
            if not op.columns:
                return None
            or_conds = []
            for c in op.columns:
                or_conds.extend([{c: None}, {c: ""}])
            return {"method": "deleteMany", "filter": {"$or": or_conds}}

        if op.op == "replace_value":
            old = op.params.get("old")
            new = op.params.get("new", "")
            if not op.columns or old is None:
                return None
            set_fields = {
                c: {"$cond": {"if": {"$eq": [f"${c}", old]}, "then": new, "else": f"${c}"}}
                for c in op.columns
            }
            return {"method": "updateMany", "filter": {}, "update": [{"$set": set_fields}]}

        if op.op == "remove_columns":
            if not op.columns:
                return None
            return {"method": "updateMany", "filter": {}, "update": {"$unset": {c: "" for c in op.columns}}}

        if op.op == "rename_column":
            old_name = op.params.get("old_name", "")
            new_name = op.params.get("new_name", "")
            if not old_name or not new_name:
                return None
            return {"method": "updateMany", "filter": {}, "update": {"$rename": {old_name: new_name}}}

        return None
