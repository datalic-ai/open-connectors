"""Elasticsearch prep translator."""
from __future__ import annotations

from datalic_db_core.prep_translators.base import BasePrepTranslator, PrepOp


class ElasticsearchPrepTranslator(BasePrepTranslator):
    """Translates PrepOps to Elasticsearch update_by_query requests."""

    @property
    def dialect_name(self):
        return "elasticsearch"

    def supported_ops(self) -> set[str]:
        return {"trim", "change_case", "fill_nulls", "drop_nulls", "remove_columns"}

    def translate(self, ops, table, schema=None):
        return [req for op in ops if (req := self._translate_op(op))]

    def _translate_op(self, op: PrepOp) -> dict | None:
        if op.op == "trim":
            if not op.columns:
                return None
            source = " ".join(
                f"ctx._source['{c}'] = ctx._source['{c}']?.trim();" for c in op.columns
            )
            return self._update_by_query(source)

        if op.op == "change_case":
            mode = op.params.get("mode", "lower")
            fn = "toUpperCase" if mode == "upper" else "toLowerCase"
            if not op.columns:
                return None
            source = " ".join(
                f"ctx._source['{c}'] = ctx._source['{c}']?.{fn}();" for c in op.columns
            )
            return self._update_by_query(source)

        if op.op == "drop_nulls":
            if not op.columns:
                return None
            should = [{"bool": {"must_not": {"exists": {"field": c}}}} for c in op.columns]
            return {"method": "delete_by_query", "body": {"query": {"bool": {"should": should}}}}

        if op.op == "remove_columns":
            if not op.columns:
                return None
            source = " ".join(f"ctx._source.remove('{c}');" for c in op.columns)
            return self._update_by_query(source)

        return None

    @staticmethod
    def _update_by_query(source: str) -> dict:
        return {
            "method": "update_by_query",
            "body": {
                "query": {"match_all": {}},
                "script": {"source": source, "lang": "painless"},
            },
        }
