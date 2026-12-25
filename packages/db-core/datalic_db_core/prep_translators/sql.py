"""SQL prep translator — base for all SQL-family databases."""

from __future__ import annotations

from datalic_db_core.prep_translators.base import BasePrepTranslator, PrepOp


class SqlPrepTranslator(BasePrepTranslator):
    """ANSI SQL UPDATE/DELETE translator. Subclassed per dialect."""

    def __init__(self, quote: str = '"', cast_string: str = "VARCHAR"):
        self._q = quote
        self._cast_string = cast_string

    @property
    def dialect_name(self) -> str:
        return "sql"

    def _qi(self, ident: str) -> str:
        q = self._q
        return q + ident.replace(q, q + q) + q

    def _qt(self, table: str, schema: str | None = None) -> str:
        if schema:
            return f"{self._qi(schema)}.{self._qi(table)}"
        return self._qi(table)

    def supported_ops(self) -> set[str]:
        return {
            "trim", "change_case", "fill_nulls", "drop_nulls",
            "drop_empty_rows", "replace_value", "set_type",
            "remove_columns", "rename_column",
        }

    def translate(self, ops, table, schema=None):
        qt = self._qt(table, schema)
        return [q for op in ops if (q := self._translate_op(op, qt))]

    def _translate_op(self, op: PrepOp, qt: str) -> str | None:
        if op.op == "trim":
            cols = op.columns or []
            if not cols:
                return None
            sets = ", ".join(f"{self._qi(c)} = TRIM({self._qi(c)})" for c in cols)
            return f"UPDATE {qt} SET {sets}"

        if op.op == "change_case":
            mode = op.params.get("mode", "lower")
            fn = "UPPER" if mode == "upper" else "LOWER"
            cols = op.columns or []
            if not cols:
                return None
            sets = ", ".join(f"{self._qi(c)} = {fn}({self._qi(c)})" for c in cols)
            return f"UPDATE {qt} SET {sets}"

        if op.op == "fill_nulls":
            value = op.params.get("value", "")
            cols = op.columns or []
            if not cols:
                return None
            val_sql = f"'{value}'" if isinstance(value, str) else str(value)
            sets = ", ".join(
                f"{self._qi(c)} = COALESCE({self._qi(c)}, {val_sql})" for c in cols
            )
            return f"UPDATE {qt} SET {sets}"

        if op.op == "drop_nulls":
            cols = op.columns or []
            if not cols:
                return None
            where = " OR ".join(f"{self._qi(c)} IS NULL" for c in cols)
            return f"DELETE FROM {qt} WHERE {where}"

        if op.op == "drop_empty_rows":
            cols = op.columns or []
            if not cols:
                return None
            where = " AND ".join(
                f"({self._qi(c)} IS NULL OR TRIM(CAST({self._qi(c)} AS {self._cast_string})) = '')"
                for c in cols
            )
            return f"DELETE FROM {qt} WHERE {where}"

        if op.op == "replace_value":
            old = op.params.get("old")
            new = op.params.get("new", "")
            cols = op.columns or []
            if not cols or old is None:
                return None
            old_sql = f"'{old}'" if isinstance(old, str) else str(old)
            new_sql = f"'{new}'" if isinstance(new, str) else str(new)
            sets = ", ".join(
                f"{self._qi(c)} = CASE WHEN {self._qi(c)} = {old_sql} THEN {new_sql} ELSE {self._qi(c)} END"
                for c in cols
            )
            return f"UPDATE {qt} SET {sets}"

        if op.op == "remove_columns":
            cols = op.columns or []
            if not cols:
                return None
            return "; ".join(
                f"ALTER TABLE {qt} DROP COLUMN {self._qi(c)}" for c in cols
            )

        if op.op == "rename_column":
            old_name = op.params.get("old_name", "")
            new_name = op.params.get("new_name", "")
            if not old_name or not new_name:
                return None
            return f"ALTER TABLE {qt} RENAME COLUMN {self._qi(old_name)} TO {self._qi(new_name)}"

        return None
