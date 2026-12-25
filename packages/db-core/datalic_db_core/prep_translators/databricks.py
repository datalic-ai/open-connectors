"""Databricks prep translator."""
from datalic_db_core.prep_translators.sql import SqlPrepTranslator


class DatabricksPrepTranslator(SqlPrepTranslator):
    def __init__(self):
        super().__init__(quote='`', cast_string='STRING')

    @property
    def dialect_name(self):
        return "databricks"
