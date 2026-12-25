"""Oracle prep translator."""
from datalic_db_core.prep_translators.sql import SqlPrepTranslator


class OraclePrepTranslator(SqlPrepTranslator):
    def __init__(self):
        super().__init__(quote='"', cast_string='VARCHAR2(4000)')

    @property
    def dialect_name(self):
        return "oracle"
