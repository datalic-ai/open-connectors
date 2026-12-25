"""SQLite prep translator."""
from datalic_db_core.prep_translators.sql import SqlPrepTranslator


class SqlitePrepTranslator(SqlPrepTranslator):
    def __init__(self):
        super().__init__(quote='"', cast_string='TEXT')

    @property
    def dialect_name(self):
        return "sqlite"
