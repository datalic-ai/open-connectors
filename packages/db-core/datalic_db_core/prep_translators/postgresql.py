"""PostgreSQL prep translator."""
from datalic_db_core.prep_translators.sql import SqlPrepTranslator


class PostgresPrepTranslator(SqlPrepTranslator):
    def __init__(self):
        super().__init__(quote='"')

    @property
    def dialect_name(self):
        return "postgresql"
