"""SQL Server prep translator."""
from datalic_db_core.prep_translators.sql import SqlPrepTranslator


class SqlServerPrepTranslator(SqlPrepTranslator):
    def __init__(self):
        super().__init__(quote='[', cast_string='NVARCHAR(MAX)')

    @property
    def dialect_name(self):
        return "sqlserver"

    def _qi(self, ident: str) -> str:
        return "[" + ident.replace("]", "]]") + "]"
