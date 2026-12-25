"""ClickHouse prep translator."""
from datalic_db_core.prep_translators.sql import SqlPrepTranslator


class ClickHousePrepTranslator(SqlPrepTranslator):
    def __init__(self):
        super().__init__(quote='`', cast_string='String')

    @property
    def dialect_name(self):
        return "clickhouse"
