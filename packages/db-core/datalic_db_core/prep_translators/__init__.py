"""the prep translators Prep — translate backend-agnostic PrepOps to native queries.

Each database has its own translator file:
  postgresql.py, mysql.py, mongodb.py, elasticsearch.py, etc.

Usage:
    from datalic_db_core.prep_translators import get_prep_translator

    translator = get_prep_translator("postgresql")
    native_queries = translator.translate(ops, table="users_temp")
"""

from datalic_db_core.prep_translators.base import BasePrepTranslator, PrepOp
from datalic_db_core.prep_translators.registry import get_prep_translator

__all__ = [
    "BasePrepTranslator",
    "get_prep_translator",
    "PrepOp",
]
