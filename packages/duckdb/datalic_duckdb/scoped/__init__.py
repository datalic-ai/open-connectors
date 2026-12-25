"""Read-only DuckDB SQL over files, object storage and lake tables.

The shared engine the file / lake connector packages build on
(``datalic-localfiles``, ``datalic-objectstore``, ``datalic-iceberg``,
``datalic-delta``, ``datalic-googlesheets``). It lives in the DuckDB package
because everything here is DuckDB dialect: the sandbox settings, the file
table functions, the read guard's function lists.

Importing this package has no side effects.
"""

from datalic_duckdb.scoped.connector import SCOPED_AUTHORING_GUIDANCE, ScopedFileConnector
from datalic_duckdb.scoped.engine import (
    Dataset,
    EngineSettings,
    ScopedDuckDB,
    quote_ident,
    quote_literal,
)
from datalic_duckdb.scoped.guard import (
    FILE_FUNCTIONS,
    SAFE_TABLE_FUNCTIONS,
    SCOPED_DENIED_FUNCTIONS,
    ScopedReadPolicy,
    enforce_scoped_read,
    referenced_table_names,
)
from datalic_duckdb.scoped.layout import (
    DatasetPlan,
    FileEntry,
    detect_format,
    plan_datasets,
    reader_sql,
    sanitize_name,
    unique_names,
)
from datalic_duckdb.scoped.path_scope import PathScope, PathScopeError, RemoteRoot

__all__ = [
    "FILE_FUNCTIONS",
    "SAFE_TABLE_FUNCTIONS",
    "SCOPED_AUTHORING_GUIDANCE",
    "SCOPED_DENIED_FUNCTIONS",
    "Dataset",
    "DatasetPlan",
    "EngineSettings",
    "FileEntry",
    "PathScope",
    "PathScopeError",
    "RemoteRoot",
    "ScopedDuckDB",
    "ScopedFileConnector",
    "ScopedReadPolicy",
    "detect_format",
    "enforce_scoped_read",
    "plan_datasets",
    "quote_ident",
    "quote_literal",
    "reader_sql",
    "referenced_table_names",
    "sanitize_name",
    "unique_names",
]
