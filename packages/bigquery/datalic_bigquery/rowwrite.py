"""BigQuery editable-grid row writes — the `SupportsRowWrite` impl.

Mirrors the PostgreSQL/MySQL reference impls but in BigQuery's
parameterized-DML style: the qualified table is a single backtick-wrapped
``\\`project.dataset.table\\``` path (BigQuery quotes the whole path in one
pair of backticks, not per-part), columns are backtick-quoted, and values
are bound as BigQuery *named* query parameters (``@p0``, ``@v0``) via a
``QueryJobConfig(query_parameters=[...])`` — never interpolated — so the
preview the user confirms is exactly what runs, injection-free.

Safety: an UPDATE or DELETE with an empty ``pk`` is refused (``ValueError``)
so the grid can never issue an unfiltered write; an INSERT/UPDATE with no
values is refused too. Read-only enforcement is the caller's job (the engine
endpoint gates on the connection's access_mode).

Caveat: BigQuery DML on rows that were recently streamed (e.g. via
``insert_rows_json``) is subject to the streaming-buffer limitation — an
UPDATE/DELETE may fail while the row is still in the streaming buffer. We do
not pre-check for this; the DML is composed and run, and any such error
propagates to the caller (no silent swallow).
"""

from __future__ import annotations

from google.cloud import bigquery

from datalic_db_core import (
    ROW_WRITE_INSERT,
    ROW_WRITE_KINDS,
    ROW_WRITE_UPDATE,
    RowEdit,
    RowWritePreview,
)
from datalic_db_core.security import quote_identifier, validate_identifier


def _q(ident: str) -> str:
    """Backtick-quote a single BigQuery identifier (column name)."""
    return quote_identifier(ident, "`")


class BigqueryRowWriteMixin:
    """Implements ``SupportsRowWrite`` for BigQuery.

    Relies on the host connector's ``self._client`` (a synchronous
    ``google.cloud.bigquery.Client`` driven off-thread via the module's
    ``_run_sync`` executor helper), ``self._dataset`` and ``self._project``.

    In BigQuery the cross-driver "schema" *is* the dataset, and
    ``BigQueryConnector`` stores the connected dataset as ``self._dataset``
    (there is no ``self._schema``). An edit that omits ``schema`` falls back
    to that connected dataset; reading a non-existent ``self._schema`` here
    would raise ``AttributeError`` and surface as a 500 on commit when the
    grid sent no namespace — hence the explicit ``self._dataset`` fallback.
    """

    _dataset: str
    _project: str

    def _qualified(self, dataset: str, table: str) -> str:
        """Backtick-wrapped qualified table path.

        BigQuery quotes the WHOLE path inside a single pair of backticks —
        ``\\`project.dataset.table\\``` when a project is known, else
        ``\\`dataset.table\\```. This mirrors how ``list_tables`` /
        ``read_rows`` / ``count_rows`` in the connector build the qualified
        name (single-backtick whole path, not per-part).
        """
        project = getattr(self, "_project", None) or getattr(self, "_project_id", None)
        if project:
            return f"`{project}.{dataset}.{table}`"
        return f"`{dataset}.{table}`"

    def _build(self, edit: RowEdit) -> RowWritePreview:
        if edit.kind not in ROW_WRITE_KINDS:
            raise ValueError(f"unknown row-write kind: {edit.kind}")

        dataset = edit.schema or self._dataset
        validate_identifier(edit.table, "table name")
        validate_identifier(dataset, "schema name")
        qualified = self._qualified(dataset, edit.table)

        if edit.kind == ROW_WRITE_INSERT:
            if not edit.values:
                raise ValueError("insert requires at least one column value")
            cols = list(edit.values.keys())
            for c in cols:
                validate_identifier(c, "column name")
            col_list = ", ".join(_q(c) for c in cols)
            placeholders = ", ".join(f"@v{i}" for i in range(len(cols)))
            params = [edit.values[c] for c in cols]
            sql = f"INSERT INTO {qualified} ({col_list}) VALUES ({placeholders})"
            return RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)

        # update / delete both need a non-empty PK so we never write unfiltered.
        if not edit.pk:
            raise ValueError(f"{edit.kind} requires a primary key to identify the row")
        for c in edit.pk:
            validate_identifier(c, "column name")
        pk_cols = list(edit.pk.keys())

        if edit.kind == ROW_WRITE_UPDATE:
            if not edit.values:
                raise ValueError("update requires at least one column value")
            set_cols = list(edit.values.keys())
            for c in set_cols:
                validate_identifier(c, "column name")
            set_clause = ", ".join(f"{_q(c)} = @v{i}" for i, c in enumerate(set_cols))
            where = " AND ".join(f"{_q(c)} = @p{i}" for i, c in enumerate(pk_cols))
            params = [edit.values[c] for c in set_cols] + [edit.pk[c] for c in pk_cols]
            sql = f"UPDATE {qualified} SET {set_clause} WHERE {where}"
            return RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)

        # delete
        where = " AND ".join(f"{_q(c)} = @p{i}" for i, c in enumerate(pk_cols))
        params = [edit.pk[c] for c in pk_cols]
        sql = f"DELETE FROM {qualified} WHERE {where}"
        return RowWritePreview(sql=sql, params=params, kind=edit.kind, table=edit.table)

    def _named_parameters(self, edit: RowEdit) -> list:
        """Build the ``ScalarQueryParameter`` list matching ``_build``'s placeholders.

        Names + order mirror ``_build``: ``@v0..`` for the value/SET columns
        (INSERT/UPDATE) and ``@p0..`` for the WHERE PK columns
        (UPDATE/DELETE). Type is inferred from the Python value so the SQL
        stays parameterized (no interpolation).
        """
        out: list = []
        if edit.kind == ROW_WRITE_INSERT:
            cols = list(edit.values.keys())
            for i, c in enumerate(cols):
                out.append(_scalar_param(f"v{i}", edit.values[c]))
            return out
        if edit.kind == ROW_WRITE_UPDATE:
            set_cols = list(edit.values.keys())
            for i, c in enumerate(set_cols):
                out.append(_scalar_param(f"v{i}", edit.values[c]))
        pk_cols = list(edit.pk.keys())
        for i, c in enumerate(pk_cols):
            out.append(_scalar_param(f"p{i}", edit.pk[c]))
        return out

    async def preview_row_edit(self, edit: RowEdit) -> RowWritePreview:
        return self._build(edit)

    async def apply_row_edit(self, edit: RowEdit) -> int:
        preview = self._build(edit)
        parameters = self._named_parameters(edit)

        def _apply() -> int:
            job_config = bigquery.QueryJobConfig(query_parameters=parameters)
            query_job = self._client.query(preview.sql, job_config=job_config)
            query_job.result()  # wait for the DML job to finish
            return int(query_job.num_dml_affected_rows or 0)

        from datalic_bigquery.connector import _run_sync

        return await _run_sync(_apply)


def _bq_scalar_type(value) -> str:
    """Infer a BigQuery scalar parameter type from a Python value.

    ``bool`` is checked before ``int`` (``isinstance(True, int) is True``).
    Unknown / None values default to STRING — BigQuery casts a STRING NULL
    parameter into the target column's type.
    """
    if value is None:
        return "STRING"
    if isinstance(value, bool):
        return "BOOL"
    if isinstance(value, int):
        return "INT64"
    if isinstance(value, float):
        return "FLOAT64"
    return "STRING"


def _scalar_param(name: str, value):
    """Construct a ``bigquery.ScalarQueryParameter`` for a bound value."""
    return bigquery.ScalarQueryParameter(name, _bq_scalar_type(value), value)
