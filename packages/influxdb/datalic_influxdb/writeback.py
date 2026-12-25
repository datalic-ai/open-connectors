"""InfluxDB write-back for datalic-dataprep.

Maps tabular write-back onto InfluxDB 2.x semantics:
  target.schema -> bucket
  target.table  -> measurement
  target.options['time_column']   -> column to use as _time (default 'time')
  target.options['tag_columns']   -> columns to store as tags (default none)
  remaining columns               -> fields

Uses the write_api for batched point writes and the delete_api for
measurement-scoped deletion (InfluxDB's closest equivalent to TRUNCATE).

Modes:
  new      — require measurement empty, write points
  replace  — Flux `|> to()` snapshot to <bak> measurement, delete old, write
             (or direct delete if backup=False)
  in_place — same as replace (InfluxDB has no distinct in_place semantic)
"""

from __future__ import annotations

import asyncio
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from datalic_db_core.writeback import (
    BackupRef,
    WriteNotSupportedError,
    WriteResult,
    WriteTargetSpec,
)


_wb_executor = ThreadPoolExecutor(max_workers=4)


def _run_sync(fn, *args, **kwargs):
    loop = asyncio.get_event_loop()
    return loop.run_in_executor(_wb_executor, lambda: fn(*args, **kwargs))


def _ts_suffix() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")


def _run_id() -> str:
    import secrets
    return f"run_{_ts_suffix()}_{secrets.token_hex(3)}"


def _row_to_point(
    row: dict,
    measurement: str,
    time_col: str,
    tag_cols: set[str],
    field_cols: list[str],
):
    """Build an influxdb_client.Point from a row dict."""
    from influxdb_client import Point  # type: ignore

    p = Point(measurement)
    for tc in tag_cols:
        if tc in row and row[tc] is not None:
            p = p.tag(tc, str(row[tc]))
    for fc in field_cols:
        if fc in row and row[fc] is not None:
            p = p.field(fc, row[fc])
    if time_col and time_col in row and row[time_col] is not None:
        p = p.time(row[time_col])
    return p


class InfluxDbWriteMixin:
    """Mixed into InfluxDBConnector. Expects sync `self._client` (InfluxDBClient)."""

    database_type = "influxdb"
    BATCH_SIZE = 5000

    def supports_write(self) -> set[str]:
        return {"new", "replace", "in_place"}

    def _col_config(self, target: WriteTargetSpec):
        opts = target.options or {}
        time_col = opts.get("time_column", "time")
        tag_cols = set(opts.get("tag_columns", []))
        col_names = [c for c, _t in target.columns]
        field_cols = [c for c in col_names if c != time_col and c not in tag_cols]
        return time_col, tag_cols, field_cols

    def _measurement_has_data_sync(self, bucket: str, measurement: str) -> bool:
        flux = (
            f'from(bucket: "{bucket}") '
            f'|> range(start: -100y) '
            f'|> filter(fn: (r) => r._measurement == "{measurement}") '
            f'|> limit(n: 1)'
        )
        query_api = self._client.query_api()  # type: ignore[attr-defined]
        tables = query_api.query(flux)
        return any(t.records for t in tables)

    def _write_points_sync(self, bucket: str, points: list):
        if not points:
            return
        write_api = self._client.write_api()  # type: ignore[attr-defined]
        try:
            for start in range(0, len(points), self.BATCH_SIZE):
                write_api.write(bucket=bucket, record=points[start:start + self.BATCH_SIZE])
        finally:
            if hasattr(write_api, "close"):
                write_api.close()

    def _snapshot_measurement_sync(self, bucket: str, src: str, dst: str):
        """Use Flux `to()` to copy points from src measurement to dst."""
        flux = (
            f'from(bucket: "{bucket}") '
            f'|> range(start: -100y) '
            f'|> filter(fn: (r) => r._measurement == "{src}") '
            f'|> set(key: "_measurement", value: "{dst}") '
            f'|> to(bucket: "{bucket}")'
        )
        self._client.query_api().query(flux)  # type: ignore[attr-defined]

    def _delete_measurement_sync(self, bucket: str, measurement: str):
        """Delete all points with the given measurement name in a bucket."""
        from datetime import datetime, timezone

        delete_api = self._client.delete_api()  # type: ignore[attr-defined]
        start = "1970-01-01T00:00:00Z"
        stop = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        delete_api.delete(
            start, stop, f'_measurement="{measurement}"', bucket=bucket
        )

    def _build_points(self, target: WriteTargetSpec, rows) -> list:
        time_col, tag_cols, field_cols = self._col_config(target)
        return [
            _row_to_point(row, target.table or "", time_col, tag_cols, field_cols)
            for row in rows
        ]

    async def write_new(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        bucket = target.schema or ""
        measurement = target.table or ""
        if not bucket:
            raise ValueError("InfluxDB writes require target.schema (bucket)")
        if not target.columns:
            raise ValueError("write_new requires target.columns")
        points = self._build_points(target, rows)

        def work():
            if self._measurement_has_data_sync(bucket, measurement):
                raise ValueError(
                    f"Target already exists: {bucket}/{measurement}. "
                    "Use mode='replace' to overwrite."
                )
            self._write_points_sync(bucket, points)

        await _run_sync(work)

        return WriteResult(
            run_id=run_id, mode="new", rows_written=len(points),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=f"{bucket}/{measurement}",
        )

    async def write_replace(self, target, rows, *, backup=True, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        bucket = target.schema or ""
        measurement = target.table or ""
        if not bucket:
            raise ValueError("InfluxDB writes require target.schema (bucket)")
        if not target.columns:
            raise ValueError("write_replace requires target.columns")
        points = self._build_points(target, rows)
        bak_ref_holder = {"ref": None}

        def work():
            exists = self._measurement_has_data_sync(bucket, measurement)
            if exists and backup:
                bak_measurement = f"{measurement}_bak_{_ts_suffix()}"
                self._snapshot_measurement_sync(bucket, measurement, bak_measurement)
                bak_ref_holder["ref"] = BackupRef(
                    backend="influxdb",
                    identifier=f"{bucket}/{bak_measurement}",
                    original=f"{bucket}/{measurement}",
                    created_at=datetime.now(timezone.utc),
                    extra={"run_id": run_id},
                )
            if exists:
                self._delete_measurement_sync(bucket, measurement)
            self._write_points_sync(bucket, points)

        await _run_sync(work)

        return WriteResult(
            run_id=run_id, mode="replace", rows_written=len(points),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=f"{bucket}/{measurement}", backup=bak_ref_holder["ref"],
        )

    async def write_in_place(self, target, rows, **_):
        run_id = _run_id()
        t0 = time.perf_counter()
        bucket = target.schema or ""
        measurement = target.table or ""
        if not bucket:
            raise ValueError("InfluxDB writes require target.schema (bucket)")
        if not target.columns:
            raise ValueError("write_in_place requires target.columns")
        points = self._build_points(target, rows)
        bak_ref_holder = {"ref": None}

        def work():
            if not self._measurement_has_data_sync(bucket, measurement):
                raise ValueError(
                    f"In-place mode requires existing target: {bucket}/{measurement}"
                )
            bak_measurement = f"{measurement}_bak_{_ts_suffix()}"
            self._snapshot_measurement_sync(bucket, measurement, bak_measurement)
            bak_ref_holder["ref"] = BackupRef(
                backend="influxdb",
                identifier=f"{bucket}/{bak_measurement}",
                original=f"{bucket}/{measurement}",
                created_at=datetime.now(timezone.utc),
                extra={"run_id": run_id, "mode": "snapshot"},
            )
            self._delete_measurement_sync(bucket, measurement)
            self._write_points_sync(bucket, points)

        await _run_sync(work)

        return WriteResult(
            run_id=run_id, mode="in_place", rows_written=len(points),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            destination=f"{bucket}/{measurement}", backup=bak_ref_holder["ref"],
        )


__all__ = ["BackupRef", "InfluxDbWriteMixin", "WriteNotSupportedError",
           "WriteResult", "WriteTargetSpec"]
