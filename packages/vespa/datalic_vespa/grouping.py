"""Flatten a Vespa grouping result into table rows.

A YQL query with a grouping pipe (``| all(group(<field>) each(output(count())))``)
answers counts, group-bys and metrics in a ``group:root`` child of the
result, not in the hits. Callers read only ``rows``, so it becomes rows:

* each ``grouplist:<label>`` contributes a key column named ``<label>`` (the
  group's ``value``); the group's outputs become columns, with ``count()``
  named ``count`` and other aggregators kept verbatim (``sum(price)``,
  ``avg(price)``) unless the query renamed them with ``as(<name>)``;
* nested grouplists produce one row per leaf group carrying every ancestor's
  key, with an ancestor's count renamed ``<label>.count``;
* outputs on the root (``all(output(count()))``) become one row;
* outputs on a grouplist itself (``all(group(x) output(count()))`` — the
  number of groups) become ``<label>.<output>`` columns on that grouplist's
  rows.
"""

from __future__ import annotations

from typing import Any


def _outputs(node: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for key, value in (node.get("fields") or {}).items():
        out["count" if key == "count()" else key] = value
    return out


def _is_group_root(child: dict[str, Any]) -> bool:
    return str(child.get("id", "")).startswith("group:root")


def _group_rows(group: dict[str, Any], prefix: dict[str, Any]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    lists = [c for c in group.get("children") or [] if str(c.get("id", "")).startswith("grouplist:")]
    for glist in lists:
        label = glist.get("label") or str(glist.get("id", "")).split(":", 1)[-1]
        list_out = {f"{label}.{k}": v for k, v in _outputs(glist).items()}
        groups = glist.get("children") or []
        if not groups and list_out:
            rows.append({**prefix, **list_out})
        for g in groups:
            row = {**prefix, **list_out, label: g.get("value"), **_outputs(g)}
            nested = [c for c in g.get("children") or []
                      if str(c.get("id", "")).startswith("grouplist:")]
            if nested:
                if "count" in row:
                    row[f"{label}.count"] = row.pop("count")
                rows.extend(_group_rows(g, row))
            else:
                rows.append(row)
    return rows


def grouping_rows(root: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Rows for every ``group:root`` child of a result's ``root`` (see module doc)."""
    if not root:
        return []
    rows: list[dict[str, Any]] = []
    for child in root.get("children") or []:
        if not _is_group_root(child):
            continue
        own = _outputs(child)
        if own:
            rows.append(own)
        rows.extend(_group_rows(child, {}))
    return rows


def hit_children(root: dict[str, Any] | None) -> list[dict[str, Any]]:
    """The document hits of a result (grouping children excluded)."""
    return [c for c in (root or {}).get("children") or [] if not _is_group_root(c)]


def columns_of(rows: list[dict[str, Any]]) -> list[str]:
    """Union of row keys in first-seen order."""
    seen: dict[str, None] = {}
    for row in rows:
        for key in row:
            seen.setdefault(key, None)
    return list(seen)


__all__ = ["columns_of", "grouping_rows", "hit_children"]
