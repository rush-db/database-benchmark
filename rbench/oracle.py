"""Ground truth every result is checked against (CHARTER §6: no speed without quality)."""

from __future__ import annotations

from collections import deque
from typing import Any, Optional, Sequence

import numpy as np

from .adapters.base import AggQuery, Filter, VectorItem, matches
from .datasets.synthetic import VectorItems


def _matrix(items: Sequence[VectorItem]) -> tuple[np.ndarray, list[dict[str, Any]]]:
    if isinstance(items, VectorItems):
        return items.x, items.payloads
    return np.asarray([it.vector for it in items], dtype=np.float32), [it.payload for it in items]


def exact_knn(items: Sequence[VectorItem], queries: np.ndarray, k: int, metric: str = "cosine", filter: Optional[Filter] = None) -> list[list[int]]:
    """Brute-force top-k by the same metric the systems use. Ties broken by doc id."""
    x, payloads = _matrix(items)
    keep = np.fromiter((matches(filter, p) for p in payloads), dtype=bool, count=len(payloads)) if filter else np.ones(len(payloads), dtype=bool)
    if not keep.any():
        return [[] for _ in range(len(queries))]
    ids = np.flatnonzero(keep) if isinstance(items, VectorItems) else np.asarray([it.doc_id for it in items])[keep]
    x = x[keep] if filter else x
    if metric == "cosine":
        xt = (x / np.linalg.norm(x, axis=1, keepdims=True)).T
        q = queries / np.linalg.norm(queries, axis=1, keepdims=True)
    elif metric in ("dot", "l2"):
        xt, q = x.T, queries
    else:
        raise ValueError(metric)
    sq = (x * x).sum(1) if metric == "l2" else None
    out = []
    for start in range(0, len(q), 128):  # 128 queries at a time keeps the score block small at 1M rows
        block = q[start : start + 128] @ xt
        if sq is not None:
            block = 2 * block - sq  # -(|q-x|^2) up to the per-query constant |q|^2
        for row in block:
            kk = min(k, len(row))
            thr = np.partition(row, len(row) - kk)[len(row) - kk]
            cand = np.flatnonzero(row >= thr)  # every row tied at the k-th score, so tie-breaking stays exact
            order = cand[np.lexsort((ids[cand], -row[cand]))][:k]
            out.append(ids[order].tolist())
    return out


_DUCK_FN = {"count": "count", "sum": "sum", "avg": "avg", "min": "min", "max": "max", "count_distinct": "count_distinct"}


def aggregate_duckdb(csv_path: str, q: AggQuery) -> list[dict[str, Any]]:
    """Run the aggregation in DuckDB over the CSV the systems loaded: the
    oracle for area 7 at full scale (NYC TLC). Filters are not used at full
    scale; filtered aggregations are checked with aggregate_rows."""
    import duckdb

    sel = [f'"{g}"' for g in q.group_by]
    for name, (fn, field) in q.aggs.items():
        if fn == "count" and field is None:
            sel.append(f'count(*) AS "{name}"')
        elif fn == "count_distinct":
            sel.append(f'count(DISTINCT "{field}") AS "{name}"')
        else:
            sel.append(f'{_DUCK_FN[fn]}("{field}") AS "{name}"')
    sql = f"SELECT {', '.join(sel)} FROM read_csv_auto(?)"
    if q.group_by:
        sql += " GROUP BY " + ", ".join(f'"{g}"' for g in q.group_by)
    con = duckdb.connect()
    cur = con.execute(sql, [csv_path])
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def aggregate_rows(rows: Sequence[dict[str, Any]], q: AggQuery) -> list[dict[str, Any]]:
    """Pure-Python group-by. Exact for count/sum/min/max/count_distinct; avg is
    compared with a relative tolerance (see compare_agg)."""
    groups: dict[tuple, list[dict[str, Any]]] = {}
    for r in rows:
        if not matches(q.filter, r):
            continue
        key = tuple(r.get(g) for g in q.group_by)
        groups.setdefault(key, []).append(r)
    out = []
    for key, rs in groups.items():
        row: dict[str, Any] = dict(zip(q.group_by, key))
        for name, (fn, field) in q.aggs.items():
            vals = [r[field] for r in rs if field is not None and r.get(field) is not None]
            if fn == "count":
                row[name] = len(rs) if field is None else len(vals)
            elif fn == "count_distinct":
                row[name] = len(set(vals))
            elif fn == "sum":
                row[name] = float(sum(vals))
            elif fn == "avg":
                row[name] = float(sum(vals) / len(vals)) if vals else None
            elif fn == "min":
                row[name] = min(vals) if vals else None
            elif fn == "max":
                row[name] = max(vals) if vals else None
            else:
                raise ValueError(fn)
        out.append(row)
    return out


def compare_agg(got: Sequence[dict[str, Any]], want: Sequence[dict[str, Any]], q: AggQuery, rel_tol: float = 1e-6) -> tuple[bool, str]:
    """Order-insensitive comparison of group-by results."""

    def key(r: dict[str, Any]) -> tuple:
        return tuple(_norm(r.get(g)) for g in q.group_by)

    gm = {key(r): r for r in got}
    wm = {key(r): r for r in want}
    if set(gm) != set(wm):
        missing = len(set(wm) - set(gm))
        extra = len(set(gm) - set(wm))
        return False, f"groups differ: {missing} missing, {extra} extra"
    for k, w in wm.items():
        g = gm[k]
        for name in q.aggs:
            a, b = g.get(name), w.get(name)
            if a is None or b is None:
                if a != b:
                    return False, f"{k}.{name}: {a!r} != {b!r}"
                continue
            if abs(float(a) - float(b)) > rel_tol * max(1.0, abs(float(b))):
                return False, f"{k}.{name}: {a!r} != {b!r}"
    return True, "ok"


def _norm(v: Any) -> Any:
    if isinstance(v, float) and v.is_integer():
        return int(v)
    return v


def bfs_neighbourhood(adj: dict[int, set[int]], start: int, hops: int) -> set[int]:
    seen = {start}
    frontier = {start}
    for _ in range(hops):
        nxt = set()
        for u in frontier:
            nxt |= adj.get(u, set())
        nxt -= seen
        seen |= nxt
        frontier = nxt
    return seen - {start}


def bfs_filtered(adj: dict[int, set[int]], nodes: dict[int, dict], start: int, hops: int, f: Filter) -> set[int]:
    """Nodes within `hops` of the start that satisfy the filter (the filter
    applies to the end node, as in MATCH (a)-[*1..h]-(b) WHERE b.city = ...)."""
    return {v for v in bfs_neighbourhood(adj, start, hops) if matches(f, nodes[v])}


def shortest_path_len(adj: dict[int, set[int]], a: int, b: int, max_hops: int = 6) -> Optional[int]:
    if a == b:
        return 0
    dist = {a: 0}
    q = deque([a])
    while q:
        u = q.popleft()
        if dist[u] >= max_hops:
            continue
        for v in adj.get(u, set()):
            if v not in dist:
                dist[v] = dist[u] + 1
                if v == b:
                    return dist[v]
                q.append(v)
    return None


def adjacency(edges: Sequence[tuple[int, int]], directed: bool = False) -> dict[int, set[int]]:
    adj: dict[int, set[int]] = {}
    for a, b in edges:
        adj.setdefault(a, set()).add(b)
        if not directed:
            adj.setdefault(b, set()).add(a)
    return adj
