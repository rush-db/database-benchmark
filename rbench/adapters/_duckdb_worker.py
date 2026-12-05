"""DuckDB worker: runs the benchmarked DuckDB in its own process, from its own
virtual environment (.venv-duckdb, pinned in systems/duckdb/system.toml), so the
harness's oracle keeps its own duckdb.

Standalone on purpose: it imports only the standard library, duckdb, numpy and
pyarrow, and is started as ``<venv python> -I _duckdb_worker.py <socket> <db>``.
Each client connection gets its own DuckDB cursor on one shared database, so
parallel writers run as DuckDB connections in one process, as in an
in-process embedding. Requests and replies are pickled tuples.
"""

from __future__ import annotations

import sys
import threading
from multiprocessing.connection import Listener


def main(sock: str, path: str, threads: str, memory_limit: str) -> None:
    import duckdb

    db = duckdb.connect(path, config={"threads": int(threads), "memory_limit": memory_limit})
    for ext in ("vss", "fts", "json"):
        db.execute(f"INSTALL {ext}")
        db.execute(f"LOAD {ext}")
    # The vss HNSW index on a file-backed database is behind this flag
    # ("experimental persistence", systems/duckdb/TUNING.md). GLOBAL: in DuckDB
    # 2.0 a plain SET is local to its connection, and every client gets its own
    # cursor (connection).
    db.execute("SET GLOBAL hnsw_enable_experimental_persistence = true")
    stop = threading.Event()
    listener = Listener(sock, family="AF_UNIX")

    def serve(conn) -> None:
        cur = db.cursor()
        for ext in ("vss", "fts", "json"):
            cur.execute(f"LOAD {ext}")
        try:
            while True:
                try:
                    op, args = conn.recv()
                except EOFError:
                    return
                try:
                    conn.send(("ok", handle(cur, op, args)))
                except Exception as e:  # noqa: BLE001 - the error goes back to the harness
                    conn.send(("err", f"{type(e).__name__}: {e}"))
                if op == "shutdown":
                    stop.set()
                    listener.close()
                    return
        finally:
            cur.close()
            conn.close()

    while not stop.is_set():
        try:
            conn = listener.accept()
        except OSError:
            break
        threading.Thread(target=serve, args=(conn,), daemon=True).start()
    db.close()


def handle(cur, op: str, args: tuple):
    if op == "sql":
        q, params = args
        cur.execute(q, params) if params is not None else cur.execute(q)
        return cur.fetchall() if cur.description else None
    if op == "sql_cols":
        q, params = args
        cur.execute(q, params) if params is not None else cur.execute(q)
        return [d[0] for d in cur.description], cur.fetchall()
    if op == "insert":
        # Bulk insert through Arrow, the route the Python docs recommend over
        # executemany: {column: values}; vectors arrive as a 2-D float32 array.
        table, columns, dims = args
        import numpy as np
        import pyarrow as pa

        arrays, names = [], []
        for name, values in columns.items():
            if isinstance(values, np.ndarray) and values.ndim == 2:
                arrays.append(pa.FixedSizeListArray.from_arrays(pa.array(values.reshape(-1), type=pa.float32()), int(dims)))
            else:
                arrays.append(pa.array(values))
            names.append(name)
        batch = pa.table(arrays, names=names)  # noqa: F841 - read by the replacement scan below
        cur.execute(f"INSERT INTO {table} BY NAME SELECT * FROM batch")
        return len(batch)
    if op == "version":
        import duckdb

        return duckdb.__version__
    if op == "shutdown":
        return None
    raise ValueError(f"unknown op {op}")


if __name__ == "__main__":
    main(*sys.argv[1:5])
