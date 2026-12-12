"""Generate DuckDB TPC-H join references and check ordered worker TSVs."""
import json
import math
from pathlib import Path
from shutil import disk_usage
from tempfile import TemporaryDirectory
from time import perf_counter


ROOT = Path("/tmp/dist/tpch-joins/refs")
SCALES = (10, 100, 1000)
TABLES = {
    12: ("orders", "lineitem"),
    3: ("customer", "orders", "lineitem"),
    5: ("customer", "orders", "lineitem", "supplier", "nation", "region"),
}


def _order_key(row):
    if len(row) == 4:  # Q3: revenue DESC, o_orderdate
        return row[1:3]
    if len(row) == 2:  # Q5: revenue DESC
        return row[1]
    return row[0]  # Q12: l_shipmode


def validate_result(tsv, ref_path):
    """Return the number of rows, or raise ValueError on the first mismatch."""
    expected = json.loads(Path(ref_path).read_text())
    rows = [line.split("\t") for line in Path(tsv).read_text().splitlines()]
    if not expected:
        raise ValueError(f"{ref_path}: empty reference")
    ordered = expected[:10] if len(expected[0]) == 4 else expected
    if len(rows) != len(ordered):
        raise ValueError(f"{tsv}: expected {len(ordered)} rows, got {len(rows)}")

    # The first column is unique for each query. Only permute rows within an
    # exact SQL tie, and never consume the same candidate twice at the cutoff.
    candidates = {str(row[0]): row for row in expected}
    for pos, (actual, ranked) in enumerate(zip(rows, ordered), 1):
        ref = candidates.pop(actual[0], None)
        if ref is None or _order_key(ref) != _order_key(ranked):
            raise ValueError(f"{tsv} row {pos}: expected {ranked}, got {actual}")
        if len(actual) != len(ref):
            raise ValueError(f"{tsv} row {pos}: expected {len(ref)} columns, got {len(actual)}")
        for col, (text, value) in enumerate(zip(actual, ref), 1):
            if isinstance(value, float):
                ok = math.isclose(float(text), value, rel_tol=1e-9, abs_tol=1e-9)
            else:
                ok = text == str(value)
            if not ok:
                raise ValueError(f"{tsv} row {pos} column {col}: expected {value!r}, got {text!r}")
    return len(rows)


def reference(db, query, sql):
    if query != 3:
        return db.execute(sql).fetchall()
    # The SQL has no order-key tiebreaker. Keep all eligible tenth-place rows.
    prefix = sql.rstrip().removesuffix("LIMIT 10;")
    if prefix == sql.rstrip():
        raise ValueError("unexpected DuckDB Q3 limit")
    limit = 11
    while True:
        rows = db.execute(f"{prefix}LIMIT {limit}").fetchall()
        if len(rows) < limit or rows[-1][1:3] != rows[9][1:3]:
            return rows[:10] + [row for row in rows[10:] if row[1:3] == rows[9][1:3]]
        limit *= 2


def main():
    import duckdb

    config = {"threads": 40, "memory_limit": "120GB", "max_temp_directory_size": "32GB"}
    with duckdb.connect(config=config) as db:
        queries = dict(db.execute("SELECT query_nr, query FROM tpch_queries()").fetchall())
    for sf in SCALES:
        dest = ROOT / f"sf{sf}"
        dest.mkdir(parents=True, exist_ok=True)
        for q in TABLES:
            path = dest / f"q{q}.sql"
            if not path.exists():
                path.write_text(queries[q])
            elif path.read_text() != queries[q]:
                raise ValueError(f"{path}: SQL differs from DuckDB; refusing to reuse results")
    print(f"DuckDB {duckdb.__version__}: SQL ready in {ROOT}", flush=True)

    for sf in SCALES:
        data = Path("/tmp/tpch") / f"sf{sf}"
        for q, tables in TABLES.items():
            path = ROOT / f"sf{sf}" / f"q{q}.json"
            if path.exists():
                continue
            if disk_usage("/dev/shm").free < 64 * 10**9:
                raise RuntimeError("insufficient spill space in /dev/shm")
            print(f"SF{sf} Q{q} starting", flush=True)
            with TemporaryDirectory(prefix="join-ref-", dir="/dev/shm") as spill:
                with duckdb.connect(config={**config, "temp_directory": spill}) as db:
                    for table in tables:
                        db.read_parquet(str(data / table / "*.parquet")).create_view(table)
                    start = perf_counter()
                    rows = reference(db, q, queries[q])
                    elapsed = perf_counter() - start
            path.write_text(json.dumps(rows, indent=2, default=str, allow_nan=False) + "\n")
            print(f"SF{sf} Q{q}: {elapsed:.3f}s, {len(rows)} rows", flush=True)


if __name__ == "__main__":
    main()
