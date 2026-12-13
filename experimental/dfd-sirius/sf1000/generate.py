"""DuckDB 2.0.1 dbgen, matching the TPC-H bridge's DOUBLE variant."""

import multiprocessing as mp
import os
import shutil
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

ROOT = Path(os.environ["DATA"]).resolve()
DECIMALS = {
    "orders": ["o_totalprice"],
    "part": ["p_retailprice"],
    "partsupp": ["ps_supplycost"],
    "customer": ["c_acctbal"],
    "supplier": ["s_acctbal"],
    "lineitem": ["l_quantity", "l_extendedprice", "l_discount", "l_tax"],
}
DIM = ("nation", "region")


def generate(sf, i):
    import duckdb

    directory = ROOT / f"sf{sf}"
    if shutil.disk_usage(ROOT).free < 160 * 1024**3:
        raise RuntimeError("Keep 160 GiB free for the system")
    with duckdb.connect(
        config={
            "threads": 1,
            "memory_limit": "7GB",
            "temp_directory": str(directory / f".spill-{i}"),
        }
    ) as db:
        db.execute("load tpch")
        db.execute("call dbgen(sf=?,children=?,step=?)", [sf, sf // 2, i])
        for table in [*DIM, *DECIMALS]:
            dst = directory / table / f"part-{i:03}.parquet"
            if table in DIM:
                if not db.sql(f"select 1 from {table} limit 1").fetchall():
                    continue
                dst = directory / ".dims" / f"{table}-{i:03}.parquet"
            if dst.exists():
                continue
            tmp = dst.with_suffix(".partial")
            casts = ", ".join(
                f"{col}::DOUBLE AS {col}" for col in DECIMALS.get(table, [])
            )
            cols = f"* REPLACE ({casts})" if casts else "*"
            db.execute(
                f"COPY (SELECT {cols} FROM {table}) TO ? (FORMAT parquet, ROW_GROUP_SIZE 60000)",
                [str(tmp)],
            )
            tmp.rename(dst)
    return i


def finish(sf):
    import duckdb

    directory = ROOT / f"sf{sf}"
    with duckdb.connect(config={"threads": 2}) as db:
        for table, key, size in [
            ("region", "r_regionkey", 5),
            ("nation", "n_nationkey", 25),
        ]:
            dst = directory / table / "part-000.parquet"
            if dst.exists():
                continue
            glob = str(directory / ".dims" / f"{table}-*.parquet")
            rows = db.sql(
                f"select count(*),count(distinct {key}) from '{glob}'"
            ).fetchall()
            if rows != [(size, size)]:
                raise ValueError((sf, table, rows))
            tmp = dst.with_suffix(".partial")
            db.execute(
                f"copy (from '{glob}' order by {key}) to ? (format parquet)", [str(tmp)]
            )
            tmp.rename(dst)
        for p in (directory / ".dims").glob("*.parquet"):
            p.unlink()
        (directory / ".dims").rmdir()


if __name__ == "__main__":
    import duckdb

    if duckdb.__version__ != "2.0.1":
        raise RuntimeError("Use DuckDB 2.0.1 from the locked Pixi environment")
    ROOT.mkdir(parents=True, exist_ok=True)
    if (ROOT / "sf1000").exists():
        raise RuntimeError(
            "Choose an empty DATA directory, not an existing SF1000 dataset"
        )
    if shutil.disk_usage(ROOT).free < 550 * 1024**3:
        raise RuntimeError("Reserve 550 GiB free before generating the eight tables")
    with duckdb.connect() as db:
        db.execute("INSTALL tpch; LOAD tpch")
    start = time.monotonic()
    os.environ.update(OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
    with ProcessPoolExecutor(
        max_workers=int(os.environ.get("JOBS", "8")), mp_context=mp.get_context("spawn")
    ) as pool:
        for sf in (1000,):
            directory = ROOT / f"sf{sf}"
            for t in [*DECIMALS, *DIM, ".dims"]:
                (directory / t).mkdir(parents=True, exist_ok=True)
            parts = sf // 2
            jobs = [pool.submit(generate, sf, i) for i in range(parts)]
            try:
                for n, f in enumerate(as_completed(jobs), 1):
                    f.result()
                    if n % 25 == 0 or n == parts:
                        print(
                            f"SF{sf}: {n}/{parts} steps after {time.monotonic() - start:.1f}s; {shutil.disk_usage(ROOT).free / 2**30:.1f} GiB free",
                            flush=True,
                        )
            except Exception:
                for f in jobs:
                    f.cancel()
                raise
            finish(sf)
            print(f"SF{sf} written", flush=True)
