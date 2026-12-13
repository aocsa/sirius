"""Validate the eight DOUBLE dbgen tables in /tmp/tpch, without a global join.

Only full validation needs NumPy and PyArrow. The runner's check_manifest()
checks the validated inventory and file metadata, without rehashing the data.
"""
import argparse
import hashlib
import json
import os
import re
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from contextlib import nullcontext
from pathlib import Path
from tempfile import NamedTemporaryFile


DATA = Path("/tmp/tpch")
BRIDGE = Path("/dev/shm/bridge-sf1k.8eSc6qZA/lineitem")
OUTPUT = Path("/tmp/dist/tpch-joins/validation")
LINE_ROWS = {10: 59_986_052, 100: 600_037_902, 1000: 5_999_989_709}
DIMENSIONS = {"region": 5, "nation": 25}
PER_STEP = {"customer": 300_000, "supplier": 20_000, "part": 400_000,
            "partsupp": 1_600_000, "orders": 3_000_000}
DATES = {
    "o_orderdate": ["1992-01-01", "1998-08-02"],
    "l_shipdate": ["1992-01-02", "1998-12-01"],
    "l_commitdate": ["1992-01-31", "1998-10-31"],
    "l_receiptdate": ["1992-01-03", "1998-12-31"],
}
# In physical column order. Unannotated columns are strings. Only the two
# dimensions were re-exported from Parquet, making their Arrow fields nullable.
SCHEMAS = {
    "region": "r_regionkey:i32 r_name r_comment",
    "nation": "n_nationkey:i32 n_name n_regionkey:i32 n_comment",
    "customer": "c_custkey:i64 c_name c_address c_nationkey:i32 c_phone "
                "c_acctbal:double c_mktsegment c_comment",
    "supplier": "s_suppkey:i64 s_name s_address s_nationkey:i32 s_phone "
                "s_acctbal:double s_comment",
    "part": "p_partkey:i64 p_name p_mfgr p_brand p_type p_size:i32 p_container "
            "p_retailprice:double p_comment",
    "partsupp": "ps_partkey:i64 ps_suppkey:i64 ps_availqty:i64 ps_supplycost:double ps_comment",
    "orders": "o_orderkey:i64 o_custkey:i64 o_orderstatus o_totalprice:double "
              "o_orderdate:date o_orderpriority o_clerk o_shippriority:i32 o_comment",
    "lineitem": "l_orderkey:i64 l_partkey:i64 l_suppkey:i64 l_linenumber:i64 "
                "l_quantity:double l_extendedprice:double l_discount:double l_tax:double "
                "l_returnflag l_linestatus l_shipdate:date l_commitdate:date "
                "l_receiptdate:date l_shipinstruct l_shipmode l_comment",
}


def require(ok, message):
    if not ok:
        raise ValueError(message)


def expected_rows(sf):
    return {**DIMENSIONS, **{t: n * (sf // 2) for t, n in PER_STEP.items()},
            "lineitem": LINE_ROWS[sf]}


def inventory(root, sf):
    paths = {}
    require({p.name for p in root.iterdir()} == SCHEMAS.keys(), f"unexpected tables in {root}")
    for table in SCHEMAS:
        folder = root / table
        count = 1 if table in DIMENSIONS else sf // 2
        names = {f"part-{i:03}.parquet" for i in range(count)}
        actual = {p.name for p in folder.iterdir()}
        require(actual == names, f"{folder}: missing or unexpected files {actual ^ names}")
        for name in names:
            s = (folder / name).stat()
            paths[f"{table}/{name}"] = (s.st_size, s.st_mtime_ns)
    return paths


def check_manifest(root, manifest_path):
    """Return the verified manifest or raise on missing/stale scale inputs.

    root is the scale directory, e.g. /tmp/tpch/sf100. This fast gate trusts
    size and mtime_ns; rerun full validation to detect metadata-preserving edits.
    """
    root = Path(root).resolve()
    data = json.loads(Path(manifest_path).read_text())
    sf = data["sf"]
    require(data["version"] == 1 and data["validated"] is True and sf in LINE_ROWS
            and data["root"] == str(root), f"invalid manifest for {root}")
    remaining = inventory(root, sf)
    rows = dict.fromkeys(SCHEMAS, 0)
    size = 0
    for entry in data["files"]:
        path = entry["path"]
        require(remaining.pop(path, None) == (entry["size"], entry["mtime_ns"]),
                f"stale, duplicate or unexpected file: {root / path}")
        require(re.fullmatch("[0-9a-f]{64}", entry["sha256"]), f"invalid SHA-256: {path}")
        rows[path.split("/")[0]] += entry["rows"]
        size += entry["size"]
    require(not remaining and rows == data["rows"] == expected_rows(sf) and data["schemas"] == SCHEMAS
            and size == data["bytes"] and data["dates"] == DATES
            and data["bridge_matches"] == (500 if sf == 1000 else 0),
            f"incomplete validation manifest for {root}")
    return data


def check_replica(root, source, pinned=None):
    """Verify the restricted Q12 replica, never relax the source inventory."""
    root = Path(root).resolve()
    tables = {"lineitem", "orders"}
    require(source["validated"] and source["sf"] == 100, "expected validated SF100")
    require(root != Path(source["root"]).resolve(), "replica is source")
    require({p.name for p in root.iterdir()} == tables, "unexpected replica tables")
    result = {}
    for table in sorted(tables):
        folder = root / table
        require(folder.is_dir() and not folder.is_symlink(), "invalid replica directory")
        expected = {f["path"]: f for f in source["files"] if f["path"].startswith(table + "/")}
        require({f"{table}/{p.name}" for p in folder.iterdir()} == expected.keys(),
                f"incomplete replica {folder}")
        for rel, entry in expected.items():
            path = root / rel
            require(path.is_file() and not path.is_symlink(), f"invalid file {rel}")
            st = path.stat()
            require(st.st_size == entry["size"], f"bad size {rel}")
            result[rel] = [st.st_size, st.st_mtime_ns, st.st_ino]
            if pinned is None:
                require(checksum(path, False) == entry["sha256"], f"checksum mismatch {rel}")
    if pinned is not None:
        require(result == pinned, f"stale replica {root}")
    return result


def checksum(path, compare):
    digest = hashlib.sha256()
    with path.open("rb") as src, (
        (BRIDGE / path.name).open("rb") if compare else nullcontext()
    ) as ref:
        while block := src.read(4 << 20):
            if compare:
                require(block == ref.read(len(block)), f"bridge bytes differ: {path}")
            digest.update(block)
        if compare:
            require(not ref.read(1), f"bridge file longer than {path}")
    return digest.hexdigest()


def read_columns(path, table, columns):
    import pyarrow as pa
    import pyarrow.parquet as pq

    types = {"i32": pa.int32(), "i64": pa.int64(), "date": pa.date32(),
             "double": pa.float64(), "": pa.string()}
    fields = []
    for token in SCHEMAS[table].split():
        name, _, kind = token.partition(":")
        fields.append(pa.field(name, types[kind], nullable=table in DIMENSIONS))
    with pq.ParquetFile(path) as parquet:
        require(parquet.schema_arrow == pa.schema(fields), f"{path}: schema {parquet.schema_arrow}")
        data = parquet.read(columns=columns, use_threads=False)
        require(data.num_rows == parquet.metadata.num_rows, f"{path}: row count mismatch")
    result = {}
    for name, column in zip(data.column_names, data.columns):
        require(column.null_count == 0, f"{path}: null {name}")
        if pa.types.is_date32(column.type):
            column = column.cast(pa.int32())
        if not pa.types.is_string(column.type):
            result[name] = column.to_numpy()
    return result


def bounds(values, low, high, label):
    require(values.min() >= low and values.max() <= high, f"{label} outside [{low}, {high}]")


def check_partsupp(ps, parts, ns):
    import numpy as np

    # Exactly these four distinct suppliers per part, in dbgen slot order.
    require(np.array_equal(ps["ps_partkey"], np.repeat(parts, 4)), "partsupp part groups")
    step = ns // 4 + (parts - 1) // ns
    for j in range(4):
        require(np.array_equal(ps["ps_suppkey"][j::4], (parts + j * step) % ns + 1),
                f"partsupp supplier slot {j}")


def check_lines(lines, orders, sf):
    import numpy as np

    key = lines["l_orderkey"]
    number = lines["l_linenumber"]
    starts = np.r_[0, np.flatnonzero(key[1:] != key[:-1]) + 1]
    require(np.array_equal(key[starts], orders["o_orderkey"]), "lineitem order coverage")
    lengths = np.diff(starts, append=len(key))
    bounds(lengths, 1, 7, "lines per order")
    require(np.array_equal(number, np.arange(1, len(key) + 1) - np.repeat(starts, lengths)),
            "line number sequence")

    ns = sf * 10_000
    p, s = lines["l_partkey"], lines["l_suppkey"]
    bounds(p, 1, sf * 200_000, "lineitem part")
    bounds(s, 1, ns, "lineitem supplier")
    # The partsupp check proves membership in this exact key set globally.
    step = ns // 4 + (p - 1) // ns
    matched = (p % ns + 1 == s)
    for j in range(1, 4):
        matched |= ((p + j * step) % ns + 1 == s)
    require(matched.all(), "lineitem (part, supplier) missing in partsupp")

    ordered = np.repeat(orders["o_orderdate"], lengths)
    ship = lines["l_shipdate"]
    bounds(ship - ordered, 1, 121, "ship - order days")
    bounds(lines["l_commitdate"] - ordered, 30, 90, "commit - order days")
    bounds(lines["l_receiptdate"] - ship, 1, 30, "receipt - ship days")


def validate_step(sf, i):
    import numpy as np

    root = DATA / f"sf{sf}"
    entries = []
    dates = {}

    def read(table, *columns):
        rel = f"{table}/part-{i:03}.parquet"
        path = root / rel
        st = path.stat()
        compare = sf == 1000 and table == "lineitem"
        digest = checksum(path, compare)
        values = read_columns(path, table, columns or None)
        rows = len(next(iter(values.values())))
        if table != "lineitem":
            require(rows == DIMENSIONS.get(table, PER_STEP.get(table)), f"{path}: {rows} rows")
        for name in DATES.keys() & values.keys():
            v = values[name]
            dates[name] = [str(np.datetime64(int(x), "D")) for x in (v.min(), v.max())]
            low, high = DATES[name]
            require(low <= dates[name][0] <= dates[name][1] <= high, f"{path}: {name} range")
        entries.append(dict(path=rel, size=st.st_size, mtime_ns=st.st_mtime_ns,
                            rows=rows, sha256=digest))
        return values

    if i == 0:
        for table, count in DIMENSIONS.items():
            dim = read(table)
            key = f"{table[0]}_{table}key"
            require(np.array_equal(dim[key], np.arange(count)), key)
            if table == "nation":
                bounds(dim["n_regionkey"], 0, 4, "nation region")

    def keys(table):
        n = PER_STEP[table]
        return np.arange(i * n + 1, (i + 1) * n + 1)

    for table, key, nation in (("customer", "c_custkey", "c_nationkey"),
                               ("supplier", "s_suppkey", "s_nationkey")):
        values = read(table, key, nation)
        require(np.array_equal(values[key], keys(table)), key)
        bounds(values[nation], 0, 24, nation)
    parts = keys("part")
    require(np.array_equal(read("part", "p_partkey")["p_partkey"], parts), "p_partkey")
    ps = read("partsupp", "ps_partkey", "ps_suppkey")
    check_partsupp(ps, parts, sf * 10_000)
    orders = read("orders", "o_orderkey", "o_custkey", "o_orderdate")
    k = keys("orders")
    require(np.array_equal(orders["o_orderkey"], ((k >> 3) << 5) + (k & 7)), "o_orderkey")
    bounds(orders["o_custkey"], 1, sf * 150_000, "o_custkey")
    lines = read("lineitem", "l_orderkey", "l_linenumber", "l_partkey", "l_suppkey",
                 "l_shipdate", "l_commitdate", "l_receiptdate")
    check_lines(lines, orders, sf)
    return entries, dates


def validate(sf, workers):
    root = DATA / f"sf{sf}"
    start = time.monotonic()
    initial = inventory(root, sf)
    steps = sf // 2
    if sf == 1000:
        require({p.name for p in BRIDGE.iterdir()} == {f"part-{i:03}.parquet" for i in range(steps)},
                "unexpected bridge inventory")
    files, ranges = [], []
    with ProcessPoolExecutor(max_workers=min(steps, workers)) as pool:
        jobs = {pool.submit(validate_step, sf, i): i for i in range(steps)}
        for n, job in enumerate(as_completed(jobs), 1):
            try:
                entries, dates = job.result()
            except Exception as exc:
                for pending in jobs:
                    pending.cancel()
                raise ValueError(f"SF{sf} step {jobs[job]}: {exc}") from exc
            files.extend(entries)
            ranges.append(dates)
            if n % 25 == 0 or n == steps:
                print(f"SF{sf}: {n}/{steps} steps in {time.monotonic() - start:.1f}s", flush=True)
    require(initial == inventory(root, sf), "files changed during validation")
    rows = dict.fromkeys(SCHEMAS, 0)
    for file in files:
        rows[file["path"].split("/")[0]] += file["rows"]
    dates = {k: [min(d[k][0] for d in ranges), max(d[k][1] for d in ranges)] for k in DATES}
    manifest = dict(version=1, validated=True, sf=sf, root=str(root.resolve()), rows=rows,
                    bytes=sum(f["size"] for f in files), dates=dates, schemas=SCHEMAS,
                    bridge_matches=steps if sf == 1000 else 0,
                    files=sorted(files, key=lambda f: f["path"]))
    OUTPUT.mkdir(parents=True, exist_ok=True)
    dest = OUTPUT / f"sf{sf}.json"
    with NamedTemporaryFile(mode="w", dir=OUTPUT, delete=False) as tmp:
        json.dump(manifest, tmp, indent=2)
        tmp.write("\n")
    try:
        check_manifest(root, tmp.name)
        os.replace(tmp.name, dest)
    finally:
        Path(tmp.name).unlink(missing_ok=True)
    print(f"{dest}: {len(files)} files, {manifest['bytes']} bytes, rows={rows}, "
          f"bridge_matches={manifest['bridge_matches']}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sf", type=int, nargs="+", choices=LINE_ROWS, default=list(LINE_ROWS))
    parser.add_argument("--workers", type=int, default=32)
    args = parser.parse_args()
    os.environ.update(OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1")
    for scale in sorted(set(args.sf)):
        validate(scale, args.workers)
