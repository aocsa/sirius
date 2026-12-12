"""Generate a local DOUBLE variant of DuckDB's TPC-H lineitem and reference SQL."""
import argparse
from pathlib import Path

import duckdb

parser = argparse.ArgumentParser()
parser.add_argument("dest", type=Path)
parser.add_argument("--sf", type=float, default=1)
args = parser.parse_args()
args.dest.mkdir(parents=True)
data = args.dest / "lineitem"
data.mkdir()
db = duckdb.connect(config={"threads": 8})
db.execute("LOAD tpch")
db.execute("CALL dbgen(sf = ?)", [args.sf])
db.execute("""
    COPY (SELECT * REPLACE (
      l_quantity::DOUBLE AS l_quantity, l_extendedprice::DOUBLE AS l_extendedprice,
      l_discount::DOUBLE AS l_discount, l_tax::DOUBLE AS l_tax)
      FROM lineitem)
    TO ? (FORMAT PARQUET, PER_THREAD_OUTPUT, ROW_GROUP_SIZE 60000)
""", [str(data)])
rows = db.sql("select count(*) from lineitem").fetchall()[0][0]
meta = f"DuckDB {duckdb.__version__}, dbgen SF={args.sf:g}, lineitem rows={rows}, DOUBLE\n"
(args.dest / "dataset.txt").write_text(meta)
print(meta)
for q, sql in db.sql("select query_nr, query from tpch_queries() where query_nr in (1,6)").fetchall():
    (args.dest / f"q{q}.sql").write_text(sql)
