"""Build four-way TPC-H join counterexamples and check their DuckDB answers."""
import json
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


SF10 = Path("/tmp/tpch/sf10")
ROOT = Path("/tmp/dist/tpch-joins/fixtures")
RANKS = (0, 3, 2, 1)  # DataFusion scan task owning each file's single row group
# Compact constant columns and sequential filler IDs keep the Parquet tiny,
# while projected row counts matter to DataFusion's broadcast decisions.
ROWS = dict(region=64, nation=256, supplier=4096, customer=100_000,
            orders=400_000, lineitem=600_000)
# The only changes to SF10's Arrow schemas are for the NULL counterexamples.
NULLABLE = {"o_orderkey", "o_orderpriority", "l_orderkey", "l_shipmode"}
D = date.fromisoformat


def seeds():
    parts = {name: [[] for _ in RANKS] for name in ROWS}
    for i, region in enumerate(["ASIA", "EUROPE", "AFRICA"], 1):
        parts["region"][i].append(dict(r_regionkey=i, r_name=region))
    for i, (nation, region) in enumerate([("INDIA", 1), ("JAPAN", 1), ("FRANCE", 2)], 1):
        parts["nation"][i].append(dict(n_nationkey=i, n_name=nation, n_regionkey=region))
        parts["supplier"][i].append(dict(s_suppkey=i, s_nationkey=i))
        parts["customer"][i].append(dict(c_custkey=i, c_nationkey=i,
                                         c_mktsegment="BUILDING" if i == 1 else "AUTO"))

    def order(shard, key, customer, day, priority="3-MEDIUM"):
        parts["orders"][shard].append(dict(o_orderkey=key, o_custkey=customer,
                                           o_orderdate=D(day), o_orderpriority=priority))

    def line(shard, key, mode="AIR", *, supplier=1, price=8, count=1,
             ship="1994-01-03", commit="1994-01-04", receipt="1994-01-05"):
        row = dict(l_orderkey=key, l_suppkey=supplier, l_shipmode=mode,
                   l_extendedprice=price, l_discount=0.25, l_shipdate=D(ship),
                   l_commitdate=D(commit), l_receiptdate=D(receipt))
        parts["lineitem"][shard].extend([row] * count)

    # Q12: the only order for the hot key lives on the empty build shard.
    # A rank-local filter applied before exchange loses 4096 MAIL matches.
    order(3, 1, 1, "1994-01-01", "1-URGENT")
    line(0, 1, "MAIL", count=4096, ship="1993-12-30", commit="1993-12-31",
         receipt="1994-01-01")
    order(0, 2, 2, "1994-12-31", "2-HIGH")
    line(1, 2, "SHIP", supplier=2, count=64, receipt="1994-12-31")
    order(1, 3, 1, "1994-01-02")
    line(1, 3, "MAIL", count=8)
    line(2, 3, "SHIP", count=4)
    order(2, 4, 1, "1993-12-31")
    line(3, 4, "MAIL", receipt="1995-01-01")
    line(3, 4, "SHIP", ship="1994-01-04")
    line(3, 4, "SHIP", commit="1994-01-05")
    line(3, 4, None)
    order(2, None, 1, "1993-12-31", "1-URGENT")
    line(2, None, "MAIL")  # NULL keys must not match one another.
    order(0, 6, 1, "1993-12-31", None)
    line(2, 6, "SHIP")  # Joined, but neither CASE counts NULL priority.

    # Q5: excluded year endpoint, non-ASIA, then a Japanese supplier selling
    # to an Indian customer. Removing only the nation equality admits the last.
    order(0, 5, 1, "1995-01-01")
    line(3, 5)
    order(2, 7, 3, "1994-08-01")
    line(3, 7, supplier=3)
    order(3, 8, 1, "1994-07-01")
    line(3, 8, supplier=2, price=40_000)

    # Q3: each group spans two files. Equal revenues straddle the cutoff;
    # the earlier order date must select 103 over 102. Large decoys make
    # either non-strict date comparison or a dropped segment filter visible.
    for i in range(1, 13):
        order(i % 4, 100 + i, 1, f"1995-03-{15-i:02}")
        for shard in (i % 4, (i + 1) % 4):
            line(shard, 100 + i, price=4 * (2 if i == 3 else i), ship="1995-03-16")
    order(1, 113, 1, "1995-03-15")
    order(2, 114, 2, "1995-03-14")
    order(3, 115, 1, "1995-03-14")
    line(3, 113, price=1000, ship="1995-03-16")
    # Preserve a realistic max ship date for the planner's selectivity estimate.
    line(3, 114, price=1000, ship="1998-12-01")
    line(3, 115, price=1000, ship="1995-03-15")
    return parts


def make_table(name, schema, shard, rows):
    """Fill unused SF10 fields and pad with rows outside all query windows."""
    defaults = dict(l_shipmode="AIR", o_orderpriority="3-MEDIUM", c_mktsegment="AUTO",
                    o_custkey=2, l_suppkey=1, c_nationkey=1, s_nationkey=1, n_regionkey=2)
    count = ROWS[name] - len(rows)
    columns = []
    for field in schema:
        default = "" if pa.types.is_string(field.type) else 0
        if pa.types.is_date(field.type):
            default = D("1993-01-01")
        value = defaults.get(field.name, default)
        active = pa.array([r.get(field.name, value) for r in rows], type=field.type)
        if field == schema[0] and name != "lineitem":
            start = 1000 + shard * ROWS[name]
            filler = pa.array(range(start, start + count), type=field.type)
        else:
            filler = pa.repeat(pa.scalar(value, type=field.type), count)
        columns.append(pa.concat_arrays([active, filler]))
    return pa.Table.from_arrays(columns, schema=schema)


def check_layout(folder, rows):
    files = sorted(folder.glob("*.parquet"))
    assert len(files) == 4
    # DataFusion cuts the concatenated files into 4 tasks x 4 local partitions.
    # Sirius assigns each row group by start offset, not the midpoint or end.
    width = (sum(path.stat().st_size for path in files) + 15) // 16
    offset = 0
    for path, rank in zip(files, RANKS):
        meta = pq.ParquetFile(path).metadata
        assert meta.num_row_groups == 1 and meta.num_rows == rows
        first = meta.row_group(0).column(0)
        assert first.dictionary_page_offset is None
        assert (offset + first.data_page_offset) // width % 4 == rank, path
        offset += path.stat().st_size


def write_tables():
    for name, shards in seeds().items():
        source = pq.read_schema(next((SF10 / name).glob("*.parquet")))
        schema = pa.schema([f.with_nullable(True) if f.name in NULLABLE else f for f in source])
        folder = ROOT / name
        folder.mkdir(parents=True, exist_ok=True)
        # Measure one unpadded file first. Equal-sized files would put nearly
        # every row group on the same rank. Target a 7:6:6:13 file-size ratio
        # with inert footer padding so starts land in ranges 0, 3, 6, 9.
        for shard in (1, 2, 0, 3):
            data = make_table(name, schema, shard, shards[shard])
            path = folder / f"part-{shard:03}.parquet"
            with pq.ParquetWriter(path, schema, compression="zstd",
                                  use_dictionary=schema.names[1:],
                                  column_encoding={schema.names[0]: "DELTA_BINARY_PACKED"}) as writer:
                writer.write_table(data, row_group_size=len(data))
                if shard in (0, 3):
                    unit = (folder / "part-001.parquet").stat().st_size // 6
                    writer.add_key_value_metadata({"split_pad": bytes(unit if shard == 0 else 7 * unit)})
        check_layout(folder, ROWS[name])


def verify(db, sql, answers):
    assert answers[12] == [("MAIL", 4096, 8), ("SHIP", 64, 4)]
    assert answers[5] == [("INDIA", 4108 * 6), ("JAPAN", 64 * 6)]
    expected = [(100 + i, 6 * (2 if i == 3 else i), date(1995, 3, 15 - i), 0)
                for i in range(12, 0, -1)]
    assert answers[3] == expected[:10]
    assert db.execute(sql[3].replace("LIMIT 10", "")).fetchall() == expected

    # Reuse DuckDB's actual build predicate, including SQL three-valued logic.
    predicate = sql[12].split("o_orderkey = l_orderkey")[1].split("GROUP BY")[0]
    counts = db.execute(f"""
        SELECT filename, count(*) FILTER (WHERE true {predicate})
        FROM read_parquet('{ROOT}/lineitem/*.parquet', filename=true)
        GROUP BY filename ORDER BY filename
    """).fetchall()
    by_rank = {rank: n for rank, (_, n) in zip(RANKS, counts)}
    assert by_rank == {0: 4096, 1: 0, 2: 6, 3: 72}
    for table, key, shard in [("orders", "o_orderkey", 3), ("lineitem", "l_orderkey", 0)]:
        hits = db.execute(f"""
            SELECT DISTINCT filename FROM read_parquet('{ROOT}/{table}/*.parquet', filename=true)
            WHERE {key}=1
        """).fetchall()
        assert hits == [(str(ROOT / table / f"part-{shard:03}.parquet"),)]
    null_safe = sql[12].replace("o_orderkey = l_orderkey", "o_orderkey IS NOT DISTINCT FROM l_orderkey")
    assert db.execute(null_safe).fetchall() == [("MAIL", 4097, 8), ("SHIP", 64, 4)]
    inclusive = sql[12].replace("l_receiptdate < CAST", "l_receiptdate <= CAST")
    assert db.execute(inclusive).fetchall() == [("MAIL", 4096, 9), ("SHIP", 64, 4)]
    wrong = db.execute(sql[5].replace("AND c_nationkey = s_nationkey", "")).fetchall()
    assert wrong == [("JAPAN", 64 * 6 + 30_000), ("INDIA", 4108 * 6)]
    print("Q12 build rows by rank:", by_rank)
    print("Q5 without nation equality:", wrong)


def main():
    write_tables()
    with duckdb.connect(config={"threads": 4}) as db:
        for name in ROWS:
            db.read_parquet(str(ROOT / name / "*.parquet")).create_view(name)
        sql = dict(db.execute("SELECT query_nr, query FROM tpch_queries() "
                              "WHERE query_nr IN (12, 3, 5)").fetchall())
        answers = {q: db.execute(query).fetchall() for q, query in sql.items()}
        verify(db, sql, answers)
    refs = ROOT / "refs"
    refs.mkdir(exist_ok=True)
    for q, rows in answers.items():
        (refs / f"q{q}.sql").write_text(sql[q])
        (refs / f"q{q}.json").write_text(json.dumps(rows, default=str, indent=2,
                                                   allow_nan=False) + "\n")
        print(f"Q{q}: {rows}")


if __name__ == "__main__":
    main()
