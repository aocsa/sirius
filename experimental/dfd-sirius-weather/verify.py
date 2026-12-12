"""Independent checks. Text descriptions are evidence only, never planner inputs."""
from pathlib import Path
import re
import subprocess as sp
import sys

import duckdb
from run import SQL

build, results = map(Path, sys.argv[1:])
baseline = Path("/tmp/dist/weather-939")
data = baseline / "weather"
db = duckdb.connect()
db.read_parquet(str(data / "*.parquet")).create_view("weather")
db.execute("create temp view expected as " + SQL)
expected = db.sql("from expected order by RainToday").fetchall()
assert expected == [("No", 250000), ("Yes", 130000), (None, 20000)], expected
print("DuckDB:", expected)


def load(table, path):
    db.execute(f"create or replace temp table {table}(RainToday varchar, cnt bigint)")
    for row in path.read_text().splitlines():
        key, n = row.split("\t")
        db.execute(f"insert into {table} values (?, ?)", [None if key == "NULL" else key, int(n)])


def check_run(factor, merges, previous):
    folder = results / f"factor-{factor}"
    df = (folder / "datafusion.plan").read_text()
    assert f"SQL: {SQL}\n" in df and f"factor={factor} dynamic_task_count=false" in df
    assert f"Stage 2 ── tasks={merges}, partitions=4" in df
    assert f"Stage 1 ── tasks=4, partitions={4*merges}" in df
    query = re.search(r"query=(\S+) stages=", df)[1]
    counts = []
    for rank in range(4):
        log = (folder / f"rank-{rank}.log").read_text()
        counts.append(1 + (rank < merges) + (rank == 0))
        assert f"query={query} rank={rank} stages={counts[-1]}" in log
        assert "BRIDGE_DONE" in log and "All tests passed" in log
        hash_port = f"edge=1 hash=murmur3 keys=[RainToday] partitions={merges} senders=4 states=[count(*)]"
        gather = f"edge=2 single partitions=1 senders={merges}"
        assert f"ExchangeSink {hash_port}" in log and "Aggregate partial" in log
        assert ("Aggregate final" in log) == (rank < merges)
        if rank < merges:
            assert f"ExchangeSource {hash_port} partition={rank}" in log
            assert f"ExchangeSink {gather}" in log
        assert ('Output "result"' in log) == (rank == 0)
        if rank == 0:
            assert f"ExchangeSource {gather} partition=0" in log
            assert "Output schema: RainToday String?, count(*) Int64" in log
        assigned = next(line for line in df.splitlines() if f"t{rank}: DataSourceExec:" in line)
        planned = [(f"/{p}", int(a), int(b)-int(a))
                   for p, a, b in re.findall(r"([\w./-]+\.parquet):(\d+)\.\.(\d+)", assigned)]
        received = [(p, int(a), int(n)) for p, a, n in re.findall(
            r"^split (\S+) (\d+)\+(\d+)$", log, re.MULTILINE)]
        assert received and sorted(planned) == sorted(received), (planned, received)
    load("actual", folder / "result.tsv")
    for ref in ["DuckDB", *previous]:
        if ref == "DuckDB":
            table = "expected"
        else:
            load("dfd", baseline / ref)
            table = "dfd"
        diff = db.sql(f"(from actual except all from {table}) union all "
                      f"(from {table} except all from actual)").fetchall()
        assert not diff, (ref, diff)
    print(f"factor={factor}: 4 -> {merges} -> 1, {sum(counts)} native plans {counts}, "
          f"ports, rank splits and output schema verified; EXCEPT ALL both ways: "
          f"0 differences vs DuckDB and {', '.join(previous)}")


check_run(2, 2, ["sql.tsv", "scaled.tsv"])
check_run(1, 4, ["default.tsv"])
for other in [SQL.replace("count(*)", "count(RainToday)"),
              SQL.replace(" GROUP", " WHERE RainToday IS NOT NULL GROUP"), SQL+" LIMIT 1"]:
    bad = sp.run([build / "target/debug/weather-planner", data, "2", other],
                 timeout=20, capture_output=True)
    assert bad.returncode == 1 and not bad.stdout and b"Error: Plan(" in bad.stderr
    print(f"Rejected before dispatch: {other}")
