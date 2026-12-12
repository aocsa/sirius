"""Cold four-process comparison. Only validated results enter the timing summary."""
import argparse
import json
import math
from pathlib import Path

import duckdb

from run import run


def validate(tsv, expected):
    rows = [line.split("\t") for line in tsv.read_text().splitlines()]
    for row, ref in zip(rows, expected, strict=True):
        for actual, value in zip(row, ref, strict=True):
            if isinstance(value, float):
                ok = math.isclose(float(actual), value, rel_tol=1e-9, abs_tol=1e-9)
            else:
                ok = actual == ("NULL" if value is None else str(value))
            if not ok:
                raise ValueError(f"{tsv}: expected {value}, got {actual}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("build", type=Path)
    parser.add_argument("dataset", type=Path)
    parser.add_argument("dest", type=Path)
    parser.add_argument("--queries", nargs="+", type=int, choices=[1, 6], default=[6, 1])
    parser.add_argument("--factors", nargs="+", type=float, default=[1, 1.5, 2])
    parser.add_argument("--modes", nargs="+", choices=["fused", "per-plan"], default=["fused", "per-plan"])
    args = parser.parse_args()
    args.dest.mkdir(parents=True)
    db = duckdb.connect(config={"threads": 4})
    data = args.dataset / "lineitem"
    db.read_parquet(str(data / "*.parquet")).create_view("lineitem")
    metadata = (args.dataset / "dataset.txt").read_text()
    (args.dest / "dataset.txt").write_text(metadata)
    print(metadata, flush=True)
    for q in args.queries:
        sql = (args.dataset / f"q{q}.sql").read_text()
        reference = db.sql(sql).fetchall()
        (args.dest / f"q{q}-duckdb.json").write_text(json.dumps(reference, indent=2))
        # No hash merge for Q6, so don't repeat an identical scalar plan for each factor.
        for index, factor in enumerate(args.factors if q == 1 else args.factors[:1]):
            for mode in (args.modes if index % 2 == 0 else args.modes[::-1]):
                name = f"q{q}-factor{factor:g}-{mode}"
                dest = args.dest / name
                print(name, flush=True)
                timing = run(args.build, dest, data, factor, sql, mode, "lineitem")
                validate(dest / "result.tsv", reference)
                logs = [(dest / f"rank-{i}.log").read_text() for i in range(4)]
                for log in logs:
                    if "BRIDGE_DONE" not in log or "Aggregate partial" not in log:
                        raise RuntimeError(f"missing rank completion in {name}")
                merges = sum("Aggregate final" in log for log in logs)
                if merges == 0 or sum('Output "result"' in log for log in logs) != 1:
                    raise RuntimeError("missing final aggregate or ambiguous result")
                topology = "4→1" if merges == 1 else f"4→{merges}→1"
                record = dict(query=q, topology=topology, rows=len(reference), **timing)
                with (args.dest / "verified.jsonl").open("a") as out:
                    print(json.dumps(record, ensure_ascii=False), file=out)
                print("verified", record, flush=True)


if __name__ == "__main__":
    main()
