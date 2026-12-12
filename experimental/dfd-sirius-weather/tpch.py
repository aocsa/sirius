"""Cold four-process comparison. Only validated results enter the timing summary."""
import argparse
import json
import math
from pathlib import Path

import duckdb

from run import run
from join_reference import validate_result, TABLES
from join_stats import summarize
from validate_datasets import check_manifest

BASE = Path("/tmp/dist/tpch-joins")
VARIANTS = {
    12: ["partitioned", "broadcast"],
    3: ["native", "both-hash", "customer-copy", "orders-copy", "regroup", "gather-all"],
    5: ["native", "supplier-hash", "supplier-copy", "asia-hash", "asia-copy", "asia-wide", "asia-gather"],
}


def join_trials(args):
    root = args.dataset.resolve()
    fixture = root == BASE / "fixtures"
    refs = root / "refs" if fixture else BASE / "refs" / root.name
    if not fixture:
        manifest = check_manifest(root, BASE / "validation" / f"{root.name}.json")
    args.dest.mkdir(parents=True)
    for q in args.queries:
        sql = (refs / f"q{q}.sql").read_text()
        reference = refs / f"q{q}.json"
        if not reference.is_file():
            raise ValueError(f"missing reference: {reference}")
        build_rows = 0
        if q == 12:
            # Untimed sizing for the global filter, not partial join results.
            with duckdb.connect(config={"threads": 32}) as db:
                db.read_parquet(str(root/"lineitem/*.parquet")).create_view("lineitem")
                predicate = sql.split("o_orderkey = l_orderkey")[1].split("GROUP BY")[0]
                build_rows = db.execute("SELECT count(*) FROM lineitem WHERE true "+predicate).fetchall()[0][0]
        for strategy in args.variants or VARIANTS[q]:
            if strategy not in VARIANTS[q]:
                raise ValueError(f"unsupported Q{q} strategy {strategy}")
            for policy in args.filters or (["off", "never", "build"] if q == 12 else ["off"]):
                if q != 12 and policy != "off":
                    raise ValueError("filters require Q12")
                settings = dict(JOIN_STRATEGY=strategy, JOIN_FILTER=policy, JOIN_BUILD_ROWS=str(build_rows))
                name = f"q{q}-{strategy}-{policy}"
                dest = args.dest/name
                print(root.name, name, flush=True)
                run(args.build, dest, root, 1, sql, "fused", "joins", settings=settings)
                rows = validate_result(dest/"result.tsv", reference)
                stats = summarize(dest)
                if not stats["peer_consistent"]:
                    raise ValueError(f"{name}: unreconciled exchange traffic")
                if policy == "off" and stats["filters_pushed"]:
                    raise ValueError("unexpected runtime filter")
                stats.update(query=q, scale=root.name, strategy=strategy, policy=policy,
                             build_rows=build_rows, rows=rows, mode="fused")
                if not fixture:
                    stats["table_rows"] = {t: manifest["rows"][t] for t in TABLES[q]}
                    stats["table_bytes"] = sum(f["size"] for f in manifest["files"]
                                               if f["path"].split("/")[0] in TABLES[q])
                (dest/"verified.json").write_text(json.dumps(stats, indent=2)+"\n")
                print("verified", name, {k:stats[k] for k in ("execution_ms","gpu_peak_bytes","peer_bytes","filters_pushed","spill_bytes")},flush=True)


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
    parser.add_argument("--queries", nargs="+", type=int, choices=[1, 6, *VARIANTS], default=[6, 1])
    parser.add_argument("--variants", nargs="+")
    parser.add_argument("--filters", nargs="+",choices=["off","never","build"])
    parser.add_argument("--factors", nargs="+", type=float, default=[1, 1.5, 2])
    parser.add_argument("--modes", nargs="+", choices=["fused", "per-plan"])
    args = parser.parse_args()
    if any(q in VARIANTS for q in args.queries):
        if not all(q in VARIANTS for q in args.queries) or args.modes not in (None, ["fused"]):
            parser.error("run joins separately, in fused mode")
        return join_trials(args)
    args.modes = args.modes or ["fused","per-plan"]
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
