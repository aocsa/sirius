"""Cold four-process comparison. Only validated results enter the timing summary."""
import argparse
import hashlib
import json
import math
from pathlib import Path
from shutil import disk_usage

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


def filter_size(root, sql, manifest, cache, *, require_pinned=False):
    """Size Q12 once per predicate/data hash, never by scanning a timed replica."""
    _, rest = sql.split("o_orderkey = l_orderkey")
    predicate, _ = rest.split("GROUP BY")
    signature = hashlib.sha256(json.dumps([predicate, [
        (f["path"], f["sha256"]) for f in manifest["files"] if f["path"].startswith("lineitem/")
    ]], sort_keys=True).encode()).hexdigest()
    if cache is not None and cache.exists():
        saved = json.loads(cache.read_text())
        if saved["signature"] == signature and isinstance(saved["rows"], int) and saved["rows"] > 0:
            return saved["rows"]
        raise ValueError(f"stale Q12 sizing reference: {cache}")
    if require_pinned:
        raise ValueError("run the sizing step before timing")
    with duckdb.connect(config={"threads": 32}) as db:
        db.read_parquet(str(root/"lineitem/*.parquet")).create_view("lineitem")
        rows = db.execute("SELECT count(*) FROM lineitem WHERE true "+predicate).fetchall()[0][0]
    if cache is not None:
        cache.parent.mkdir(parents=True, exist_ok=True)
        with cache.open("x") as out:
            json.dump(dict(signature=signature, predicate=predicate, rows=rows), out, indent=2)
    return rows


def preflight(q, strategy, policy, root, rows, build_rows, previous):
    """Guard experiments, not an optimizer cost model. Reserve half of the 40% GPU pool."""
    if disk_usage("/dev/shm").free < 64 * 2**30 or disk_usage(root).free < 64 * 2**30:
        raise RuntimeError("insufficient headroom for staging and spill")
    if previous:
        trial = previous / f"q{q}-{strategy}-{policy}" / "verified.json"
        baseline = json.loads(trial.read_text())
        if (baseline["query"], baseline["strategy"], baseline["policy"]) != (q, strategy, policy):
            raise ValueError(f"unmatched lower-scale trial: {trial}")
        if not baseline["peer_consistent"] or baseline["spill_disk_bytes"] != 0:
            raise ValueError(f"inspect lower-scale traffic / disk spill before scaling: {trial}")
    # A deliberately conservative 96 bytes per replicated row includes a hash
    # index allowance. Use input cardinalities when no filtered count is known.
    if q == 12:
        replicated = build_rows if strategy == "broadcast" else 0
    elif q == 3:
        replicated = rows["customer"] if strategy not in ("native","both-hash") else 0
        if strategy == "orders-copy":
            replicated += rows["orders"]
    else:
        replicated = rows["region"] + rows["nation"] + rows["supplier"]
    if replicated * 96 > 18 * 2**30:
        raise RuntimeError(f"{strategy}: projected replica exceeds 18 GiB per rank")
    return replicated * 96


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
            build_rows = filter_size(root, sql, {"files": []} if fixture else manifest,
                                     None if fixture else BASE/"sizes"/f"{root.name}.json")
        for strategy in args.variants or VARIANTS[q]:
            if strategy not in VARIANTS[q]:
                raise ValueError(f"unsupported Q{q} strategy {strategy}")
            for policy in args.filters or (["off", "never", "build"] if q == 12 else ["off"]):
                if q != 12 and policy != "off":
                    raise ValueError("filters require Q12")
                settings = dict(JOIN_STRATEGY=strategy, JOIN_FILTER=policy, JOIN_BUILD_ROWS=str(build_rows))
                name = f"q{q}-{strategy}-{policy}"
                dest = args.dest/name
                replica = 0 if fixture else preflight(q, strategy, policy, root, manifest["rows"],
                                                      build_rows, args.previous)
                print(root.name, name, flush=True)
                run(args.build, dest, root, 1, sql, "fused", "joins", settings=settings)
                rows = validate_result(dest/"result.tsv", reference)
                stats = summarize(dest)
                if not stats["peer_consistent"]:
                    raise ValueError(f"{name}: unreconciled exchange traffic")
                if policy == "off" and stats["filters_pushed"]:
                    raise ValueError("unexpected runtime filter")
                stats.update(query=q, scale=root.name, strategy=strategy, policy=policy,
                             build_rows=build_rows, rows=rows, mode="fused",
                             replica_budget_estimate=replica)
                if policy!="off":
                    stats["filter_status"] = ("published" if stats["filters_pushed"] == 4
                                              else "partial or unpublished")
                if not fixture:
                    check_manifest(root, BASE / "validation" / f"{root.name}.json")
                    stats["table_rows"] = {t: manifest["rows"][t] for t in TABLES[q]}
                    stats["table_bytes"] = sum(f["size"] for f in manifest["files"]
                                               if f["path"].split("/")[0] in TABLES[q])
                    if root.name=="sf1000":
                        answer = Path("/home/aocsa/tpch-rs-1000-expected")/f"q{q:02d}.parquet"
                        if answer.exists():
                            validate(dest/"result.tsv", duckdb.read_parquet(str(answer)).fetchall())
                            stats["secondary_check"]=str(answer)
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
    parser.add_argument("--previous", type=Path, help="Require a verified lower-scale run for each join arm")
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
