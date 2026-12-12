"""Recheck saved trials and emit a compact machine-readable report on stdout."""
import argparse
import csv
import json
from pathlib import Path

from join_reference import validate_result
from join_stats import summarize
from validate_datasets import check_manifest


def samples(path):
    if not path.is_file():
        return {}
    with path.open() as f:
        reader = csv.reader(f, delimiter="\t")
        next(reader)
        totals = [list(map(int, r[1:])) for r in reader]
    if not totals or any(len(r) != 4 for r in totals):
        raise ValueError(f"Incomplete NVML samples: {path}")
    return {
        "nvml_samples": len(totals),
        "nvml_rank_peak_bytes": max(max(row) for row in totals),
        "nvml_concurrent_peak_bytes": max(map(sum, totals)),
    }


def audit(folder, refs):
    saved = json.loads((folder / "verified.json").read_text())
    metrics = summarize(folder)
    if not metrics["peer_consistent"] or any(saved[k] != v for k, v in metrics.items()):
        raise ValueError(f"Changed or inconsistent counters: {folder}")
    q = saved["query"]
    if (refs / f"q{q}.sql").read_bytes() != (folder / "query.sql").read_bytes():
        raise ValueError(f"SQL does not match reference: {folder}")
    validate_result(folder / "result.tsv", refs / f"q{q}.json")
    logs = [(folder / f"rank-{i}.log").read_text() for i in range(4)]
    joins = {12: 1, 3: 2, 5: 5}[q]
    if any("All tests passed" not in log or log.count("HashJoin ") != joins for log in logs):
        raise ValueError(f"Unverified rank or unexpected join count: {folder}")
    if sum('Output "result"' in log for log in logs) != 1:
        raise ValueError(f"Expected one output: {folder}")
    if q == 3 and "TopN 10 " not in logs[0].split('Output "result"')[-1]:
        raise ValueError(f"No global Top-10: {folder}")
    if q == 3:
        local = saved["strategy"] != "gather-all"
        if any(("TopN 10 " in log.split('Output "result"')[0]) != local for log in logs):
            raise ValueError(f"Wrong local Top-10 placement: {folder}")
    if q == 5:
        pair = "[l_suppkey, c_nationkey] = [s_suppkey, s_nationkey]"
        if any(pair not in log for log in logs):
            raise ValueError(f"Composite supplier key missing: {folder}")
    if q == 12:
        for log in logs:
            if ("broadcast" in log) != (saved["strategy"] == "broadcast"):
                raise ValueError(f"Distribution mismatch: {folder}")
            if saved["policy"] == "off":
                if "RuntimeFilterSource" in log:
                    raise ValueError(f"Unexpected runtime filter: {folder}")
            elif f"column=o_orderkey wait={saved['policy']}" not in log:
                raise ValueError(f"Filter policy mismatch: {folder}")
        if saved["policy"] != "off" and saved["strategy"] == "partitioned":
            if "1001" not in metrics["per_edge"]:
                raise ValueError(f"Missing cross-rank filter merge: {folder}")
    record = {k: v for k, v in saved.items() if k not in ("per_rank", "per_edge")}
    record.update(samples(folder / "nvml.tsv"))
    record.update(
        source=str(folder),
        metadata_disconnects=sum(log.count("nixl_p2p_metadata_backend.cpp") for log in logs),
        input_rows_per_s=sum(saved["table_rows"].values()) * 1000 / saved["execution_ms"],
        # This is logical peer data, not disk or NIC throughput.
        peer_bytes_per_s=metrics["peer_bytes"] * 1000 / saved["execution_ms"],
        payload_per_input_row=metrics["peer_bytes"] / sum(saved["table_rows"].values()),
        filter_peer_bytes=metrics["per_edge"].get("1001", {}).get("sent_bytes", 0),
        filter_status=("off" if saved["policy"] == "off" else
                       "published" if saved["filters_pushed"] == 4 else "partial or unpublished"),
    )
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+", type=Path)
    parser.add_argument("--base", type=Path, default=Path("/tmp/dist/tpch-joins"))
    args = parser.parse_args()
    verified = set()
    for folder in args.runs:
        for dest in sorted(folder.glob("q*")):
            if not dest.is_dir():
                continue
            scale = json.loads((dest / "verified.json").read_text())["scale"]
            if scale not in verified:
                check_manifest(Path("/tmp/tpch") / scale, args.base / "validation" / f"{scale}.json")
                verified.add(scale)
            print(json.dumps(audit(dest, args.base / "refs" / scale)))


if __name__ == "__main__":
    main()
