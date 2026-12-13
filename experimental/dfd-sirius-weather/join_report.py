"""Recheck saved trials and emit a compact machine-readable report on stdout."""
import argparse
import csv
import json
from pathlib import Path

from join_reference import validate_result
from join_stats import summarize, timeline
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
    parser.add_argument("--phase2", action="store_true", help="Audit instrumented Q12 or Q5 trials")
    args = parser.parse_args()
    verified = set()
    for folder in args.runs:
        if args.phase2:
            for path in sorted(folder.glob("*/trial.json")):
                print(json.dumps(phase2_audit(path.parent, args.base)))
            continue
        for dest in sorted(folder.glob("q*")):
            if not dest.is_dir():
                continue
            scale = json.loads((dest / "verified.json").read_text())["scale"]
            if scale not in verified:
                check_manifest(Path("/tmp/tpch") / scale, args.base / "validation" / f"{scale}.json")
                verified.add(scale)
            print(json.dumps(audit(dest, args.base / "refs" / scale)))


def phase2_audit(dest, base):
    """Audit saved data without needing the temporary replicas to remain mounted."""
    def load(name):
        return json.loads((dest/f"{name}.json").read_text())
    trial, host, stats = load("trial"),load("host"),summarize(dest)
    sf, q = trial["sf"],trial["query"]
    evidence = dest.parent.parent
    passed = (dest/"verified.json").exists()
    if stats != load("verified" if passed else "excluded"):
        raise ValueError(f"counter mismatch {dest}")
    if passed and not stats["peer_consistent"]:
        raise ValueError(f"traffic mismatch {dest}")
    query = base/"refs"/sf/f"q{q}"
    if (dest/"query.sql").read_bytes() != query.with_suffix(".sql").read_bytes():
        raise ValueError(f"SQL changed {dest}")
    if trial["scan"]:
        counts = json.loads((base/"validation"/f"{sf}.json").read_text())["rows"]
        if int((dest/"result.tsv").read_text()) != counts[trial["scan"]]:
            raise ValueError(f"invalid control count {dest}")
    else:
        validate_result(dest/"result.tsv",query.with_suffix(".json"))
    fingerprints = {trial["scan"] or trial["policy"]: host["fingerprint"]}
    fingerprints.update({f"splits-{t}":v for t,v in host["splits"].items()})
    for name, digest in fingerprints.items():
        if (evidence/"fingerprints"/f"{sf}-q{q}-{name}").read_text().strip()!=digest:
            raise ValueError(f"plan or split mismatch {dest}")
    result = dict(trial, path=str(dest), accepted=passed, **{
        k:v for k,v in stats.items() if k not in ("per_edge","per_rank")})
    result["filter_peer_bytes"]=stats["per_edge"].get("1001",{}).get("sent_bytes",0)
    if trial["baseline"]:
        return result
    events = load("nixl")
    for k in ("metadata_disconnects","get_prefix_count","stall_events","invalidations",
              "metadata_retries","exchange_error_events","trace_complete","all_ranks_passed"):
        result[k]=events[k]
    if not events["all_ranks_passed"] or not events["trace_complete"] or events["exchange_error_events"]:
        raise ValueError(f"incomplete lifecycle {dest}")
    if trial["ledger"]:
        ledger = load("ledger")
        for k in ("pairs","missing","duplicates","unexplained_pairs","host_landings",
                  "host_padding_bytes","unexplained_abs_bytes","byte_mismatches","transfer_mismatches"):
            result[k] = ledger[k]
        return result
    io,ops = load("io"), load("ops")
    durations = timeline(dest)
    result["last"]=durations
    result["io"]=io["totals"]
    result["tables"]=io["per_table"]
    result["ops"]=ops["union"]
    if trial["policy"]=="build":
        mask=ops["union"].get("filter_applied",ops["union"].get("DYNAMIC_FILTER"))
        if stats["filters_pushed"]!=4 or not mask or not mask["rows_in"] or mask["rows_out"]>=mask["rows_in"]:
            raise ValueError(f"filter application not verified {dest}")
        result["probe_rows_in"],result["probe_rows_out"]=mask["rows_in"],mask["rows_out"]
        result["publication_ms"]=[(r["filter_published"]["first_ns"]-host["start"]["monotonic_ns"])/1e6
                                  for r in ops["ranks"].values() if "filter_published" in r]
    physical_key={"nvme":"device_read_bytes","nfs":"nfs_server_read_bytes"}.get(trial["tier"])
    result["residency"]={k:host[k]["fraction"] for k in ("initial","before_release","after")}
    result["cache_state"]=("memory" if not physical_key else "client-cold before planning"
                           if host["initial"]["cached"]==0 else "uncontrolled client cache")
    if physical_key and "device_read_bytes" in host["execution"] and dest.parent.name!="pilot":
        exe, bg = host["execution"],host["background"]
        observed=exe[physical_key]
        direct=io["totals"]["observed_bytes_by_method"].get("uring_direct",0)
        result.update(host_bytes=observed, host_background_Bps=bg[physical_key]*1e9/bg["monotonic_ns"],
                      host_Bps=observed*1e9/exe["monotonic_ns"],
                      host_contamination_possible=(abs(observed-direct)>max(10**7,direct*.05)
                        or bg[physical_key]/bg["monotonic_ns"] > .05*observed/exe["monotonic_ns"]))
    return result


if __name__ == "__main__":
    main()
