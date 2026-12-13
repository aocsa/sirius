"""Offline only. Validate the benchmark design before publishing trial evidence."""

import argparse
import json
from collections import defaultdict
from pathlib import Path
from statistics import median


def require(ok, message):
    if not ok:
        raise ValueError(message)


def read(path):
    with path.open() as f:
        rows = [json.loads(line) for line in f]
    require(rows and rows[0]["kind"] == "run", f"missing run header: {path}")
    return rows[0], rows[1:]


def identity(trial):
    workers = trial["metrics"]["workers"]
    require(len({w["pid"] for w in workers}) == len(workers) == 4, "rank count")
    for w in workers:
        require(w["connections"] == 1 and w["active_queries"] == 0, "rank lifecycle")
        require(min(w["pid"], w["pool_id"], w["exchange_id"], w["engine_id"]) > 0,
                "missing identity")
    return (trial["metrics"]["generation"],
            [(w["pid"], w["engine_id"], w["pool_id"], w["exchange_id"]) for w in workers])


def compact(trial, teardown=None):
    m = trial["metrics"]
    workers = m["workers"]
    row = {key: trial[key] for key in ("kind", "transport", "case", "arm", "pair",
                                      "request", "rows", "elapsed_ms", "plan_ms",
                                      "setup_ms", "channels_ms")}
    row.update({key: value for key, value in m.items() if key != "workers"})
    row.update(teardown_ms=teardown, ranks=identity(trial)[1],
               native_ms=[w["native_ms"] for w in workers],
               rss_bytes=[w["rss_bytes"] for w in workers],
               allocated_bytes=[w["allocated_bytes"] for w in workers],
               rss_drift_bytes=[d["rss_bytes"] for d in trial["drift"]],
               allocated_drift_bytes=[d["allocated_bytes"] for d in trial["drift"]])
    return row


def span(xs):
    return f"{median(xs):,.2f} [{min(xs):,.2f}–{max(xs):,.2f}]"


def check_soak(path, records, report):
    header, rows = read(path)
    cases = [i["case"] for i in header["inputs"]]
    require(header["mode"] == "soak" and len(cases) == 9, "wrong soak matrix")
    require(len(rows) == 102 and rows[-1]["kind"] == "soak_complete"
            and rows[-2]["kind"] == "teardown", "incomplete soak")
    first = identity(rows[0])
    for i, row in enumerate(rows[:100]):
        require(identity(row) == first and row["metrics"]["request"] == i + 1
                and row["case"] == cases[i % len(cases)], "soak discontinuity")
        records.append(compact(row))
    details = []
    for key in ["rss_bytes", "allocated_bytes"]:
        peaks = [max(r[key][rank] for r in records[:9]) for rank in range(4)]
        drifts = [r[key][rank] - peaks[rank] for rank in range(4) for r in records[9:]]
        require(max(drifts) <= header["max_drift_mib"] * 2**20, "soak memory bound")
        details.append(f"- {key}: maximum growth above each rank’s first-cycle peak "
                       f"{max(drifts)/2**20:,.2f} MiB; maximum observed "
                       f"{max(max(r[key]) for r in records)/2**20:,.2f} MiB per rank.")
    report.extend(["## Mixed soak", "", "100 reference-checked requests in one generation; "
                   "four stable PIDs, engines, pools and exchanges. Each rank accepted one "
                   "control connection and reported no active queries at every sample.",
                   "", *details, f"- Drain: {rows[-2]['teardown_ms']:,.2f} ms.", ""])
    return header


def describe(transport, case, arms, report):
    cold, warm = arms["cold"], arms["warm"]
    deltas = [a["elapsed_ms"] - b["elapsed_ms"] for a, b in zip(cold, warm)]
    report.extend([f"### {transport.upper()} · {case}", "",
                   f"- End to end: cold {span([r['elapsed_ms'] for r in cold])}; "
                   f"warm {span([r['elapsed_ms'] for r in warm])}. "
                   f"Paired savings {span(deltas)} ms.",
                   "- Savings in pair order (ms): " + ", ".join(f"{v:,.2f}" for v in deltas) + "."])
    for arm in ("cold", "warm"):
        trials = arms[arm]
        def mid(k):
            return median(r[k] for r in trials)
        native = median(max(r["native_ms"]) for r in trials)
        rss = max(max(r["rss_bytes"]) for r in trials) / 2**20
        drift = [v for r in trials for v in r["rss_drift_bytes"]]
        report.append(
            f"- {arm.title()} medians (ms): setup {mid('setup_ms'):.2f} "
            f"(channels {mid('channels_ms'):.2f}), plan {mid('plan_ms'):.2f}, "
            f"encode sample {mid('encode_ms'):.3f}, prepare {mid('prepare_ms'):.2f}, "
            f"execute {mid('execute_ms'):.2f} (slowest native rank {native:.2f}), "
            f"result {mid('result_ms'):.2f}, metrics {mid('metrics_ms'):.2f}, "
            f"drain {mid('teardown_ms'):.2f}. Median bytes: control {mid('control_bytes'):,}, "
            f"Arrow {mid('arrow_bytes'):,}, peers {mid('peer_bytes'):,}. "
            f"Max rank RSS {rss:,.2f} MiB."
            + (f" Max rank growth from primer {max(drift)/2**20:,.2f} MiB." if drift else ""))
    report.append("")


def check_pairs(path, transport, soak, records, report, generations):
    header, rows = read(path)
    for key in ("config", "cache_policy", "gpus", "timeout_secs"):
        require(header[key] == soak[key], f"mismatched {key}")
    expected = [i for i in soak["inputs"] if transport == "uds"
                or i["case"] in ("weather", "q12-sf100", "q12-sf100-filter")]
    require(header["inputs"] == expected and header["transport"] == transport, "wrong inputs")
    rows = iter(rows)
    for item in expected:
        case = item["case"]
        arms = defaultdict(list)
        for pair in range(1, 6):
            for arm in (("cold", "warm") if pair % 2 else ("warm", "cold")):
                primer = next(rows) if arm == "warm" else None
                r, drain = next(rows), next(rows)
                require(r["kind"] == "trial" and drain["kind"] == "teardown", "arm incomplete")
                for event in [r, drain] + ([primer] if primer else []):
                    require((event["case"], event["arm"], event["pair"], event["transport"])
                            == (case, arm, pair, transport), "incorrect trial order")
                gen = identity(r)[0]
                require(gen not in generations, "cohort shared between arms")
                generations.add(gen)
                require(r["metrics"]["request"] == (2 if primer else 1), "wrong request")
                if primer:
                    require(primer["kind"] == "prime" and primer["metrics"]["request"] == 1
                            and identity(primer) == identity(r), "rank or channel replaced")
                    records.append(compact(primer))
                records.append(compact(r, drain["teardown_ms"]))
                arms[arm].append(records[-1])
        summary = next(rows)
        require(summary["kind"] == "summary" and summary["case"] == case, "no summary")
        describe(transport, case, arms, report)
    require(next(rows, None) is None, "unexpected extra results")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("soak", "uds", "tcp", "out"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    records = []
    report = ["# Persistent rank measurements", "",
              "Four RTX PRO 6000 GPUs on one Linux host, local NVMe, release builds. "
              "Cold means a fresh set of worker processes, **not** a cold page cache. "
              "See [method and limits](README.md) and [individual trials](trials.jsonl).", "",
              "All times in ms. End-to-end values and paired cold minus warm savings "
              "are median [min–max]. Setup is included only for cold; drain is always separate. "
              "Channels are part of setup and native time overlaps Execute. Do not sum medians.", ""]
    soak = check_soak(args.soak, records, report)
    generations = {records[0]["generation"]}
    for transport in ("uds", "tcp"):
        check_pairs(getattr(args, transport), transport, soak, records, report, generations)
    require(len(records) == 280 and len(generations) == 121, "incomplete evidence")
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "RESULTS.md").write_text("\n".join(report), encoding="utf-8")
    with (args.out / "trials.jsonl").open("w") as f:
        for row in records:
            print(json.dumps(row, separators=(",", ":"), allow_nan=False), file=f)


if __name__ == "__main__":
    main()
