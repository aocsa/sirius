"""Validate Q9 tables and recompute the comparison with Python 3."""
from pathlib import Path
from statistics import mean
import csv
import json

ROOT = Path(__file__).resolve().parent


def rows(name):
    with (ROOT / name).open(encoding="utf-8") as source:
        return list(csv.DictReader(source))


runs = rows("runs.csv")
answers = rows("answers.csv")
workers = rows("worker-metrics.csv")
tasks = rows("task-intervals.csv")
probes = rows("read-checks.csv")
plans = json.loads((ROOT / "planning.json").read_text())
intervals = json.loads((ROOT / "long-intervals.json").read_text())
assert len(runs) == len(answers) == 8
assert len(tasks) == len(workers) == 4 * len(runs)
assert len(probes) == 12
assert all(float(p["GB_per_s"]) >= 20 and int(p["uncorrected_ecc"]) == 0
           for p in probes)
assert "allow_gds: false" in (ROOT / "config.yaml").read_text()
assert len({r["run"] for r in runs}) == len(runs)
for r in runs:
    key = r["run"]
    w = [i for i in workers if i["run"] == key]
    t = [i for i in tasks if i["run"] == key]
    a, = [i for i in answers if i["run"] == key]
    assert len(w) == len(t) == 4
    assert a["matched"] == "True" and int(a["rows"]) == 175
    assert float(a["worst_relative"]) <= 1e-6
    assert abs(sum(float(i["to_disk_source_gb"]) for i in w) -
               float(r["disk_source_gb"])) < 1e-5
    for k in ("errors", "io_errors", "cufile_arena", "oom_retries"):
        assert sum(int(i[k]) for i in w) == int(r[k])
    assert abs(float(r["delta_vs_ref_pct"]) -
               100 * (float(r["seconds"]) / 219.86 - 1)) < 1e-5
    assert all(int(i["identified_scan_intervals"]) > 0 for i in t)
    assert all(int(i["narrowing_log_entries"]) > 0 for i in w)
    assert len(intervals[key]) == 4
    assert all(int(i["lookup_log_entries"]) > 0 for i in w)
    assert all(i["allow_gds"] == "False" for i in w)
    assert len(plans["worker_planning_evidence"][key]) == 4

    n = sum(float(i["longest_identified_scan_s"]) >= 90 for i in t)
    assert n == int(r["workers_scan_ge_90s"])

print("Q9 at SF100000, one four-worker GB200 node per comparison")
for node in ("node16", "node13"):
    sample = [r for r in runs if r["node"] == node]
    assert "".join(r["arm"] for r in sample) == "ABBA"
    stalls = [r["run"] for r in sample if int(r["workers_scan_ge_90s"]) == 4]
    print(node, "trials with scan holds >=90 s on every worker", stalls)
    for r in sample:
        print(r["run"], r["seconds"], "s,", r["errors"], "errors")
    assert bool(stalls) == (node == "node16")
    if stalls:
        print("Exclude this node from the timing verdict.")
        continue
    assert all(int(r["cufile_arena"]) == 0 for r in sample)
    a, b = (mean(float(r["seconds"]) for r in sample if r["arm"] == arm)
            for arm in ("A", "B"))
    print(f"A mean {a:.3f} s, B mean {b:.3f} s")
    print(f"B versus A {100 * (b/a - 1):+.2f}%")
    print(f"B mean versus historical best {100 * (b/219.86 - 1):+.2f}%")
    print("B runs exceeding 8% over 219.86 s:",
          [r["run"] for r in sample
           if r["arm"] == "B" and float(r["seconds"]) > 219.86 * 1.08])
print("Timings include result export. All measured trials are listed.")
