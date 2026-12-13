"""Reproduce the fastest matched pair, or all five tuned pairs. No retries."""

import argparse
import json
import statistics
import subprocess

from common import (
    G,
    active,
    bin_dfd,
    data,
    devices,
    extension,
    gateway,
    inventory,
    lib,
    log,
    output,
    query_files,
    root,
    sha,
    sockets,
    source,
    spill_dir,
    topology,
    verify_data,
)
from harness import gpu, mem, session

orders = [
    "q6 q1 q12 q12-filter q3 q5",
    "q1 q12-filter q12 q3 q5 q6",
    "q12 q12-filter q3 q5 q6 q1",
    "q12-filter q3 q5 q6 q1 q12",
    "q3 q5 q6 q1 q12 q12-filter",
]


def check_build():
    def git(*args):
        return subprocess.check_output(
            ["git", "-C", str(source), *args], text=True
        ).strip()

    revision = git("rev-parse", "HEAD")
    assert not git(
        "diff",
        "--name-only",
        "HEAD",
        "--",
        "experimental/dfd-sirius",
        "src",
        "rust",
        "gateway",
        "include",
    ), "use clean tracked sources"
    for path in (bin_dfd, extension, gateway, lib):
        assert path.is_file(), path
    for path in (bin_dfd, extension):
        deps = subprocess.check_output(["ldd", str(path)], text=True)
        assert "not found" not in deps, deps
        line = next(s for s in deps.splitlines() if "libsirius.so.0 =>" in s)
        assert lib.samefile(line.split("=>", 1)[1].strip().split(" (")[0]), line
    assert "matrix" in subprocess.check_output([str(bin_dfd), "--help"], text=True)
    stamp = bin_dfd.parent / "sf1000-build.json"
    assert stamp.is_file(), "run replay.sh build first"
    built = json.loads(stamp.read_text())
    assert built["revision"] == revision, "source revision changed; rebuild"
    assert built["sha256"] == {
        str(p): sha(p) for p in [bin_dfd, extension, gateway, lib]
    }, "binary changed; rebuild"
    for q in orders[4].split():
        sql, ref = query_files(q)
        assert sql.is_file() and json.loads(ref.read_text())
    print("Code, query files and linkage OK", revision, devices, lib)
    return revision


def summary(path, cases):
    raw = list(map(json.loads, (path / "raw.jsonl").read_text().splitlines()))
    trials = [r for r in raw if r["kind"] == "trial"]
    assert [r["case"] for r in trials] == cases and len(trials) == 6
    assert [r["case"] for r in raw if r["kind"] == "prime"] == ["q6"]
    assert json.loads((path / "meta.jsonl").read_text().splitlines()[-1])["success"]
    for row in trials:
        assert (
            row["rows"]
            == {"q3": 10, "q5": 5, "q6": 1, "q1": 4, "q12": 2, "q12-filter": 2}[
                row["case"]
            ]
        )
        assert 0 < row["elapsed_ms"] <= 100000, "query outside the 100 s budget"
    times = {r["case"]: r["elapsed_ms"] / 1000 for r in trials}
    return {
        "setup_s": trials[0]["setup_ms"] / 1000,
        "seconds": times,
        "suite_s": sum(times.values()),
    }


def run_pairs(mode):
    results = []
    for r in [5] if mode == "fastest" else range(1, 6):
        cases = orders[r - 1].split()
        for engine in ["dfd", "native"] if r % 2 else ["native", "dfd"]:
            label = f"m{r}-tuned-{engine}"
            session(label, engine, cases)
            row = dict(round=r, engine=engine, **summary(output / label, cases))
            results.append(row)
            log(row)
            (output / "results.json").write_text(json.dumps(results, indent=2))
    for e in ["native", "dfd"]:
        totals = [r["suite_s"] for r in results if r["engine"] == e]
        print(
            e,
            "median suite seconds" if len(totals) > 1 else "round 5 seconds",
            statistics.median(totals),
        )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["check", "fastest", "five"])
    args = parser.parse_args()
    if any(
        any(ch in str(p) for ch in "'\n\r*?[]") for p in [root, source, output, data]
    ):
        raise SystemExit("Use plain paths without quotes, wildcards or newlines.")
    revision = check_build()
    topology()
    files = inventory()
    assert len(files) == 3002 and sum(s[0] for s in files.values()) == 367838386409, (
        "wrong DATA/sf1000 files or bytes"
    )
    available, local = mem()
    usage = gpu()
    log(
        "GPU count by NUMA",
        dict(sockets),
        "memory available GiB",
        available / G,
        "GPU MiB and utilization",
        usage,
    )
    assert len(usage) == 4 and max(r[0] for r in usage) < 500, "GPU in use"
    assert available >= 528 * G and all(
        local[n] >= (120 * k + 24) * G for n, k in sockets.items()
    ), "insufficient host memory"
    assert not output.exists() and not output.is_relative_to(data), (
        "choose an unused OUT outside the dataset"
    )
    if args.mode == "check":
        return
    output.mkdir(parents=True, exist_ok=False)
    spill_dir.mkdir()
    config = (root / "tuned.yaml").read_text()
    key = "downgrade_root_dirs: __REPLAY_SPILL__"
    assert config.count(key) == 1
    active.write_text(
        config.replace(key, "downgrade_root_dirs: " + json.dumps(str(spill_dir)))
    )
    (output / "config.sha256").write_text(sha(active))
    (output / "versions.json").write_text(
        json.dumps(
            {
                "revision": revision,
                "devices": devices,
                "sha256": {
                    str(p): sha(p) for p in [bin_dfd, extension, gateway, lib, active]
                },
                "hardware": subprocess.check_output(["nvidia-smi", "-L"], text=True),
            },
            indent=2,
        )
    )
    verify_data()
    run_pairs(args.mode)


if __name__ == "__main__":
    main()
