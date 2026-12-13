"""Matched four-rank Q12 trials and a separate Q5 accounting diagnosis."""
import argparse
import json
import os
from pathlib import Path
import subprocess
from time import monotonic_ns

from join_reference import validate_result, TABLES
from join_stats import summarize
from phase2_data import BASE, OUT, filter_size, inputs
from phase2_host import Observer
from run import run
import phase2_io
import phase2_ledger
import phase2_nixl
import phase2_ops

POLICIES = ("off", "build")
TIERS = ("nvme", "ram", "nfs")


def save(path, data):
    path.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")


def pin(name, value):
    path = OUT / "fingerprints" / name
    path.parent.mkdir(exist_ok=True)
    if not path.exists():
        with path.open("x") as writer:
            writer.write(value + "\n")
    elif path.read_text().strip() != value:
        raise ValueError(f"changed program or splits: {name}")


def trial(build, dest, sf, tier, policy, *, scan=None, ledger=False, baseline=False, screen=False):
    query = 5 if ledger else 12
    root, manifest = inputs(tier, sf)
    tables = [scan] if scan else TABLES[query]
    refs = BASE / "refs" / sf
    sql = (refs / f"q{query}.sql").read_text()
    rows = 0 if ledger else filter_size(root, sql, manifest, OUT/f"{sf}-size.json", require_pinned=True)
    settings = {"JOIN_STRATEGY": "native" if ledger else "partitioned", "JOIN_FILTER": policy,
                "JOIN_BUILD_ROWS": str(rows), "BRIDGE_SPLITS": "1"}
    if scan:
        settings["BRIDGE_SCAN_CONTROL"] = scan
    os.environ.pop("BRIDGE_LEDGER", None)
    os.environ.pop("BRIDGE_SCAN_CONTROL", None)
    os.environ.pop("SIRIUS_TEST_SHARED_CONFIG_OVERRIDE", None)
    os.environ["BRIDGE_PHASE2"] = "1"
    if ledger:
        os.environ["BRIDGE_LEDGER"] = "1"
        if dest.name.endswith("80"):
            os.environ["SIRIUS_TEST_SHARED_CONFIG_OVERRIDE"] = str(BASE / "q5-pool80.yaml")
    worker = build / "baseline/weather-worker" if baseline else build / "weather-worker"
    desc = dict(query=query, sf=sf, tier=tier, root=str(root), scan=scan, policy=policy,
                build_rows=rows, baseline=baseline, ledger=ledger, worker=str(worker),
                pool=80 if os.getenv("SIRIUS_TEST_SHARED_CONFIG_OVERRIDE") else 40,
                screen=screen, monotonic_ns=monotonic_ns())
    print("START", dest.relative_to(OUT), flush=True)
    observer = Observer(dest, root, tables, screen and tier != "ram")
    try:
        timing = run(build, dest, root, 1, sql, "fused", "joins", settings=settings,
                     observer=observer, worker=worker)
    finally:
        if dest.exists():
            save(dest / "trial.json", desc)
            observer.save()
    inputs(tier, sf)
    pin(f"{sf}-q{query}-{scan or policy}", observer.info["fingerprint"])
    for name, fingerprint in observer.info["splits"].items():
        pin(f"{sf}-q{query}-splits-{name}", fingerprint)
    if scan:
        if int((dest / "result.tsv").read_text().strip()) != manifest["rows"][scan]:
            raise ValueError("scan row count mismatch")
    else:
        validate_result(dest/"result.tsv", refs/f"q{query}.json")
    stats = summarize(dest)
    if not all("All tests passed" in (dest/f"rank-{r}.log").read_text() for r in range(4)):
        raise ValueError("incomplete ranks")
    if stats["filters_pushed"] != (4 if policy == "build" else 0):
        raise ValueError("filter publication did not match policy")
    if not baseline:
        events = phase2_nixl.summarize(dest)
        save(dest/"nixl.json",events)
        if events["exchange_error_events"] or not events["trace_complete"]:
            raise ValueError("inspect NIXL peer lifecycle")
        if ledger:
            pairs = phase2_ledger.summarize(dest)
            save(dest/"ledger.json",pairs)
            if (pairs["sent_bytes"],pairs["received_bytes"]) != (stats["peer_bytes"],stats["peer_received_bytes"]):
                raise ValueError("incomplete exchange ledger")
        else:
            io = phase2_io.summarize(dest,timing["execution_ms"]/1e3)
            ops = phase2_ops.summarize(dest)
            save(dest/"io.json",io)
            save(dest/"ops.json",ops)
            if io["totals"]["unknowns"] or io["totals"]["backend_errors"] or set(io["per_table"])!=set(tables):
                raise ValueError("incomplete read accounting")
            if policy=="build" and not ({"filter_applied","DYNAMIC_FILTER"} & ops["union"].keys()):
                raise ValueError("filter application not observed")
    accepted = stats["peer_consistent"]
    if ledger:
        accepted &= not (pairs["unexplained_pairs"] or pairs["missing_ranks"])
    save(dest/("verified.json" if accepted else "excluded.json"), stats)
    print("PASS" if accepted else "EXCLUDED", dest.relative_to(OUT),
          round(timing["execution_ms"],2), "ms",stats["peer_bytes"],"sent bytes",flush=True)
    if not accepted and not ledger:
        raise ValueError("unreconciled peer traffic")


def campaign(args):
    b = args.build.resolve()
    def go(name, sf="sf100", tier="nvme", policy="off", **kw):
        dest = OUT / args.group / name
        if dest.exists():
            if args.resume and (dest/"verified.json").exists():
                return
            raise FileExistsError(dest)
        trial(b,dest,sf,tier,policy,**kw)

    if args.group == "pilot":
        for p in POLICIES:
            for base in ((True,False) if p=="off" else (False,True)):
                go(f"{p}-{'baseline' if base else 'hooks'}","sf10",policy=p,baseline=base)
        for table in TABLES[12]:
            go(table,"sf10",scan=table)
    elif args.group == "storage":
        # Client-cold screens where possible. A second screen serves as
        # warm-up for the matched pairs, not as a measured repetition.
        for p in POLICIES:
            for tier in TIERS:
                go(f"{tier}-screen-{p}",tier=tier,policy=p,screen=True)
        for tier in TIERS:
            for table in TABLES[12]:
                go(f"{tier}-scan-{table}",tier=tier,scan=table)
            go(f"{tier}-warmup",tier=tier)
        for i in range(5):
            offset = i % len(TIERS)
            for tier in TIERS[offset:]+TIERS[:offset]:
                for p in (POLICIES if i%2==0 else POLICIES[::-1]):
                    go(f"{tier}-pair{i+1}-{p}",tier=tier,policy=p)
    elif args.group == "confirm":
        for p in POLICIES:
            go(p, "sf1000",policy=p)
    elif args.group == "q5":
        for pool in (40,80):
            go(f"pool{pool}", "sf1000",ledger=True)
    else:
        go(args.name, args.sf, args.tier,args.policy,scan=args.scan,ledger=args.ledger)


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build",type=Path)
    parser.add_argument("group",choices=["pilot","storage","confirm","q5","diagnostic"])
    parser.add_argument("--resume",action="store_true")
    parser.add_argument("--name",default="trace")
    parser.add_argument("--sf",choices=["sf10","sf100","sf1000"],default="sf10")
    parser.add_argument("--tier",choices=TIERS,default="nvme")
    parser.add_argument("--policy",choices=POLICIES,default="off")
    parser.add_argument("--scan",choices=TABLES[12])
    parser.add_argument("--ledger",action="store_true")
    args=parser.parse_args()
    if Path(args.name).name!=args.name or args.name in (".",".."):
        parser.error("expected a new trial name")
    campaign(args)
