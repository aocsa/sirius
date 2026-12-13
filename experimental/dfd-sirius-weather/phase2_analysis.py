"""Build a report exclusively from saved, verified Phase 2 trials."""
import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path
import re
import sqlite3
from statistics import median

from join_report import phase2_audit
from phase2_io import _duration
from phase2_nixl import summarize as lifecycle


def spread(values):
    return dict(median=median(values), minimum=min(values), maximum=max(values))


def read_ranges(folder):
    """Decompose excess service into repeated offsets vs non-requested ranges."""
    requests, reads = defaultdict(list), defaultdict(list)
    returned = 0
    for path in folder.glob("rank-*.io.tsv"):
        with path.open() as stream:
            events = csv.reader(stream,delimiter="\t",quoting=csv.QUOTE_NONE)
            next(events)
            for _,_,_,kind,_,offset,size,result,filename in events:
                if kind=="request":
                    group,length=requests,int(size)
                elif kind in ("uring_direct","uring_buffered","pread","cufile") and int(result)>0:
                    group,length=reads,int(result)
                    returned+=length
                else:
                    continue
                group[filename].append((int(offset), int(offset)+length))
    unique=sum(_duration(events) for events in reads.values())
    wanted=sum(_duration(events) for events in requests.values())
    union=sum(_duration(reads[f]+requests[f]) for f in set(reads)|set(requests))
    return dict(completed=returned, unique_read=unique, unique_requested=wanted,
                repeated_reads=returned-unique, outside_request=union-wanted,
                requested_not_observed=union-unique)


def measurements(r):
    """Inclusive unions can overlap. These columns are not an additive breakdown."""
    io, ops = r["io"], r["ops"]
    fields = {k:r[k] for k in (
        "planning_ms", "startup_ms", "execution_ms", "end_to_end_ms",
        "peer_bytes", "gpu_peak_bytes", "filter_peer_bytes", "spill_bytes")}
    fields.update({k:io[k] for k in (
        "completed_bytes", "requested_bytes", "metadata_completed_bytes", "prefetch_completed_bytes",
        "demand_completed_bytes", "cache_hit_bytes", "cache_miss_bytes", "cache_fill_bytes",
        "bytes_per_query_second", "bytes_per_active_second")})
    fields.update({k.replace("_ns","_ms"):io[k]/1e6 for k in (
        "active_read_ns","read_parquet_ns","demand_wait_ns","exposed_wait_ns","prefetch_wait_ns")})
    for op in ("GPU_SCAN","HASH_JOIN","join_probe","join_build","aggregate","FILTER",
               "filter_applied","filter_wait","filter_merge","EXCHANGE_SINK","send_peer",
               "pack_plan","pack_until_ready","ready_to_post","queue_full","transport_write",
               "exchange_input_wait","all_operators"):
        if op in ops:
            fields[op+"_ms"]=ops[op]["union_ms"]
    if "join_probe" in ops:
        fields["probed_rows"]=ops["join_probe"]["rows_in"]
    for table, counters in r["tables"].items():
        fields[table+"_bytes"]=counters["completed_bytes"]
        fields[table+"_read_ms"]=counters["active_read_ns"]/1e6
    for key,v in r["last"].items():
        if key.endswith("_ms") and isinstance(v,(float,int)):
            fields["last_"+key]=v
    if r.get("publication_ms"):
        fields["last_publication_ms"]=max(r["publication_ms"])
    for key in ("host_bytes","host_Bps","host_background_Bps"):
        if key in r:
            fields[key]=r[key]
    fields["cache_fraction_before_release"]=r["residency"]["before_release"]
    return fields


def paired(records):
    pairs = {}
    for r in records:
        match = re.fullmatch(r"(nvme|ram|nfs)-pair(\d+)-(off|build)",Path(r["path"]).name)
        if not match:
            continue
        tier,i,policy=match.groups()
        if not r["accepted"] or r["tier"]!=tier or r["policy"]!=policy or r["sf"]!="sf100":
            raise ValueError(r["path"])
        cell=pairs.setdefault(tier,{}).setdefault(int(i),{})
        if policy in cell:
            raise ValueError("duplicate trial")
        cell[policy]=r
    summary={}
    for tier in ("nvme","ram","nfs"):
        group=pairs[tier]
        if set(group)!=set(range(1,6)) or not all(set(p)=={"off","build"} for p in group.values()):
            raise ValueError(f"incomplete matched series: {tier}")
        for i,p in group.items():
            if (p["off"]["monotonic_ns"] < p["build"]["monotonic_ns"]) != (i%2==1):
                raise ValueError(f"unexpected ordering: {tier} {i}")
        tier_stats={}
        for policy in ("off","build"):
            arm=[p[policy] for p in group.values()]
            rows=[measurements(r) for r in arm]
            tier_stats[policy]={k:spread([v[k] for v in rows])
                                for k in sorted(set.intersection(*(set(v) for v in rows)))}
            tier_stats[policy]["background_flags"]=sum(bool(r.get("host_contamination_possible")) for r in arm)
            tier_stats[policy]["cache_states"]=sorted({r["cache_state"] for r in arm})
        diffs=[group[i]["build"]["execution_ms"]-group[i]["off"]["execution_ms"] for i in sorted(group)]
        tier_stats["build_minus_off_ms"]=dict(spread(diffs),pairs=diffs)
        summary[tier]=tier_stats
    return summary


def gpu_trace(db_path, trial):
    """Join CUPTI events to the measured rank processes and execution barrier."""
    info=json.loads((trial/"host.json").read_text())
    db=sqlite3.connect(db_path.resolve().as_uri()+"?mode=ro", uri=True)
    try:
        epoch=db.execute("select utcEpochNs from TARGET_INFO_SESSION_START_TIME").fetchone()[0]
        begin=info["start"]["wall_ns"]-epoch
        end=info["end"]["wall_ns"]-epoch
        tables={row[0] for row in db.execute("select name from sqlite_master where type='table'")}
        if "CUPTI_ACTIVITY_KIND_KERNEL" not in tables:
            raise ValueError("CUPTI did not capture kernels; do not infer zero device work")
        result={"trace":str(db_path),"execution_ms":(end-begin)/1e6, "ranks":[]}
        for rank,worker in enumerate(info["workers"]):
            pid=worker["pid"]
            args=(pid,begin,end)
            pred="((globalPid >> 24) & 16777215)=? AND end>? AND start<?"
            kernels=db.execute(f"""select start,end,s.value from CUPTI_ACTIVITY_KIND_KERNEL k
                join StringIds s on k.shortName=s.id where {pred}""",args).fetchall()
            copies=db.execute(f"select start,end from CUPTI_ACTIVITY_KIND_MEMCPY where {pred}",args).fetchall()
            if not kernels:
                raise ValueError(f"No kernel activity captured for rank {rank}")
            spans=[(max(begin,a),min(end,b)) for a,b,_ in kernels]
            copies=[(max(begin,a),min(end,b)) for a,b in copies]
            decode=[span for span,(_,_,name) in zip(spans,kernels) if re.search(
                "decode|decompress|parquet|snappy|unsnap|pages_to_columns|compute_page_string_sizes",name,re.I)]
            result["ranks"].append(dict(rank=rank,pid=pid,kernels=len(spans),
                kernel_ms=_duration(spans)/1e6,copy_ms=_duration(copies)/1e6,
                kernel_or_copy_ms=_duration(spans+copies)/1e6,
                decode_name_match_ms=_duration(decode)/1e6,
                first_kernel_from_start_ms=(min(a for a,b in spans)-begin)/1e6,
                last_kernel_from_start_ms=(max(b for a,b in spans)-begin)/1e6))
        return result
    finally:
        db.close()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out",type=Path)
    parser.add_argument("--base",type=Path, default=Path("/tmp/dist/tpch-joins"))
    parser.add_argument("--groups",nargs="+",default=["pilot","storage","confirm","q5"])
    args=parser.parse_args()
    out=args.out
    records=[]
    for group in args.groups:
        for dest in sorted((out/group).glob("*/trial.json")):
            records.append(phase2_audit(dest.parent,args.base))
    result={}
    if "storage" in args.groups:
        result["paired"]=paired(records)
    for r in records:
        if "io" in r and ("-pair" in r["path"] or r["sf"]=="sf1000"):
            r["ranges"]=read_ranges(Path(r["path"]))
            if r["ranges"]["completed"]!=r["io"]["completed_bytes"]:
                raise ValueError(f"counter disagreement {r['path']}")
    result["controls"]={str(Path(r["path"]).relative_to(out)):measurements(r)
        for r in records if r["accepted"] and "io" in r and "-pair" not in r["path"]}
    result["pilot_overhead_percent"]={}
    for policy in ("off","build"):
        arms={r["baseline"]:r for r in records if r["sf"]=="sf10" and not r["scan"] and r["policy"]==policy}
        if len(arms)==2:
            result["pilot_overhead_percent"][policy]=100*(arms[False]["execution_ms"]/arms[True]["execution_ms"]-1)
    legacy=[lifecycle(Path(r["source"])) for r in map(json.loads,(args.base/"verified.jsonl").read_text().splitlines())]
    result["previous_metadata"]={"trials":len(legacy),"affected":sum(bool(r["metadata_disconnects"]) for r in legacy),
                                 "disconnects":sum(r["metadata_disconnects"] for r in legacy),
                                 "get_prefix":sum(r["get_prefix_count"] for r in legacy)}
    events=[]
    for r in records:
        if not r["baseline"]:
            folder=Path(r["path"])
            events.append(dict(path=str(folder),**lifecycle(folder)))
    result["metadata"]={"trials":len(events),"affected":sum(bool(r["metadata_disconnects"]) for r in events)}
    for key in ("get_prefix_count","metadata_disconnects","metadata_retries","invalidations","exchange_error_events","stall_events"):
        result["metadata"][key]=sum(r[key] for r in events)
    warnings=[x for r in events for x in r["disconnects"]]
    result["metadata"]["nearby_events"]=sum(bool(x["nearby"]) for x in warnings)
    result["metadata"]["phases"]=sorted({x["phase"] for x in warnings})
    result["metadata"]["hello_count"]=sum(len(rank["received_hellos"]) for event in events
                                          for rank in event["ranks"])
    result["metadata"]["known_peer_errors"]=sum(len(event["known_peer_errors"]) for event in events)
    result["gpu"]={}
    for name in ("trace-on","trace-off"):
        db_path=out/f"{name}.sqlite"
        if db_path.exists():
            trial=out/"diagnostic"/name
            if not phase2_audit(trial,args.base)["accepted"]:
                raise ValueError(f"unverified profile {name}")
            result["gpu"][name]=gpu_trace(db_path,trial)
    (out/"audit.jsonl").write_text("".join(json.dumps(r)+"\n" for r in records))
    (out/"summary.json").write_text(json.dumps(result,indent=2,allow_nan=False)+"\n")
    print(len(records),"trials,",sum(r["accepted"] for r in records),"strict passes", result["metadata"])


if __name__=="__main__":
    main()
