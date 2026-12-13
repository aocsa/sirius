"""Paths, input checks and GPU topology shared by the replay driver and harness."""

import json
import os
import subprocess
import time
from collections import Counter
from hashlib import file_digest
from pathlib import Path

if not __debug__:
    raise RuntimeError("Do not use python -O; it disables benchmark assertions.")
os.umask(0o077)
root = Path(__file__).resolve().parent
source = root.parents[2]
data = (Path(os.environ["DATA"]) / "sf1000").resolve()
output = Path(os.environ["OUT"]).resolve()
joins = root / "refs/sf1000"
lib = (source / "build/release/install/lib/libsirius.so").resolve()
extension = (
    source / "sirius-duckdb/build/release/extension/sirius/sirius.duckdb_extension"
)
gateway = source / "gateway/build/release/duckdb"
bin_dfd = Path(os.environ["CARGO_TARGET_DIR"]) / "release/dfd-sirius"
active = output / "tuned.yaml"
spill_dir = output / "spill"
G = 2**30
devices = [int(i) for i in os.environ.get("GPUS", "0,1,4,5").split(",")]
assert len(devices) == len(set(devices)) == 4 and min(devices) >= 0
gpu_list = ",".join(map(str, devices))
sockets = Counter()


def topology():
    sockets.clear()
    for device in devices:
        pci = (
            subprocess.check_output(
                [
                    "nvidia-smi",
                    "-i",
                    str(device),
                    "--query-gpu=pci.bus_id",
                    "--format=csv,noheader",
                ],
                text=True,
            )
            .strip()
            .lower()
        )
        bus = f"{int(pci.split(':')[0], 16):04x}:" + pci.split(":", 1)[1]
        node = int(Path(f"/sys/bus/pci/devices/{bus}/numa_node").read_text())
        assert node >= 0, f"unknown NUMA locality for {bus}"
        sockets[node] += 1
    assert sorted(sockets.values()) == [2, 2], (
        f"select two GPUs per NUMA node: {sockets}"
    )


def sha(p):
    with p.open("rb") as f:
        return file_digest(f, "sha256").hexdigest()


def record(path, **values):
    with path.open("a") as f:
        print(json.dumps(values), file=f, flush=True)


def log(*args):
    print(time.strftime("%H:%M:%S"), *args, flush=True)


def query_files(case):
    q = case.split("-")[0]
    return joins / (q + ".sql"), joins / (q + ".json")


def inventory():
    return {
        str(p.relative_to(data)): [p.stat().st_size, p.stat().st_mtime_ns]
        for p in data.glob("*/*.parquet")
    }


def check_data(dataset):
    stamp = json.loads((output / "validated.json").read_text())
    assert stamp["root"] == str(dataset) and stamp["files"] == inventory(), (
        "dataset changed"
    )
    return stamp


def verify_data():
    expected = {
        name: digest
        for digest, name in (
            line.split("  ", 1)
            for line in (root / "parquet.sha256").read_text().splitlines()
        )
    }
    before = inventory()
    assert len(expected) == 3002 and before.keys() == expected.keys(), (
        "wrong SF1000 inventory"
    )
    assert sum(x[0] for x in before.values()) == 367838386409, "wrong dataset size"
    log("Validating 367.84 GB before measurement; this may take several minutes")
    for i, (rel, digest) in enumerate(expected.items(), 1):
        if sha(data / rel) != digest:
            raise RuntimeError("not byte-identical to the source dataset: " + rel)
        if i % 500 == 0:
            log("SHA-256 verified", i)
    assert before == inventory(), "dataset changed during validation"
    (output / "validated.json").write_text(
        json.dumps({"root": str(data), "files": before})
    )
