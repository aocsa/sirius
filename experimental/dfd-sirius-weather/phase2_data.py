"""SF100 Q12 replicas: create in fresh private directories and clean by identity."""
from concurrent.futures import ThreadPoolExecutor
import errno
import json
import os
from pathlib import Path
import shutil
import tempfile

from tpch import BASE, filter_size
from validate_datasets import DATA, check_manifest, check_replica, checksum

OUT = Path(os.environ.get("BRIDGE_PHASE2_DIR","/tmp/dist/tpch-phase2")).resolve()
TIERS = {"ram": Path("/dev/shm"), "nfs": Path.home()}
PREFIX = ".phase2-q12-"


def source(sf):
    return check_manifest(DATA / sf, BASE / "validation" / f"{sf}.json")


def record(tier):
    return OUT / f"{tier}-replica.json"


def inputs(tier, sf):
    manifest = source(sf)
    if tier == "nvme":
        root = DATA / sf
    else:
        saved = json.loads(record(tier).read_text())
        root = Path(saved["root"])
        check_replica(root, manifest, saved["inventory"])
    return root, manifest


def files(manifest):
    return [entry for entry in manifest["files"]
            if entry["path"].split("/")[0] in ("orders", "lineitem")]


def copy_tier(tier, manifest):
    base = TIERS[tier]
    if record(tier).exists():
        inputs(tier, "sf100")
        return
    entries = files(manifest)
    size = sum(f["size"] for f in entries)
    free = shutil.disk_usage(base).free
    if free < size + 64 * 2**30:
        raise RuntimeError(f"insufficient free space on {base}")
    root = Path(tempfile.mkdtemp(prefix=PREFIX, dir=base))
    print("staging", tier, root, size, flush=True)
    allocations = set()
    try:
        for t in ("lineitem", "orders"):
            (root/t).mkdir()

        def copy(entry):
            dst = root / entry["path"]
            with (Path(manifest["root"])/entry["path"]).open("rb") as src, dst.open("xb") as out:
                try:
                    os.posix_fallocate(out.fileno(), 0, entry["size"])
                    allocations.add("reserved")
                except OSError as exc:
                    if exc.errno not in (errno.ENOSYS, errno.EOPNOTSUPP):
                        raise
                    allocations.add("write-checked")
                shutil.copyfileobj(src, out, 4 << 20)
                out.flush()
                os.fsync(out.fileno())

        with ThreadPoolExecutor(4) as pool:
            list(pool.map(copy, entries))
        inventory = check_replica(root, manifest)
        saved = dict(root=str(root), inode=root.stat().st_ino, device=root.stat().st_dev,
                     bytes=size, allocation=sorted(allocations), free_before=free, inventory=inventory)
        with record(tier).open("x") as out:
            json.dump(saved, out, indent=2)
        print("verified", tier, len(inventory), sorted(allocations), flush=True)
    except BaseException:
        shutil.rmtree(root)
        raise


def cleanup(tier):
    path = record(tier)
    saved = json.loads(path.read_text())
    if saved.get("removed"):
        return
    root = Path(saved["root"])
    if (root.parent != TIERS[tier] or not root.name.startswith(PREFIX) or root.is_symlink()
            or root.stat().st_uid != os.getuid() or root.stat().st_ino != saved["inode"]
            or root.stat().st_dev != saved["device"]):
        raise RuntimeError("replica identity changed")
    inputs(tier, "sf100")
    for rel in saved["inventory"]:
        (root/rel).unlink()
    for t in ("lineitem", "orders"):
        (root/t).rmdir()
    root.rmdir()
    path.write_text(json.dumps(dict(saved, removed=True), indent=2))


def prepare():
    OUT.mkdir(mode=0o700, parents=True, exist_ok=True)
    manifest = source("sf100")
    for item in files(manifest):
        if checksum(DATA/"sf100"/item["path"], False) != item["sha256"]:
            raise ValueError(item["path"])
    with ThreadPoolExecutor(2) as pool:
        futures = [pool.submit(copy_tier, tier, manifest) for tier in TIERS]
        for sf in ["sf10", "sf100", "sf1000"]:
            sql = (BASE / "refs" / sf / "q12.sql").read_text()
            rows = filter_size(DATA/sf, sql, source(sf), OUT/f"{sf}-size.json")
            print(sf, "build rows", rows, flush=True)
        for f in futures:
            f.result()


if __name__ == "__main__":
    import sys
    if sys.argv[1:] == ["prepare"]:
        prepare()
    elif sys.argv[1:] == ["cleanup"]:
        for tier in TIERS:
            cleanup(tier)
    else:
        raise SystemExit("expected prepare or cleanup")
