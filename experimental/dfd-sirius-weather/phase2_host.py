"""Same-host clocks and storage counters. No global cache manipulation."""
import ctypes
import hashlib
import json
import mmap
import os
from pathlib import Path
import re
from time import monotonic_ns, time_ns

from run import frames


def counters():
    # The partition stat is all zeroes on this node. The parent counts all
    # partitions, including unrelated traffic; keep the pre-release control.
    disk = Path("/sys/class/block/nvme0n1/stat").read_text().split()
    values = dict(monotonic_ns=monotonic_ns(), wall_ns=time_ns(),
                  device_read_bytes=int(disk[2])*512, read_ops=int(disk[0]),
                  device_write_bytes=int(disk[6])*512)
    home = False
    for line in Path("/proc/self/mountstats").read_text().splitlines():
        if line.startswith("device "):
            home = " mounted on /home " in line
        if home and line.strip().startswith("bytes:"):
            nums = list(map(int, line.split()[1:]))
            values.update(nfs_buffered_bytes=nums[0], nfs_direct_bytes=nums[2],
                          nfs_server_read_bytes=nums[4], nfs_server_write_bytes=nums[5])
        if home and line.strip().startswith("READ:"):
            rpc = list(map(int, line.split()[1:]))
            values.update(nfs_read_ops=rpc[0], nfs_read_retries=rpc[1]-rpc[0])
    return values


def delta(first, last):
    return {k: last[k] - v for k, v in first.items() if k in last}


def residency(root, tables, evict=False):
    """Measure Linux client page residency, never infer NFS server-cache state."""
    libc = ctypes.CDLL(None, use_errno=True)
    pages = cached = 0
    for table in tables:
        for p in sorted((root/table).glob("*.parquet")):
            with p.open("rb") as f:
                if evict:
                    os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
                with mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_COPY) as view:
                    n = (len(view)+mmap.PAGESIZE-1)//mmap.PAGESIZE
                    vec = ctypes.create_string_buffer(n)
                    address = ctypes.addressof(ctypes.c_char.from_buffer(view))
                    if libc.mincore(ctypes.c_void_p(address), ctypes.c_size_t(len(view)), vec):
                        raise OSError(ctypes.get_errno(), "mincore failed", str(p))
                    cached += vec.raw.count(b"\x01")
                    pages += n
    return dict(pages=pages, cached=cached, fraction=cached/pages, file_advice=evict)


def fingerprint(program, root):
    """Normalize per-execution UUIDs and root paths, retaining all split bounds."""
    sha = hashlib.sha256()
    for frame in frames(program):
        body = re.sub(rb"[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}", b"UUID", frame[4:])
        # Each file path is prefixed with its u32 length, which varies per tier.
        body = re.sub(rb".{4}"+re.escape(os.fsencode(root))+rb"/", b"DATA/", body, flags=re.S)
        sha.update(len(body).to_bytes(4,"little"))
        sha.update(body)
    return sha.hexdigest()


class Observer:
    def __init__(self, dest, root, tables, screen):
        self.dest, self.root, self.tables = dest, root, tables
        self.info = {"initial": residency(root, tables, screen), "before_plan": counters()}

    def planned(self, program):
        self.info["planned"] = counters()
        self.info["fingerprint"] = fingerprint(program, self.root)
        splits = {}
        for line in (self.dest/"datafusion.plan").read_text().splitlines():
            if line.startswith("split "):
                _, rank, table, name, start, end = line.split()
                splits.setdefault(table, []).append((rank, name, int(start), int(end)))
        self.info["splits"] = {table: hashlib.sha256(json.dumps(sorted(parts)).encode()).hexdigest()
                               for table, parts in splits.items()}
        if set(splits) != set(self.tables):
            raise ValueError("missing or unexpected split inventory")
        self.info["workers_start"] = counters()

    def release(self, peers, procs):
        self.info["workers"] = [{"pid": p.pid, "address": peer} for p, peer in
                                zip(procs,peers.split(","),strict=True)]
        self.info["before_release"] = residency(self.root, self.tables)
        self.info["start"] = counters()

    def done(self):
        self.info["end"] = counters()
        self.info["execution"] = delta(self.info["start"],self.info["end"])
        self.info["planning"] = delta(self.info["before_plan"],self.info["planned"])
        self.info["background"] = delta(self.info["workers_start"],self.info["start"])

    def save(self):
        self.info["shutdown"] = counters()
        self.info["after"] = residency(self.root,self.tables)
        (self.dest/"host.json").write_text(json.dumps(self.info,indent=2)+"\n")
