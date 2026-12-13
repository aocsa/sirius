"""Local supervisor. Only the Rust planner interprets SQL; workers get binary instructions."""
import argparse
import asyncio
from contextlib import ExitStack
import os
from pathlib import Path
import socket
import struct
import subprocess as sp
from time import perf_counter
import json

SQL = "SELECT RainToday, count(*) FROM weather GROUP BY RainToday"
WORLD = 4


def frames(data):
    result = []
    while data:
        (size,) = struct.unpack_from("<I", data)
        if not 4 <= size <= 1 << 20 or len(data) < size + 4 or data[4:8] not in (b"WCT1", b"TPA1", b"TPA2"):
            raise ValueError("bad frame from planner")
        result.append(data[:size + 4])
        data = data[size + 4:]
    if len(result) != WORLD:
        raise ValueError("missing ranks")
    return result


def endpoints():
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(WORLD)]
        for s in sockets:
            s.bind(("127.0.0.1", 0))
        return ",".join(f"127.0.0.1:{s.getsockname()[1]}" for s in sockets)


async def receive(proc, log, event):
    while line := await proc.stdout.readline():
        log.write(line)
        log.flush()
        if line.strip() == event:
            return
    if await proc.wait() or event:
        raise RuntimeError(f"{log.name}: worker exited {proc.returncode} before {event!r}")


async def sample_devices(stop, dest):
    """Device-wide samples complement the worker's allocator high-water marks."""
    import pynvml as nv
    nv.nvmlInit()
    try:
        devices = [nv.nvmlDeviceGetHandleByIndex(i) for i in range(WORLD)]
        start = perf_counter()
        with (dest / "nvml.tsv").open("w") as out:
            print("ms\tgpu0_bytes\tgpu1_bytes\tgpu2_bytes\tgpu3_bytes",file=out)
            while not stop.is_set():
                used = [nv.nvmlDeviceGetMemoryInfo(d).used for d in devices]
                print((perf_counter()-start)*1000,*used,sep="\t",file=out)
                try:
                    await asyncio.wait_for(stop.wait(), 0.1)
                except TimeoutError:
                    pass
    finally:
        nv.nvmlShutdown()


async def execute(worker, instructions, dest, mode, observer=None):
    launched = perf_counter()
    peers = endpoints()
    procs = []
    with ExitStack() as stack:
        logs = [stack.enter_context((dest / f"rank-{i}.log").open("wb")) for i in range(WORLD)]
        try:
            for rank, frame in enumerate(instructions):
                env = dict(os.environ, CUDA_VISIBLE_DEVICES=str(rank),
                           SIRIUS_EXCHANGE_WORKER=str(rank), SIRIUS_EXCHANGE_PEERS=peers,
                           UCX_NET_DEVICES="lo", BRIDGE_RESULT=str(dest / "result.tsv"))
                if mode == "per-plan":
                    env["BRIDGE_PER_PLAN"] = "1"
                else:
                    env.pop("BRIDGE_PER_PLAN", None)
                proc = await asyncio.create_subprocess_exec(
                    worker, "[weather_bridge]", stdin=sp.PIPE, stdout=sp.PIPE,
                    stderr=sp.STDOUT, env=env, cwd=dest)
                procs.append(proc)
                proc.stdin.write(frame)
                print(f"rank={rank} GPU={rank} pid={proc.pid}", flush=True)
            # A broken contract never starts the exchange. No rank shuts it down early.
            for event, ack in [(b"BRIDGE_READY", b"G"), (b"ENGINE_READY", b"R"),
                               (b"BRIDGE_DONE", b"X"), (None, None)]:
                async with asyncio.TaskGroup() as group:
                    for p, log in zip(procs, logs):
                        group.create_task(receive(p, log, event))
                if event == b"ENGINE_READY":
                    if observer:
                        observer.release(peers, procs)
                    start = perf_counter()
                elif event == b"BRIDGE_DONE":
                    elapsed = perf_counter() - start
                    if observer:
                        observer.done()
                for p in procs:
                    if ack:
                        p.stdin.write(ack)
            if not (dest / "result.tsv").is_file():
                raise RuntimeError("missing result")
            return elapsed, start-launched
        finally:
            for p in procs:
                if p.returncode is None:
                    try:
                        p.kill()
                    except ProcessLookupError:
                        pass
            await asyncio.gather(*(p.communicate() for p in procs), return_exceptions=True)


async def measured(worker, instructions, dest, mode, observer=None):
    stop = asyncio.Event()
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(sample_devices(stop, dest))
        try:
            return await execute(worker, instructions, dest, mode, observer)
        finally:
            stop.set()


def run(build, dest, data_dir, factor, sql, mode, table, *, settings=None, observer=None, worker=None):
    dest.mkdir(parents=True)
    (dest / "query.sql").write_text(sql)
    cmd = [build / "target/debug/weather-planner", data_dir, str(factor), sql]
    if table in ("lineitem","joins"):
        cmd.append(table)
    start = perf_counter()
    with (dest / "datafusion.plan").open("wb") as log:
        data = sp.check_output(cmd, stderr=log, timeout=120,env={**os.environ,**(settings or {})})
    plan_s = perf_counter() - start
    if observer:
        observer.planned(data)
    launch = measured if table=="joins" else execute
    execution, startup = asyncio.run(asyncio.wait_for(
        launch(worker or build.resolve() / "weather-worker", frames(data), dest, mode, observer), 360))
    timing = dict(mode=mode, factor=factor, planning_ms=plan_s * 1000,startup_ms=startup*1000,
                  execution_ms=execution * 1000, end_to_end_ms=(perf_counter()-start)*1000)
    (dest / "timings.json").write_text(json.dumps(timing, indent=2)+"\n")
    return timing


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("build", type=Path)
    parser.add_argument("dest", type=Path)
    parser.add_argument("--sql", default=SQL)
    parser.add_argument("--factor", type=float, required=True)
    parser.add_argument("--table", choices=["weather", "lineitem"], default="weather")
    parser.add_argument("--mode", choices=["fused", "per-plan"], default="fused")
    parser.add_argument("--data", type=Path, default=Path("/tmp/dist/weather-939/weather"))
    args = parser.parse_args()
    dest = args.dest.resolve()
    print(run(args.build, dest, args.data, args.factor, args.sql, args.mode, args.table))
    print((dest / "result.tsv").read_text(), end="")
