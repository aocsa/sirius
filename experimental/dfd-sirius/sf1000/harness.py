import csv
import json
import math
import os
import re
import shutil
import signal
import subprocess
import threading
import time
from pathlib import Path

from common import (
    G,
    active,
    bin_dfd,
    check_data,
    data,
    devices,
    extension,
    gateway,
    gpu_list,
    joins,
    lib,
    log,
    output,
    query_files,
    record,
    sha,
    sockets,
    spill_dir,
)


def _order_key(row):
    if len(row) == 4:  # Q3: revenue DESC, o_orderdate
        return row[1:3]
    if len(row) == 2:  # Q5: revenue DESC
        return row[1]
    return row[0]  # Q12: l_shipmode


def validate_result(tsv, ref_path):
    """Return the number of rows, or raise ValueError on the first mismatch."""
    expected = json.loads(Path(ref_path).read_text())
    rows = [line.split("\t") for line in Path(tsv).read_text().splitlines()]
    if not expected:
        raise ValueError(f"{ref_path}: empty reference")
    ordered = expected[:10] if len(expected[0]) == 4 else expected
    if len(rows) != len(ordered):
        raise ValueError(f"{tsv}: expected {len(ordered)} rows, got {len(rows)}")

    # The first column is unique for each query. Only permute rows within an
    # exact SQL tie, and never consume the same candidate twice at the cutoff.
    candidates = {str(row[0]): row for row in expected}
    for pos, (actual, ranked) in enumerate(zip(rows, ordered), 1):
        ref = candidates.pop(actual[0], None)
        if ref is None or _order_key(ref) != _order_key(ranked):
            raise ValueError(f"{tsv} row {pos}: expected {ranked}, got {actual}")
        if len(actual) != len(ref):
            raise ValueError(
                f"{tsv} row {pos}: expected {len(ref)} columns, got {len(actual)}"
            )
        for col, (text, value) in enumerate(zip(actual, ref), 1):
            if isinstance(value, float):
                ok = math.isclose(float(text), value, rel_tol=1e-9, abs_tol=1e-9)
            else:
                ok = text == str(value)
            if not ok:
                raise ValueError(
                    f"{tsv} row {pos} column {col}: expected {value!r}, got {text!r}"
                )
    return len(rows)


def mem():
    available = (
        int(re.search(r"MemAvailable:\s+(\d+)", Path("/proc/meminfo").read_text())[1])
        * 1024
    )
    numa = {}
    for n in sockets:
        text = Path(f"/sys/devices/system/node/node{n}/meminfo").read_text()

        def get(k, text=text):
            return int(re.search(k + r":\s+(\d+)", text)[1]) * 1024

        numa[n] = get("MemFree") + get("FilePages") - get("Shmem")
    return available, numa


def gpu():
    s = subprocess.check_output(
        [
            "nvidia-smi",
            "-i",
            gpu_list,
            "--query-gpu=memory.used,utilization.gpu",
            "--format=csv,noheader,nounits",
        ],
        text=True,
        timeout=5,
    )
    return [list(map(int, r.split(","))) for r in s.splitlines()]


def check_ranks(pids):
    assert len(set(pids)) == 4
    for pid, dev in zip(pids, devices):
        path = Path("/proc") / str(pid)
        assert str(lib) in (path / "maps").read_text(), f"wrong library for {pid}"
        assert f"CUDA_VISIBLE_DEVICES={dev}".encode() in (
            path / "environ"
        ).read_bytes().split(b"\0"), f"GPU mismatch for {pid}"


def native(p, out, cases):
    def send(sql):
        command = sql.strip() + "\n.print END_MATRIX\n"
        with (out / "commands.sql").open("a") as f:
            f.write(command)
        p.stdin.write(command)
        p.stdin.flush()
        result = []
        with (out / "gateway.out").open("a") as f:
            for line in p.stdout:
                f.write(line)
                if line.strip() == "END_MATRIX":
                    return result
                if line.strip():
                    result.append(line.strip())
        raise RuntimeError("gateway closed; see stderr.log")

    def remote(sql):
        return (
            "FROM sirius_gateway_run('"
            + sql.strip().rstrip(";").replace("'", "''")
            + "');"
        )

    def status():
        rows = list(
            csv.reader(
                send(
                    "SELECT worker,pid,gpu,state,cluster,last_query_id,running_query_id,coalesce(last_error,'') FROM sirius_gateway_status() ORDER BY worker;"
                )
            )
        )
        assert [int(r[2]) for r in rows] == devices and all(
            r[3:5] == ["up", "ready"] and r[6] == "0" and not r[7] for r in rows
        ), rows
        return [int(r[1]) for r in rows], int(rows[0][5])

    start = time.monotonic()
    send(f"""
SET GLOBAL sirius_gateway_duckdb_binary = '{gateway}';
SET GLOBAL sirius_gateway_sirius_extension = '{extension}';
SET GLOBAL sirius_gateway_log_dir = '{out}/ranks';
SET GLOBAL sirius_gateway_state_dir = '{out}/state';
SET GLOBAL sirius_gateway_exchange_host_staging = 'always';
SET GLOBAL sirius_gateway_exchange_mnnvl = 'off';
SET GLOBAL sirius_gateway_statement_timeout = 100;
FROM sirius_gateway_start(4, gpus := '{gpu_list}', exchange_base_port := 27340, quack_base_port := 19540);
""")
    pids, _ = status()
    check_ranks(pids)
    send(remote("SET threads = 40"))
    send(remote("SET delim_join_as_cte = false"))
    for table in ["lineitem", "orders", "customer", "supplier", "nation", "region"]:
        send(
            remote(
                f"CREATE OR REPLACE VIEW {table} AS FROM read_parquet('{data}/{table}/*.parquet')"
            )
        )
    setup = time.monotonic() - start
    enabled = True
    for i, q in enumerate(["q6", *cases]):
        sql, ref = query_files(q)
        if enabled != (q != "q12"):
            enabled = not enabled
            send(remote("SET enable_dynamic_filter = " + str(enabled).lower()))
        statement = remote(sql.read_text())
        now = time.time()
        lines = send(".timer on\n" + statement + "\n.timer off")
        wall = time.time() - now
        times = [
            float(s.removeprefix("Run Time (s): real ").split()[0])
            for s in lines
            if s.startswith("Run Time (s): real ")
        ]
        assert len(times) == 1 and abs(wall - times[0]) < 1, (times, wall)
        rows = list(csv.reader(s for s in lines if not s.startswith("Run Time (s):")))
        tsv = out / f"{i}-{q}.tsv"
        tsv.write_text("".join("\t".join(row) + "\n" for row in rows))
        if q in ("q3", "q5", "q12", "q12-filter"):
            validate_result(tsv, ref)
        else:
            expected = json.loads(ref.read_text())
            assert len(rows) == len(expected)
            for row, reference in zip(rows, expected):
                assert len(row) == len(reference)
                for a, b in zip(row, reference):
                    assert (
                        math.isclose(float(a), b, rel_tol=1e-9, abs_tol=1e-9)
                        if isinstance(b, float)
                        else a == str(b)
                    ), (q, a, b)
        current, num = status()
        assert current == pids
        record(
            out / "raw.jsonl",
            kind="prime" if not i else "trial",
            case=q,
            start=now,
            elapsed_ms=wall * 1000,
            sql_s=times[0],
            setup_ms=setup * 1000,
            pids=pids,
            rows=len(rows),
            query_id=num,
        )
        log(out.name, i, q, round(wall, 3))
    send("FROM sirius_gateway_stop();")
    p.stdin.close()
    assert p.wait(timeout=100) == 0


def session(label, engine, cases):
    checked = check_data(data)
    config = active
    assert sha(active) == (output / "config.sha256").read_text()
    spill = spill_dir
    if spill:
        spill.mkdir(parents=True, exist_ok=True)
        assert not any(spill.iterdir()), "spill in use"
    available, numa = mem()
    if (
        any(numa[n] < (120 * k + 24) * G for n, k in sockets.items())
        or available < 528 * G
    ):
        raise RuntimeError(f"low memory for tuned: {available}, {numa}")
    assert max(r[0] for r in gpu()) < 500, "GPU in use"
    assert (
        shutil.disk_usage(spill).free > 48 * G
        and shutil.disk_usage("/dev/shm").free > 12 * G
    )
    # Best-effort file-local cache release, not a global drop_caches.
    for path in data.glob("*/*.parquet"):
        with path.open("rb") as f:
            os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    out = output / label
    out.mkdir()
    (out / "state").mkdir()
    (out / "ranks").mkdir()
    env = dict(
        os.environ,
        HOME=str(out),
        DFD_CONFIG=str(config),
        SIRIUS_CONFIG_FILE=str(config),
        SIRIUS_ENABLE_TEST_OPTIONS="1",
        DFD_GPUS=gpu_list,
        DFD_TPCH=str(data.parent),
        DFD_JOIN_REFS=str(joins.parent),
        UCX_NET_DEVICES="lo",
    )
    is_native = engine == "native"
    if is_native:
        cmd = [
            "stdbuf",
            "-oL",
            str(gateway),
            "-no-agent",
            "-csv",
            "-noheader",
            "-unsigned",
            "-bail",
        ]
    else:
        cmd = [
            str(bin_dfd),
            "--mode",
            "matrix",
            "--case",
            ",".join(cases),
            "--timeout-secs",
            "100",
            "--output",
            str(out / "raw.jsonl"),
        ]
    log("START", label, cases, "GiB/socket", [round(x / G, 1) for x in numa.values()])
    record(
        out / "meta.jsonl",
        cfg="tuned",
        planner=engine,
        order=cases,
        sha=sha(config),
        start=time.time(),
        timeout_s=100,
        pre_session="SF1000 POSIX_FADV_DONTNEED + Q6 primer",
        files=len(checked["files"]),
    )
    p = subprocess.Popen(
        cmd,
        cwd=out,
        env=env,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE if is_native else subprocess.DEVNULL,
        stderr=(out / "stderr.log").open("w"),
        text=True,
        start_new_session=True,
    )
    stop = threading.Event()
    errors = []

    def kill(sig):
        try:
            os.killpg(p.pid, sig)
        except ProcessLookupError:
            pass

    def monitor():
        count = 0
        try:
            while not stop.is_set():
                ram, local = mem()
                free = shutil.disk_usage(spill).free
                shm = shutil.disk_usage("/dev/shm").free
                if (
                    ram < 28 * G
                    or free < 48 * G
                    or shm < 12 * G
                    or min(local.values()) < 12 * G
                ):
                    raise RuntimeError(f"safety stop: {ram} {local} {free} {shm}")
                if time.time() - begin > 3000:
                    raise RuntimeError("session deadline")
                used = 0
                if spill:
                    try:
                        used = sum(
                            s.stat().st_blocks * 512
                            for s in spill.rglob("*")
                            if s.is_file()
                        )
                    except FileNotFoundError:
                        pass
                record(
                    out / "resources.jsonl",
                    at=time.time(),
                    available=ram,
                    numa=local,
                    free=free,
                    shm=shm,
                    spill=used,
                    gpu=gpu(),
                )
                if not is_native and (out / "raw.jsonl").exists():
                    lines = (out / "raw.jsonl").read_text().splitlines(keepends=True)
                    for line in lines[count:]:
                        if not line.endswith("\n"):
                            break
                        row = json.loads(line)
                        if row["kind"] in ("prime", "trial"):
                            if row["kind"] == "prime":
                                check_ranks(
                                    [w["pid"] for w in row["metrics"]["workers"]]
                                )
                                (out / "rank_check").write_text(
                                    "shared library and GPU mapping verified\n"
                                )
                            log(
                                label,
                                row["kind"],
                                row["case"],
                                round((row["elapsed_ms"] or 0) / 1000, 3),
                            )
                        count += 1
                stop.wait(1)
        except Exception as e:  # noqa: BLE001 - a failed resource guard must stop this cohort
            errors.append(str(e))
            log("GUARD", label, e)
            kill(signal.SIGKILL)

    begin = time.time()
    thread = threading.Thread(target=monitor, daemon=True)
    thread.start()
    try:
        if is_native:
            native(p, out, cases)
        else:
            rc = p.wait(timeout=3010)
            assert rc == 0, "DFD exited; see stderr.log"
            assert (out / "rank_check").exists()
        assert not errors, errors
        rows = [
            json.loads(line) for line in (out / "raw.jsonl").read_text().splitlines()
        ]
        assert [r["case"] for r in rows if r["kind"] == "trial"] == cases
        assert [r["case"] for r in rows if r["kind"] == "prime"] == ["q6"]
        if not is_native:
            assert rows[-1]["kind"] == "teardown"
        record(
            out / "meta.jsonl",
            success=True,
            finish=time.time(),
            total=time.time() - begin,
        )
        log("PASS", label)
    finally:
        stop.set()
        thread.join(7)
        if p.poll() is None:
            kill(signal.SIGTERM)
            try:
                p.wait(timeout=15)
            except subprocess.TimeoutExpired:
                kill(signal.SIGKILL)
        kill(signal.SIGKILL)
        p.wait()
        for path in (out / "ranks").glob("worker_*.init.sql"):
            path.unlink()
