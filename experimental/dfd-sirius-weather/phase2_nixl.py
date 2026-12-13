"""Private NIXL fabric instrumentation and rank-log correlation."""
from collections import Counter
from pathlib import Path
import re
import shlex
import subprocess


def build(commands: str, build: Path, dest: Path) -> list[str]:
    source = Path("src/exchange/nixl_fabric.cpp").resolve()
    cmd, = (shlex.split(line) for line in commands.splitlines() if line.endswith(str(source)))
    if cmd[-2:] != ["-c", str(source)] or "-o" not in cmd:
        raise RuntimeError("Unrecognized NIXL compile command")
    text = source.read_text()

    def patch(anchor, replacement, count=1):
        nonlocal text
        if text.count(anchor) != count:
            raise RuntimeError(f"Unrecognized NIXL instrumentation site: {anchor}")
        text = text.replace(anchor, replacement)

    def after(anchor, hook, count=1):
        patch(anchor, anchor + "\n  phase2_nixl::" + hook + ";", count)

    after("if (status != NIXL_SUCCESS) {", 'event("status_error", -1, status, what)')
    after("error = e.what();", 'event("error", -1, index, "lane")')
    after("_mnnvl(cfg.mnnvl)\n{", 'span p2_setup("setup", -1, true); '
          'phase2_nixl::event("setup", _worker, cfg.peers.size())')
    after("p.agent                    = agent_name(r);", 'event("configured", r, p.port, p.agent.c_str())')
    after("_worker_of[p.agent]        = r;", 'event("endpoint", r, p.port, p.host.c_str())')
    after('check(_agent->genNotif(p.agent, me), "genNotif(hello)");', 'event("hello_sent", r)')
    after("p.hello = true;", 'event("hello_received", from, h.pid, agent.c_str())')
    after("p.writer_ready = true;", 'event("writer_ready", from)')
    after("ready[r] = true;", 'event("peer_ready", r)', 2)
    for kind, call in [("fetch", "fetchRemoteMD(p.agent, &at)"),
                       ("invalidate", "invalidateRemoteMD(p.agent)")]:
        patch(f"static_cast<void>(_agent->{call});",
              f'phase2_nixl::event("{kind}", r, _agent->{call});')
    after("if (now > deadline) {",
          'event("timeout", -1, waiting); for (worker_t r = 0; r < ready.size(); ++r) '
          'if (!ready[r]) phase2_nixl::event("not_ready", r)')
    after("std::move(release_on_throw).Cancel();", 'event("ready")')
    after("void nixl_fabric::release() noexcept\n{",
          'span p2_release("release", -1, true); phase2_nixl::event("teardown", -1, _writes.size())')
    after("if (auto const s = _writer->releaseXferReq(req); s != NIXL_SUCCESS) {",
          'event("error", -1, s, "release_write")')
    patch("bool const gave_up = !l->in_flight.empty();",
          'bool const gave_up = !l->in_flight.empty();\n'
          '    if (gave_up) phase2_nixl::event("error", -1, l->index, "abandoned_writes");')
    after("if (_h2d != nullptr) { static_cast<void>(cudaStreamDestroy(_h2d)); }",
          'event("release_complete")')
    for name, peer in [("poll", "-1"), ("notify", "peer"), ("take", "from"),
                       ("write", "peer"), ("timed_write", "peer"), ("status", "-1")]:
        anchor, = re.findall(rf"nixl_fabric::{name}\([^)]*\)\n\{{", text)
        after(anchor, f'span p2_call("{name}", {peer})')
    after('phase2_nixl::span p2_call("poll", -1);', "poll_interval(p2_call.start)")
    patch("return _next_write++;", "phase2_nixl::posted(_next_write, peer); return _next_write++;", 3)
    for result, failed in [("done", "false"), ("failed", "true")]:
        anchor = f"return write_status::{result};"
        patch(anchor, f"phase2_nixl::completed(id, {failed}); " + anchor, 3)

    copy = dest.resolve() / "phase2_nixl_fabric.cpp"
    header = Path(__file__).resolve().with_suffix(".hpp")
    copy.write_text(f'#include "{header}"\n' + text)
    obj = str(copy.with_suffix(".o"))
    original = cmd[cmd.index("-o") + 1]
    cmd = [arg.replace(original, obj) for arg in cmd]
    cmd[-1] = str(copy)
    if Path(cmd[0]).name in ("sccache", "ccache"):
        cmd.pop(0)
    subprocess.run(cmd, cwd=build, check=True)
    return [obj]


_DISCONNECT = re.compile(
    r"nixl_p2p_metadata_backend\.cpp:\d+\]\s+Failed to receive message from peer, disconnecting\b"
)
_STAMP = re.compile(r"\b00:00:(\d{10})\.(\d{1,9})\b")
_ERRORS = {"status_error", "error", "timeout", "not_ready"}
_SLOW = {"slow_call", "slow_completion", "poll_gap"}
_WINDOW_NS = 100_000_000


def _rank(path, rank, disconnects):
    events = []
    phase = "unknown"
    passed = done = False
    malformed = 0
    for number, line in enumerate(path.read_text(errors="replace").splitlines(), 1):
        if line == "BRIDGE_READY":
            phase = "startup"
        elif line == "ENGINE_READY":
            phase = "engine_ready_to_done"
        elif line == "BRIDGE_DONE":
            done, phase = True, "after_done"
        elif line.startswith("All tests passed"):
            passed = True
        elif line.startswith("P2NIXL "):
            try:
                _, local, mono, wall, kind, peer, value, duration, detail = line.split(maxsplit=8)
                if int(local) != rank:
                    raise ValueError("wrong rank")
                event = dict(rank=rank, mono_ns=int(mono), wall_ns=int(wall), kind=kind,
                             peer=int(peer), value=int(value), duration_ns=int(duration),
                             detail=detail, line=number)
            except ValueError:
                malformed += 1
                continue
            events.append(event)
            if kind == "teardown":
                phase = "teardown"
            elif kind == "shutdown_complete":
                phase = "after_shutdown"
        if _DISCONNECT.search(line):
            stamp = _STAMP.search(line)
            wall = int(stamp[1] + stamp[2].ljust(9, "0")) if stamp else None
            length = re.search(r"\bdeclared (\d{1,20}) bytes\b", line)
            size = int(length[1]) if length else None
            prefix = size.to_bytes(8, "little") if size is not None and size < 2**64 else None
            # The listener's fd isn't a remote agent identifier. Even a simultaneous
            # known-peer failure doesn't establish whose connection this was.
            disconnects.append(dict(rank=rank, line=number, phase=phase, wall_ns=wall,
                                    declared_bytes=size, get_prefix=prefix == b"GET / HT",
                                    classification="unrecognized_metadata_connection", peer=None))

    events.sort(key=lambda e: e["mono_ns"])
    counts = Counter(e["kind"] for e in events)
    fetches = Counter()
    for event in events:
        if event["kind"] == "fetch":
            fetches[event["peer"]] += 1
            event["attempt"] = fetches[event["peer"]]
    peers = {e["peer"] for e in events if e["kind"] == "configured"} - {rank}

    def seen(kind):
        return sorted({e["peer"] for e in events if e["kind"] == kind})

    complete = (not malformed and not counts["tracking_loss"]
                and counts["setup"] == counts["ready"] == 1 and seen("setup") == [rank]
                and counts["teardown"] == counts["release_complete"] == counts["shutdown_complete"] == 1
                and peers == set(range(4)) - {rank}
                and all(seen(k) == sorted(peers)
                        for k in ("hello_sent", "hello_received", "writer_ready", "peer_ready")))
    return dict(rank=rank, done=done, passed=passed, trace_complete=complete,
                malformed=malformed, configured_peers=sorted(peers),
                received_hellos=seen("hello_received"), ready_peers=seen("peer_ready"),
                metadata_retries=sum(n - 1 for n in fetches.values()),
                invalidations=counts["invalidate"], errors=sum(counts[k] for k in _ERRORS),
                stalls=sum(counts[k] for k in _SLOW), events=events)


def summarize(dest: Path) -> dict:
    """Summarize a four-rank run, including legacy or incomplete evidence.

    Nearby records are temporal context only. Event references are (rank, log
    line); slow calls and asynchronous completion intervals can overlap.
    """
    disconnects = []
    ranks = [_rank(path, i, disconnects) for i in range(4)
             if (path := Path(dest) / f"rank-{i}.log").is_file()]
    events = [e for r in ranks for e in r["events"]]
    for warning in disconnects:
        wall = warning["wall_ns"]
        warning["nearby"] = []
        if wall is None:
            continue
        for event in events:
            delta = event["wall_ns"] - wall
            if -_WINDOW_NS <= delta <= event["duration_ns"] + _WINDOW_NS:
                warning["nearby"].append(dict(rank=event["rank"], line=event["line"],
                                              kind=event["kind"], end_delta_ns=delta))
    return dict(metadata_disconnects=len(disconnects), disconnects=disconnects,
                get_prefix_count=sum(w["get_prefix"] for w in disconnects),
                all_ranks_passed=len(ranks) == 4 and all(r["done"] and r["passed"] for r in ranks),
                trace_complete=len(ranks) == 4 and all(r["trace_complete"] for r in ranks),
                metadata_retries=sum(r["metadata_retries"] for r in ranks),
                invalidations=sum(r["invalidations"] for r in ranks),
                exchange_error_events=sum(r["errors"] for r in ranks),
                known_peer_errors=[e for r in ranks for e in r["events"]
                                   if e["kind"] in _ERRORS and e["peer"] in r["configured_peers"]],
                stall_events=sum(r["stalls"] for r in ranks), window_ns=_WINDOW_NS, ranks=ranks)
