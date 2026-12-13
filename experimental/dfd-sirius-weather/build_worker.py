"""Use the configured in-tree C++23 target without rewriting the Sirius checkout."""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import shlex
import subprocess as sp
import sys

build = Path("build/release").resolve()
dest = Path(sys.argv[1]).resolve()
src = Path(__file__).resolve().with_name("worker.cpp")
target = dest / "weather-worker"

commands = sp.check_output(
    ["ninja", "-t", "commands", "sirius_unittest"], cwd=build, text=True
)
worker_cmd, link_cmd = [
    shlex.split(line) for line in commands.splitlines() if "test_stage_files.cpp" in line
]
phase2 = os.environ.get("BRIDGE_BUILD_PHASE2") == "1"
if phase2:
    import phase2_io, phase2_ledger, phase2_nixl, phase2_ops
    worker_cmd.insert(-2, "-DBRIDGE_PHASE2_HOOKS")
old_obj = worker_cmd[worker_cmd.index("-o") + 1]
if not (worker_cmd[-1].endswith("/test_stage_files.cpp") and
        link_cmd[:2] == [":", "&&"] and link_cmd[-2:] == ["&&", ":"] and
        link_cmd[link_cmd.index("-o") + 1] == "test/cpp/sirius_unittest"):
    raise RuntimeError("Unrecognized Sirius Ninja layout")


def compile_source(cmd, source, obj):
    # Redirect the object, depfile and depfile target together.
    original = cmd[cmd.index("-o") + 1]
    cmd = [arg.replace(original, str(obj)) for arg in cmd]
    cmd[-1] = str(source)
    sp.run(cmd, cwd=build, check=True)
    return str(obj)


def instrument(path, hooks):
    # Mirror the native counters at their update sites, not rounded retirement
    # logs. Refuse a changed checkout instead of silently reporting zeros.
    cmd, = (shlex.split(line) for line in commands.splitlines() if line.endswith("/" + path))
    text = Path(cmd[-1]).read_text()
    for anchor, hook, expected in hooks:
        if text.count(anchor) != expected:
            raise RuntimeError(f"Unrecognized metric site in {path}: {anchor}")
        text = text.replace(anchor, anchor + " bridge_metrics::" + hook + ";")
    if phase2:
        text = phase2_ledger.inject(path, text)
    copy = dest / Path(path).name
    copy.write_text('#define BRIDGE_METRIC_HOOKS_ONLY\n'
                    f'#include "{src.with_name("metrics.hpp")}"\n' + text)
    return compile_source(cmd, copy, copy.with_suffix(".o"))


with ThreadPoolExecutor(max_workers=7) as pool:
    extras = []
    if phase2:
        extras = [pool.submit(module.build, commands, build, dest) for module in
                  (phase2_io, phase2_ledger, phase2_nixl, phase2_ops)]
    worker = pool.submit(compile_source, worker_cmd, src, dest / "weather_worker.o")
    exchange = pool.submit(instrument, "src/exchange/exchange_service.cpp", [
        ("++t.sent_batches;", "exchange(stream, bridge_metrics::Event::send, bytes)", 1),
        ("++t.received_batches;", "exchange(stream, bridge_metrics::Event::receive, bytes)", 1),
        ("_receivers.emplace(stream, receiver);", "exchange(stream)", 1),
        ("running->close(stream, to);", "exchange(stream)", 1),
    ])
    downgrade = pool.submit(instrument, "src/downgrade/downgrade_executor.cpp", [
        (f"{tier}_target_stats.bytes.fetch_add((*result)[i], std::memory_order_relaxed);",
         f"spill({host}, (*result)[i])", 2)  # repository and pipeline task conversions
        for tier, host in [("host", "true"), ("disk", "false")]
    ])

# Resolve these symbols before the linker can extract the originals from the archive.
link_cmd = link_cmd[2:-2]
link_cmd[link_cmd.index(old_obj)] = worker.result()
core = link_cmd.index("libsirius_core.a")
link_cmd[core:core] = [exchange.result(), downgrade.result(), *(
    str(obj) for job in extras for obj in job.result()
)]
link_cmd[link_cmd.index("-o") + 1] = str(target)
link_cmd = [arg for arg in link_cmd if not arg.startswith("-Wl,--dependency-file=")]
sp.run(link_cmd, cwd=build, check=True)
print("Built", target)
