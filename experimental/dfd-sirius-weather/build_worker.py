"""Use the configured in-tree C++23 target without rewriting the Sirius checkout."""
from pathlib import Path
import shlex
import subprocess as sp
import sys

build = Path("build/release").resolve()
dest = Path(sys.argv[1]).resolve()
src = Path(__file__).resolve().with_name("worker.cpp")
obj = dest / "weather_worker.o"
target = dest / "weather-worker"

commands = sp.check_output(
    ["ninja", "-t", "commands", "sirius_unittest"], cwd=build, text=True
)
compile_cmd, link_cmd = [
    shlex.split(line) for line in commands.splitlines() if "test_stage_files.cpp" in line
]
# Reuse the exact include paths, defines, ABI flags and link order of the running engine.
old_obj = compile_cmd[compile_cmd.index("-o") + 1]
if not (compile_cmd[-1].endswith("/test_stage_files.cpp") and
        link_cmd[:2] == [":", "&&"] and link_cmd[-2:] == ["&&", ":"] and
        link_cmd[link_cmd.index("-o") + 1] == "test/cpp/sirius_unittest"):
    raise RuntimeError("Unrecognized Sirius Ninja layout")
compile_cmd = [arg.replace(old_obj, str(obj)) for arg in compile_cmd]
compile_cmd[-1] = str(src)
link_cmd = link_cmd[2:-2]
link_cmd[link_cmd.index(old_obj)] = str(obj)
link_cmd[link_cmd.index("-o") + 1] = str(target)
link_cmd = [arg for arg in link_cmd if not arg.startswith("-Wl,--dependency-file=")]
sp.run(compile_cmd, cwd=build, check=True)
sp.run(link_cmd, cwd=build, check=True)
print("Built", target)
