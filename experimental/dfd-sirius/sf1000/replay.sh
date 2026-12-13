#!/usr/bin/env bash
# Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0
set -euo pipefail
umask 077
here=$(cd "$(dirname "$0")" && pwd -P)
cd "$here/../../.."
src=$PWD
mode=${1:-}
case "$mode" in
  build | generate | check | fastest | five) ;;
  *) echo "usage: bash $0 {build|generate|check|fastest|five}" >&2; exit 2 ;;
esac
export GEN=ninja
export CMAKE_BUILD_PARALLEL_LEVEL=${CMAKE_BUILD_PARALLEL_LEVEL:-32}
export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-16}
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-"$src/build/sf1000-cargo"}
export SIRIUS_BUILD_DIR="$src/build/release/install/lib"
unset PYTHONOPTIMIZE
[[ $CARGO_TARGET_DIR == /* ]] || { echo "CARGO_TARGET_DIR must be absolute" >&2; exit 2; }

if [[ $mode == build ]]; then
  git diff --exit-code --quiet HEAD -- experimental/dfd-sirius src rust gateway include || {
    echo "Build from a clean checkout" >&2; exit 1;
  }
  git submodule update --init --jobs 5 duckdb cucascade substrait sirius-duckdb/duckdb sirius-duckdb/extension-ci-tools
  pixi install --locked
  pixi run --locked make sirius-duckdb TEST_BUILD_TARGET=
  pixi run --locked make -C gateway release
  export LD_LIBRARY_PATH="$SIRIUS_BUILD_DIR:$src/.pixi/envs/default/lib:${LD_LIBRARY_PATH:-}"
  cargo build --manifest-path experimental/dfd-sirius/Cargo.toml --release --locked --bin dfd-sirius
  cd "$here"
  DATA=/ OUT=/ python3 -B - <<'PY'
import json, subprocess
from common import bin_dfd, extension, gateway, lib, sha
revision = subprocess.check_output(["git","rev-parse","HEAD"],text=True).strip()
stamp = {"revision": revision, "sha256": {str(p):sha(p) for p in (bin_dfd,extension,gateway,lib)}}
(bin_dfd.parent/"sf1000-build.json").write_text(json.dumps(stamp,indent=2))
print("Built",revision)
PY
  exit 0
fi

: "${DATA:?set DATA to the absolute parent of sf1000/}"
[[ $DATA == /* ]] || { echo "DATA must be absolute" >&2; exit 2; }
if [[ $mode == generate ]]; then
  exec pixi run --locked python3 -B "$here/generate.py"
fi
: "${OUT:?set OUT to a new absolute results directory}"
[[ $OUT == /* ]] || { echo "OUT must be absolute" >&2; exit 2; }
export LD_LIBRARY_PATH="$SIRIUS_BUILD_DIR:$src/.pixi/envs/default/lib:${LD_LIBRARY_PATH:-}"
export UCX_NET_DEVICES=lo UCX_TLS=cuda_copy,cuda_ipc,tcp,self SIRIUS_UCX_RAILS=0
source "$src/scripts/launcher_env.sh"
exec flock -w 20 "${GPU_LOCK:-/dev/shm/sf1000-${UID}.lock}" python3 -B "$here/replay.py" "$mode"
