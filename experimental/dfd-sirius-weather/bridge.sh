#!/usr/bin/env bash
# Use the two original RAM-disk builds, never the saved snapshots.
set -eo pipefail
here=$(cd "$(dirname "$0")" && pwd)
dfd=${DFD_ROOT:-/dev/shm/dfd-pr939.xKHffC6j}
sirius=${SIRIUS_ROOT:-/dev/shm/sirius-ab-v2.6x0QVtXo/src}
work=${BRIDGE_BUILD:?Set BRIDGE_BUILD to a private /dev/shm directory}
[[ "$work" == /dev/shm/* && -d "$work" ]] || exit 2
case "$1" in
  build)
    if [[ ! -e "$work/dfd" ]]; then ln -s "$dfd" "$work/dfd"; fi
    [[ "$work/dfd" -ef "$dfd" ]]
    rsync -a "$here"/{Cargo.toml,Cargo.lock,src} "$work/adapter/"
    (
      source "$dfd/.cache/env.sh"
      export CARGO_TARGET_DIR="$work/target"
      cd "$work/adapter"
      forge build --locked --offline
      forge test --locked --offline
    )
    cd "$sirius"
    source ../env.sh
    mkdir -p "$work/plugins"
    pixi run --locked python "$here/build_worker.py" "$work"
    ;;
  tpch-data)
    shift
    cd "$sirius"
    source ../env.sh
    pixi run --locked python "$here/tpch_data.py" "$@"
    ;;
  run|tpch|phase2)
    action=$1
    shift
    cd "$sirius"
    source ../env.sh
    source scripts/launcher_env.sh
    exec 9>/dev/shm/aocsa-tp2.gpu.lock
    flock -w 20 9
    usage=$(nvidia-smi -i 0,1,2,3 --query-gpu=memory.used --format=csv,noheader,nounits)
    if ! awk '$1!=0 {bad=1} END {exit (NR!=4 || bad)}' <<<"$usage"; then
      echo "GPUs 0-3 must be idle" >&2
      exit 1
    fi
    export PYTHONDONTWRITEBYTECODE=1
    if [[ $action == phase2 && -n ${BRIDGE_NSYS_OUTPUT:-} ]]; then
      pixi run --locked nsys profile --sample=none --cpuctxsw=none --trace=cuda,nvtx \
        --cuda-flush-interval=100 --flush-on-cudaprofilerstop=true \
        --output="$BRIDGE_NSYS_OUTPUT" --export=sqlite python "$here/phase2.py" "$work" "$@"
    else
      pixi run --locked python "$here/$action.py" "$work" "$@"
    fi
    ;;
  verify)
    cd "$sirius"
    source ../env.sh
    pixi run --locked python "$here/verify.py" "$work" "$2"
    ;;
  *) echo "Expected build, run, tpch-data, tpch, phase2 or verify" >&2; exit 2 ;;
esac
