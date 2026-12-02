#!/usr/bin/env bash
# Runs
#   SELECT RainToday, count(*) FROM FILES(<weather parquet>) GROUP BY RainToday
# with parallel_exchange_instance_num = 2 on a StarRocks FE and 4 engine-linked Sirius CNs in
# exchange mode, one GPU each, and compares the rows with DuckDB's over the same files.
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/weather-cluster-lib.sh"
REPO=$(cd "$CN_DIR/../.." && pwd)
# CN i's engine exchange listens on this plus 100 * i.
EXCHANGE_PORT=27000
# A CN runs up to three fragments of the query at once (a leaf, a merge and the gather), and
# each holds an admission permit while it runs. The memory limits keep four engines on one host
# from each claiming a whole GPU and 90% of a NUMA node's RAM, the engine's defaults.
ENGINE_CONFIG='sirius:
  max_concurrent_queries: 4
  memory:
    gpu: { usage_limit_bytes: 16Gi }
    host: { capacity_bytes: 16Gi }'

# libsirius must be built: this only builds the CN against it.
[[ -f $REPO/build/release/libsirius.so ]] || { echo "no $REPO/build/release/libsirius.so" >&2; exit 1; }
(cd "$CN_DIR" && THRIFT=$CN_DIR/.pixi/envs/cn/bin/thrift pixi run --manifest-path "$REPO/pixi.toml" --locked \
    cargo build --release -p sirius-starrocks-cn --no-default-features --features sirius-engine)

start_fe

exchange_peers= brpc_peers=
for i in $(seq 0 $((CN_COUNT - 1))); do
    exchange_peers+=${exchange_peers:+,}127.0.0.1:$((EXCHANGE_PORT + 100 * i))
    brpc_peers+=${brpc_peers:+,}127.0.0.1:$((BRPC_PORT + 100 * i))
done

# Every CN is on this host. Left to itself, UCX also picks the host's InfiniBand ports, and a CN
# can then crash in its first write to a peer (ucp_worker_add_rkey_config, under ucp_put_nbx).
export UCX_TLS=${UCX_TLS:-cuda_copy,cuda_ipc,tcp,self}

# The CNs connect to each other before they register with the FE, so they start together.
cn_pids=()
for i in $(seq 0 $((CN_COUNT - 1))); do
    echo "$ENGINE_CONFIG" >"$SCRATCH/cn$i.yaml"
    CUDA_VISIBLE_DEVICES=$i NO_COLOR=1 \
        LD_LIBRARY_PATH=$REPO/build/release:$REPO/.pixi/envs/default/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH} \
        "$CN_BIN" $(cn_ports "$i") --sirius-config "$SCRATCH/cn$i.yaml" \
        --exchange-peers "$exchange_peers" --brpc-peers "$brpc_peers" \
        >"$SCRATCH/cn-logs/cn$i.log" 2>&1 &
    pids+=($!) cn_pids+=($!)
done
# A CN whose engine cannot start exits, and its peers follow at their connect timeout.
cns_alive_or_one_exited() {
    alive_cns && return 0
    for pid in "${cn_pids[@]}"; do
        kill -0 "$pid" 2>/dev/null || return 0
    done
    return 1
}
wait_for 300 "$CN_COUNT alive compute nodes" cns_alive_or_one_exited
if ! alive_cns >/dev/null; then
    echo "a CN exited before all $CN_COUNT were alive:" >&2
    tail -n 1 "$SCRATCH"/cn-logs/cn*.log >&2
    exit 1
fi
sql "SHOW COMPUTE NODES" >"$SCRATCH/out/compute-nodes.tsv"

sql "$SETTING" "EXPLAIN SCHEDULER $QUERY" | tail -n +2 >"$SCRATCH/out/scheduler.txt"
started=$(date +%s%N)
sql "$SETTING" "$QUERY" | tail -n +2 | sort >"$SCRATCH/out/cn-rows.tsv"
echo "the query took $(( ($(date +%s%N) - started) / 1000000 )) ms, the client's start and connect included"
# The FE runs a failed query again on the CNs that are left, so the rows alone do not show a CN
# that died or a first attempt that failed.
for i in "${!cn_pids[@]}"; do
    kill -0 "${cn_pids[i]}" 2>/dev/null || { echo "CN $i died during the query; see $SCRATCH/cn-logs/cn$i.log" >&2; exit 1; }
done
attempts=$(grep -ho 'ExchangeEdges { query: [0-9]*' "$SCRATCH"/cn-logs/cn*.log | sort -u | wc -l)
[[ $attempts -eq 1 ]] || { echo "the CNs ran fragments of $attempts queries, not of one; see $SCRATCH/cn-logs" >&2; exit 1; }

(cd "$REPO" && pixi run --locked python3 -c '
import duckdb, sys
rows = duckdb.sql("SELECT RainToday, count(*) FROM read_parquet(\"%s\") GROUP BY RainToday" % sys.argv[1]).fetchall()
for row in rows:
    print("\t".join("" if c is None else str(c) for c in row))
' "$DATA_GLOB") | sort >"$SCRATCH/out/duckdb-rows.tsv"

if diff "$SCRATCH/out/duckdb-rows.tsv" "$SCRATCH/out/cn-rows.tsv"; then
    echo "the 4 CNs returned DuckDB's $(wc -l <"$SCRATCH/out/cn-rows.tsv") rows:"
    cat "$SCRATCH/out/cn-rows.tsv"
else
    echo "rows differ from DuckDB's (< DuckDB, > CNs); CN logs are in $SCRATCH/cn-logs" >&2
    exit 1
fi
