#!/usr/bin/env bash
# Runs
#   SELECT RainToday, count(*) FROM FILES(<weather parquet>) GROUP BY RainToday
# with parallel_exchange_instance_num = 2 on a StarRocks FE and 4 engine-linked Sirius CNs in
# exchange mode, one GPU each, and compares the rows with DuckDB's over the same files and the
# stages the CNs ran with the recorded ones.
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/weather-cluster-lib.sh"
# A CN runs up to three fragments of the query at once (a leaf, a merge and the gather), and
# each holds an admission permit while it runs. The memory limits keep four engines on one host
# from each claiming a whole GPU and 90% of a NUMA node's RAM, the engine's defaults.
ENGINE_CONFIG='sirius:
  max_concurrent_queries: 4
  memory:
    gpu: { usage_limit_bytes: 16Gi }
    host: { capacity_bytes: 16Gi }'

build_engine_cn

start_fe
start_exchange_cns "$ENGINE_CONFIG"
sql "SHOW COMPUTE NODES" >"$SCRATCH/out/compute-nodes.tsv"

sql "$SETTING" "EXPLAIN SCHEDULER $QUERY" | tail -n +2 >"$SCRATCH/out/scheduler.txt"
started=$(date +%s%N)
sql "$SETTING" "$QUERY" | tail -n +2 | sort >"$SCRATCH/out/cn-rows.tsv"
echo "the query took $(( ($(date +%s%N) - started) / 1000000 )) ms, the client's start and connect included"
# The FE runs a failed query again on the CNs that are left, so the rows alone do not show a CN
# that died or a first attempt that failed.
for i in $(dead_cns); do
    echo "CN $i died during the query; see $SCRATCH/cn-logs/cn$i.log" >&2
    exit 1
done
attempts=$(grep -ho 'ExchangeEdges { query: [0-9]*' "$SCRATCH"/cn-logs/cn*.log | sort -u | wc -l)
[[ $attempts -eq 1 ]] || { echo "the CNs ran fragments of $attempts queries, not of one; see $SCRATCH/cn-logs" >&2; exit 1; }

# What the 4 CNs received, joined, must be the stages of the recorded fixtures. The bindings are
# left out: the FE places the merge and gather instances anew in every run.
"$STAGE_VIEW" "$SCRATCH/dumps" >"$SCRATCH/out/stages.txt" ||
    { echo "the fragments the CNs received do not join into one plan: $SCRATCH/out/stages.txt" >&2; exit 1; }
without_bindings() { grep -v -e '^== query' -e '^bindings:' "$@"; }
diff <("$STAGE_VIEW" "$CN_DIR/crates/starrocks-plan-translator/tests/fixtures/weather-4cn" | without_bindings) \
    <(without_bindings "$SCRATCH/out/stages.txt") ||
    { echo "the stages differ from the recorded ones (< recorded, > this run)" >&2; exit 1; }

(cd "$REPO" && pixi run --locked python3 -c '
import duckdb, sys
rows = duckdb.sql("SELECT RainToday, count(*) FROM read_parquet(\"%s\") GROUP BY RainToday" % sys.argv[1]).fetchall()
for row in rows:
    print("\t".join("" if c is None else str(c) for c in row))
' "$DATA_GLOB") | sort >"$SCRATCH/out/duckdb-rows.tsv"

if diff "$SCRATCH/out/duckdb-rows.tsv" "$SCRATCH/out/cn-rows.tsv"; then
    echo "the 4 CNs returned DuckDB's $(wc -l <"$SCRATCH/out/cn-rows.tsv") rows:"
    cat "$SCRATCH/out/cn-rows.tsv"
    echo "as the recorded stages, with these bindings:"
    cat "$SCRATCH/out/stages.txt"
else
    echo "rows differ from DuckDB's (< DuckDB, > CNs); CN logs are in $SCRATCH/cn-logs" >&2
    exit 1
fi
