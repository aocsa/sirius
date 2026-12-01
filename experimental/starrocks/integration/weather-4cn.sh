#!/usr/bin/env bash
# Records the plan fragments a StarRocks FE sends to 4 Sirius CNs for
#   SELECT RainToday, count(*) FROM FILES(<weather parquet>) GROUP BY RainToday
# with parallel_exchange_instance_num = 2, and writes them as translator fixtures
# (tests/fixtures/weather-4cn). The CNs run without the engine in SIRIUS_CN_TRANSLATE_ONLY mode:
# they accept and dump every fragment and run none, so the query itself fails at fetch_data.
set -euo pipefail

CN_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)   # experimental/starrocks
SR_RELEASE=${SR_RELEASE:-/tmp/aocsa-plans/sr/StarRocks-4.1.3-ubuntu-amd64}
DATA_GLOB=${DATA_GLOB:-/tmp/aocsa-plans/big/part-*.parquet}
SCRATCH=${SCRATCH:-/tmp/aocsa-integ-tools/weather-cluster}
JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}
# A directory holding the pymysql package.
PYMYSQL_DIR=${PYMYSQL_DIR:-/tmp/aocsa-plans/pylib}
# Sourced when present: puts the x86_64 pixi on PATH on hosts whose default pixi is another arch.
TOOL_ENV=${TOOL_ENV:-/tmp/aocsa-integ-tools/env.sh}
FIXTURES=$CN_DIR/crates/starrocks-plan-translator/tests/fixtures/weather-4cn
CONVERTER=$CN_DIR/crates/starrocks-plan-translator/tests/fixtures/debug_to_thrift.py
CN_BIN=$CN_DIR/target/release/sirius-starrocks-cn
FE_HOME=$SCRATCH/fe
FE_QUERY_PORT=9030   # conf/fe.conf's query_port
CN_COUNT=4
# CN i (0-based) listens on these plus 100 * i.
HEARTBEAT_PORT=9050 THRIFT_PORT=9060 HTTP_PORT=8040 BRPC_PORT=8060 STARLET_PORT=9070

SETTING="SET parallel_exchange_instance_num = 2"
QUERY="SELECT RainToday, count(*) FROM FILES(\"path\" = \"file://$DATA_GLOB\", \"format\" = \"parquet\") GROUP BY RainToday"

[[ -f $TOOL_ENV ]] && source "$TOOL_ENV"
export JAVA_HOME

pids=()
cleanup() {
    status=$?
    trap - EXIT INT TERM
    kill "${pids[@]}" 2>/dev/null || true
    # `kill -0` succeeds while any of them is still running.
    for _ in $(seq 30); do
        kill -0 "${pids[@]}" 2>/dev/null || break
        sleep 1
    done
    kill -9 "${pids[@]}" 2>/dev/null || true
    exit "$status"
}
trap cleanup EXIT INT TERM

# sql <statement>...: runs the statements on one FE session and prints each result as a header
# line and its rows. A failed statement prints the FE's error instead and returns 1.
sql() {
    PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=$PYMYSQL_DIR python3 -c '
import sys, pymysql
try:
    con = pymysql.connect(host="127.0.0.1", port=int(sys.argv[1]), user="root", password="", autocommit=True)
    with con.cursor() as cur:
        for statement in sys.argv[2:]:
            cur.execute(statement)
            if cur.description:
                print("\t".join(d[0] for d in cur.description))
            for row in cur.fetchall() or []:
                print("\t".join("" if c is None else str(c) for c in row))
except pymysql.MySQLError as err:
    sys.exit("ERROR %s: %s" % err.args[:2])
' "$FE_QUERY_PORT" "$@"
}

wait_for() {   # wait_for <seconds> <what> <command>...
    local seconds=$1 what=$2
    shift 2
    for _ in $(seq "$seconds"); do
        "$@" >/dev/null 2>&1 && return 0
        sleep 1
    done
    echo "timed out after ${seconds}s waiting for $what" >&2
    return 1
}

alive_cns() {
    sql "SHOW COMPUTE NODES" | awk -F'\t' -v want="$CN_COUNT" '
        NR == 1 { for (i = 1; i <= NF; i++) if ($i == "Alive") col = i; next }
        $col == "true" { n++ }
        END { exit n == want ? 0 : 1 }'
}

(cd "$CN_DIR" && pixi run -e cn cargo build --release -p sirius-starrocks-cn --no-default-features)

# A fresh FE home per run: the release's jars, its own conf, meta, log and pid file.
rm -rf "${SCRATCH:?}/fe" "$SCRATCH/dumps" "$SCRATCH/cn-logs" "$SCRATCH/out"
mkdir -p "$FE_HOME"/{bin,conf,meta,log} "$SCRATCH"/{cn-logs,out}
cp "$SR_RELEASE"/fe/bin/*.sh "$FE_HOME/bin/"
for dir in lib webroot spark-dpp hive-udf; do ln -s "$SR_RELEASE/fe/$dir" "$FE_HOME/$dir"; done
cp "$SR_RELEASE"/fe/conf/{core-site.xml,hadoop_env.sh,udf_security.policy,cluster_snapshot.yaml} "$FE_HOME/conf/"
cp "$CN_DIR/conf/fe.conf" "$FE_HOME/conf/fe.conf"

# Not --daemon: start_fe.sh then execs java, so $! is the FE itself.
"$FE_HOME/bin/start_fe.sh" &
pids+=($!)
wait_for 180 "the FE's query port" sql "SELECT 1"

# Each CN registers itself with the FE (ALTER SYSTEM ADD COMPUTE NODE "127.0.0.1:<heartbeat port>").
for i in $(seq 0 $((CN_COUNT - 1))); do
    mkdir -p "$SCRATCH/dumps/cn$i"
    SIRIUS_CN_DUMP_FRAGMENTS=$SCRATCH/dumps/cn$i SIRIUS_CN_TRANSLATE_ONLY=1 NO_COLOR=1 \
        "$CN_BIN" --bind-host 127.0.0.1 --fe-query-port "$FE_QUERY_PORT" \
        --heartbeat-port $((HEARTBEAT_PORT + 100 * i)) --thrift-port $((THRIFT_PORT + 100 * i)) \
        --http-port $((HTTP_PORT + 100 * i)) --brpc-port $((BRPC_PORT + 100 * i)) \
        --starlet-port $((STARLET_PORT + 100 * i)) >"$SCRATCH/cn-logs/cn$i.log" 2>&1 &
    pids+=($!)
done
wait_for 120 "$CN_COUNT alive compute nodes" alive_cns
sql "SHOW COMPUTE NODES" >"$SCRATCH/out/compute-nodes.tsv"

sql "$SETTING" "EXPLAIN SCHEDULER $QUERY" | tail -n +2 >"$SCRATCH/out/scheduler.txt"
# The FE delivers every fragment before the query fails: a translate-only CN has no rows to return.
sql "$SETTING" "$QUERY" >"$SCRATCH/out/query.txt" 2>&1 || true

# Names each dump by its stage and its order among the FE's instances, converts it, and prints
# the README's table of which CN received it.
mkdir -p "$FIXTURES"
rm -f "$FIXTURES"/*.bin
PATH=$CN_DIR/.pixi/envs/cn/bin:$PATH PYTHONDONTWRITEBYTECODE=1 python3 - \
    "$SCRATCH" "$FIXTURES" "$CONVERTER" "$HEARTBEAT_PORT" "$BRPC_PORT" >"$SCRATCH/out/instances.md" <<'PY'
import csv, glob, os, subprocess, sys

scratch, fixtures, converter = sys.argv[1:4]
heartbeat_port, brpc_port = map(int, sys.argv[4:6])
sys.path.insert(0, os.path.dirname(converter))
from debug_to_thrift import Parser, tokenize


def uuid(unique_id):
    digits = "%016x%016x" % (unique_id["hi"] & (2**64 - 1), unique_id["lo"] & (2**64 - 1))
    return "-".join((digits[:8], digits[8:12], digits[12:16], digits[16:20], digits[20:]))


with open(f"{scratch}/out/compute-nodes.tsv") as f:
    node_ids = {int(row["HeartbeatPort"]): row["ComputeNodeId"] for row in csv.DictReader(f, delimiter="\t")}

instances = []
for dump in glob.glob(f"{scratch}/dumps/cn*/fragment-*.txt"):
    with open(dump) as f:
        params = Parser(tokenize(f.read())).value()
    if params["fragment"]["output_sink"]["result_sink"] is not None:
        stage = "gather"
    elif params["params"]["per_node_scan_ranges"]:
        stage = "leaf"
    else:
        stage = "merge"
    cn = int(os.path.basename(os.path.dirname(dump))[len("cn"):])
    instances.append((params["backend_num"], stage, cn, uuid(params["params"]["fragment_instance_id"]), dump))

counts = {}
print("| fixture | FE instance | fragment instance id | CN | BE id | heartbeat port | brpc port |")
print("|---|---|---|---|---|---|---|")
for backend_num, stage, cn, instance_id, dump in sorted(instances):
    index = counts.get(stage, 0)
    counts[stage] = index + 1
    name = "gather.bin" if stage == "gather" else f"{stage}-{index}.bin"
    subprocess.run([sys.executable, converter, dump, os.path.join(fixtures, name)], check=True)
    heartbeat = heartbeat_port + 100 * cn
    print(f"| `{name}` | {backend_num} | `{instance_id}` | cn{cn} | {node_ids[heartbeat]} | {heartbeat} | {brpc_port + 100 * cn} |")

if counts != {"gather": 1, "merge": 2, "leaf": 4}:
    sys.exit(f"expected 4 leaf, 2 merge and 1 gather instance, the FE sent {counts}")
PY

cat >"$FIXTURES/README.md" <<EOF
# weather-4cn

The 7 fragment instances a StarRocks 4.1.3 FE sent to 4 Sirius CNs for one \`GROUP BY\` over
Parquet files. \`experimental/starrocks/integration/weather-4cn.sh\` recorded them and wrote this
file. Run the script again to record them again.

## Query

\`\`\`sql
$SETTING;
$QUERY;
\`\`\`

Every other session variable had the FE's default. \`$DATA_GLOB\` matches $(ls $DATA_GLOB | wc -l) files.

## Instances

"FE instance" is the number before the dash in the scheduler's \`INSTANCE(3-F00#0)\`, which the
fragment carries as \`backend_num\`. Each CN is one \`sirius-starrocks-cn\` process on 127.0.0.1.

$(cat "$SCRATCH/out/instances.md")

## EXPLAIN SCHEDULER

\`EXPLAIN SCHEDULER\` plans the query again. The BE it shows for a merge or gather instance can
differ from the BE that received the instance in the table above.

\`\`\`
$(cat "$SCRATCH/out/scheduler.txt")
\`\`\`

## Query result

The CNs ran without the engine and with \`SIRIUS_CN_TRANSLATE_ONLY=1\`. They accepted and dumped
every fragment and ran none, so the query ended with:

\`\`\`
$(cat "$SCRATCH/out/query.txt")
\`\`\`
EOF
ls -l "$FIXTURES"
