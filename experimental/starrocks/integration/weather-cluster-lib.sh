# Sourced by weather-4cn.sh (records the FE's fragments) and weather-4cn-run.sh (runs the query):
# the paths and ports of a StarRocks FE with 4 Sirius CNs on 127.0.0.1, and the helpers both use.
# Sourcing it installs a trap that stops every process added to `pids` on any exit.


CN_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)   # experimental/starrocks
SR_RELEASE=${SR_RELEASE:-/tmp/aocsa-plans/sr/StarRocks-4.1.3-ubuntu-amd64}
DATA_GLOB=${DATA_GLOB:-/tmp/aocsa-plans/big/part-*.parquet}
SCRATCH=${SCRATCH:-/tmp/aocsa-integ-tools/weather-cluster}
JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}
# A directory holding the pymysql package.
PYMYSQL_DIR=${PYMYSQL_DIR:-/tmp/aocsa-plans/pylib}
# Sourced when present: puts the x86_64 pixi on PATH on hosts whose default pixi is another arch.
TOOL_ENV=${TOOL_ENV:-/tmp/aocsa-integ-tools/env.sh}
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

# Starts the FE in a fresh home and waits for its query port.
start_fe() {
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
}

# The port flags of CN i (0-based).
cn_ports() {
    local i=$1
    echo --bind-host 127.0.0.1 --fe-query-port "$FE_QUERY_PORT" \
        --heartbeat-port $((HEARTBEAT_PORT + 100 * i)) --thrift-port $((THRIFT_PORT + 100 * i)) \
        --http-port $((HTTP_PORT + 100 * i)) --brpc-port $((BRPC_PORT + 100 * i)) \
        --starlet-port $((STARLET_PORT + 100 * i))
}
