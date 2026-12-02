#!/usr/bin/env bash
# Records the plan fragments a StarRocks FE sends to 4 Sirius CNs for
#   SELECT RainToday, count(*) FROM FILES(<weather parquet>) GROUP BY RainToday
# with parallel_exchange_instance_num = 2, and writes them as translator fixtures
# (tests/fixtures/weather-4cn). The CNs run without the engine in SIRIUS_CN_TRANSLATE_ONLY mode:
# they accept and dump every fragment and run none, so the query itself fails at fetch_data.
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/weather-cluster-lib.sh"
FIXTURES=$CN_DIR/crates/starrocks-plan-translator/tests/fixtures/weather-4cn
CONVERTER=$CN_DIR/crates/starrocks-plan-translator/tests/fixtures/debug_to_thrift.py

(cd "$CN_DIR" && pixi run -e cn cargo build --release -p sirius-starrocks-cn --no-default-features)

start_fe

# Each CN registers itself with the FE (ALTER SYSTEM ADD COMPUTE NODE "127.0.0.1:<heartbeat port>").
for i in $(seq 0 $((CN_COUNT - 1))); do
    mkdir -p "$SCRATCH/dumps/cn$i"
    SIRIUS_CN_DUMP_FRAGMENTS=$SCRATCH/dumps/cn$i SIRIUS_CN_TRANSLATE_ONLY=1 NO_COLOR=1 \
        "$CN_BIN" $(cn_ports "$i") >"$SCRATCH/cn-logs/cn$i.log" 2>&1 &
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
