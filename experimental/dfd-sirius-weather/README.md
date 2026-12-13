# DataFusion SQL → Sirius typed GPU stages

This single-host prototype supports the weather count and selected physical plans for TPC-H Q1, Q3, Q5, Q6 and Q12, not all SQL. DataFusion Distributed `59388009` plans once. Four separate Sirius `87e40c8c` processes execute the resulting fragments on GPUs 0–3. The SQL path never executes a DataFusion operator.

## Phase 2 performance investigation

See [the decision report](PHASE2.md) for measured throughput, paired latency, Q5 reconciliation and NIXL diagnostics. No changes to the upstream engine checkout or system settings are required. The opt-in worker build instruments private copies of the pinned sources and fails on mismatched hook sites.

To reproduce on this host, first check quota and capacity for a private 29.74 GB replica on each of `/home/aocsa` and `/dev/shm`. Keep the existing NVMe data, manifests and references in place. Use fresh output roots; cleanup checks the two private directories' identities and removes only their recorded files.

```bash
export BRIDGE_BUILD=$(mktemp -d /dev/shm/phase2.XXXXXXXX)
export BRIDGE_PHASE2_DIR=$(mktemp -d /tmp/dist/tpch-phase2.XXXXXXXX)
py=/dev/shm/sirius-ab-v2.6x0QVtXo/src/.pixi/envs/default/bin/python
mkdir "$BRIDGE_BUILD/baseline"
BRIDGE_BUILD="$BRIDGE_BUILD/baseline" bash bridge.sh build
BRIDGE_BUILD_PHASE2=1 bash bridge.sh build
"$py" -B phase2_data.py prepare
bash bridge.sh phase2 pilot
bash bridge.sh phase2 storage
python3 -B phase2_analysis.py "$BRIDGE_PHASE2_DIR" --groups pilot storage
"$py" -B phase2_data.py cleanup
bash bridge.sh phase2 confirm
bash bridge.sh phase2 q5
BRIDGE_NSYS_OUTPUT="$BRIDGE_PHASE2_DIR/trace-on" bash bridge.sh phase2 diagnostic --name trace-on --policy build
BRIDGE_NSYS_OUTPUT="$BRIDGE_PHASE2_DIR/trace-off" bash bridge.sh phase2 diagnostic --name trace-off --policy off
python3 -B phase2_analysis.py "$BRIDGE_PHASE2_DIR"
```

Inspect failures before continuing. The storage matrix alternates policies and rotates tiers; `--resume` skips previously verified trials only. The Q5 forensic run keeps `excluded.json` when byte counters differ, even if alignment fully explains the delta. Do not use an excluded trial to claim speedup. `phase2_analysis.py` rechecks saved trials without requiring the temporary datasets. For unit tests use `"$py" -B -m unittest test_phase2 test_joins`.

## Join experiments

The multi-table inputs are **local NVMe** directories `/tmp/tpch/sf{10,100,1000}/<table>/*.parquet`, not the older `lineitem`-only data. They use DuckDB 2.0.1 `dbgen` with DECIMAL columns exported as DOUBLE. `validate_datasets.py` checks the eight tables, including hashes, key relationships, dates and byte identity with the earlier SF1000 `lineitem` copy. Full validation needs the original RAM copy. The normal trial gate checks the inventory, file sizes and mtimes against the previously validated manifest.

Run from this directory. Use the existing `/dev/shm/join-bridge.QoMgQSkA` build on this host or build a fresh one with the steps below. Use new output directories. No data regeneration is necessary.

```bash
export BRIDGE_BUILD=$(mktemp -d /dev/shm/join-bridge.XXXXXXXX)
bash bridge.sh build
base=/tmp/dist/tpch-joins
out=$(mktemp -d /tmp/joins.XXXXXXXX)
python3 -B -m unittest test_joins
bash bridge.sh tpch "$base/fixtures" "$out/adversarial" --queries 12 3 5
bash bridge.sh tpch /tmp/tpch/sf10 "$out/sf10" --queries 12 3 5
bash bridge.sh tpch /tmp/tpch/sf100 "$out/sf100" --queries 12 3 5 --previous "$out/sf10"
bash bridge.sh tpch /tmp/tpch/sf1000 "$out/sf1000-q12" --queries 12 \
  --variants partitioned broadcast --filters off build --previous "$out/sf100"
python3 -B join_report.py "$out/sf10" "$out/sf100" "$out/sf1000-q12" > "$out/report.jsonl"
```

When preparing a new environment, use the Sirius Pixi Python to run `validate_datasets.py`, `join_fixtures.py` and `join_reference.py` in that order. Outputs live in `/tmp/dist/tpch-joins/{validation,fixtures,refs}`. `join_reference.py` computes canonical SQL independently in DuckDB; do not reuse stale answers when changing inputs. The SF1000 Parquet answers are an additional check. `--previous` requires the matching smaller-scale variant to have passed without disk spill. A budget screen estimates replica memory using 96 bytes per candidate row and an 18 GiB per-rank limit; it is intentionally conservative, not an allocation guarantee.

### How the bridge maps the plans

`src/joins.rs` inspects both physical inputs and emits TPA2, a bounded postorder program for each rank. `join_worker.inc` constructs native plan objects. Each exchange creates a sink and a matching typed source, using the producer's schema. The final gather sends work only to rank zero. The adapter maps DataFusion's left build to Sirius's right build and restores projected slots by unique field names. Only tested inner equijoins with matching physical types are accepted. Rewrites are explicit experimental alternatives to the observed static joins. DataFusion's dynamic filters are disabled to avoid an untracked second filter implementation.

- **Q12:** `partitioned` or `broadcast`, each with `off`, `never` or `build`. The filtered lineitem side builds; orders probes. Partitioned filters use an all-rank union on dedicated edge 1001 before pruning the orders scan. Fused preparation keeps filter endpoints in one fragment. The supervisor calculates the filtered build row count outside the timed window. `filters_pushed` measures publication, not rows pruned.
- **Q3:** `native`, `both-hash`, `customer-copy`, `orders-copy`, `regroup`, `gather-all`. A partitioned order-key join permits local group completion. Copying the orders intermediate requires a new group shuffle. Local Top-10 is only applied to complete groups; the result task always enforces the global order and limit.
- **Q5:** `native`, `supplier-hash`, `supplier-copy`, `asia-hash`, `asia-copy`, `asia-wide`, `asia-gather`. The ASIA variants reduce the supplier side using region and nation before joining the facts. Both supplier and nation keys remain mandatory. `asia-wide` retains an extra column and `asia-gather` merges partial sums at the head. Native placement may coincide with a forced variant; check the logs.

### Measurement boundaries

Each folder includes SQL, planned and native trees, per-rank logs, TSV results and independent checks in `verified.json`. `planning_ms` includes the planner process; `startup_ms` includes native plan construction and exchange initialization. `execution_ms` starts at the four-rank readiness barrier, includes submission, `wait()`, materialized result writing and rollback, and ends when all ranks finish. There is no separate streaming first-batch timer. End-to-end includes process shutdown; generation, reference computation and validation are excluded.

The build instruments private copies of the pinned engine's exchange and downgrade translation units. Per-edge payload sums successful non-self sends once and reconciles receipts. This includes filter payload, **not NIC traffic**. GPU and pinned-host peaks are lifetime high-water marks of the largest individual allocator pool, distinct from the 100 ms NVML device samples when present. Spill counts logical downgrade bytes by destination, not physical disk I/O. A fresh-process screen is one observation per variant, not a statistically established speedup. OS page caches are not flushed. See [the full protocol](TPCH-JOIN-PLAN.md).

### Recorded NVMe screening (2026-12-12)

The [verified records](/tmp/dist/tpch-joins/verified.jsonl) contain 19 trials at SF10, 19 at SF100 plus two matched Q5 memory controls, and eight finalists at SF1000. These are single observations. All passed ordered DuckDB comparison, per-edge byte and batch reconciliation and four-rank completion. The SF1000 results also matched the supplied reference files. No accepted trial recorded a downgrade. Some runs logged NIXL metadata disconnects; the raw logs and `metadata_disconnects` counts are retained. These results do not establish transport reliability.

At SF1000, with time in seconds and decimal GB:

- Q12 partitioned, off → wait for build: execution 53.47 → 53.37, peer payload 23.32 → 1.59, peak GPU pool 10.14 → 3.38. Of the filtered payload, 0.748 GB was the global filter union. Broadcast off/build used 1.50 GB each and ran in 53.72/54.15 seconds.
- Q3 native → customer broadcast: execution 75.65 → 76.87, peer payload 73.27 → 60.69. The reduced-orders broadcast was screened out by the conservative replica budget at SF1000.
- Q5 native → early ASIA supplier broadcast: execution 82.19 → 81.33, peer payload 169.33 → 150.26, peak GPU pool 50.59 → 50.01. Both used the [80% GPU pool configuration](/tmp/dist/tpch-joins/q5-pool80.yaml). Set `SIRIUS_TEST_SHARED_CONFIG_OVERRIDE` to this file for **both** matched SF100 and SF1000 Q5 runs, with `--variants native asia-copy`. The other original screens used 40%.

The [excluded 40% SF1000 Q5 trial](/tmp/dist/tpch-joins/sf1000-q5/q5-native-off) returned correct rows and matched 13,055 peer batches but reported 596,876 more received than sent bytes and 90.39 GB of logical host downgrades. Sirius measures the batch representation at each end. The mismatch's cause is not established. The stricter acceptance check was not relaxed. To regenerate the accepted report:

```bash
base=/tmp/dist/tpch-joins
python3 -B join_report.py "$base"/{sf10,sf10-q3,sf10-q5,sf100-q12,sf100-q3,sf100-q5,sf100-q5-pool80,sf1000-q12,sf1000-q3,sf1000-q5-pool80}
```

## Single-table TPC-H experiment

The ready TPC-H build is `/dev/shm/tpch-bridge.cp1j7W2Z`. The SF1 Parquet files and queries are saved under `/tmp/dist/tpch-bridge/sf1`. The original `weather-bridge` binary predates TPC-H support. From this folder, using the two upstream RAM builds:

```bash
export BRIDGE_BUILD=$(mktemp -d /dev/shm/tpch-bridge.XXXXXXXX)
bash bridge.sh build
bash bridge.sh tpch-data "$BRIDGE_BUILD/sf1" --sf 1
bash bridge.sh tpch "$BRIDGE_BUILD/sf1" "$BRIDGE_BUILD/runs"
```

Use absolute paths and new output directories. `tpch-data` requires DuckDB's local `tpch` extension. It generates `lineitem` via `dbgen` and gets SQL from `tpch_queries()`. Like the Sirius plan tests, the fixture uses DOUBLE instead of DECIMAL for quantity, extended price, discount and tax. This is not a certified benchmark. To compare one path, append `--queries 1 --factors 1.5 --modes per-plan` to the last command. For an individual SQL experiment use `bash bridge.sh run "$BRIDGE_BUILD/custom" --factor 1 --table lineitem --data "$BRIDGE_BUILD/sf1/lineitem" --sql "$(<"$BRIDGE_BUILD/sf1/q6.sql")"`; `run` alone does not check results.

`src/tpch.rs` lowers the optimized physical nodes and remaps the filter projection and common-expression slots. The TPA1 instructions carry typed expressions, group keys, aggregate functions, sort keys, split ranges and stage widths. `tpch_worker.inc` binds expressions to native plan nodes and builds the exchanges. The worker never receives a query number.

- Q6: four readers filter on date, discount and quantity, multiply price by discount and send partial sums to one final aggregate.
- Q1: each reader computes four sums, three averages and a count per key pair. Each average sends its sum and count. DataFusion's factors 1, 1.5 and 2 produced four, two and one final aggregator respectively on SF1. The output rank sorts the final rows because the Sirius exchange does not guarantee sorted streams. A single final aggregator eliminates the separate gather.
- `fused` combines each rank's plans in one fragment. `per-plan` runs them separately within one execution group. Both use the same host-staged exchange on this node.

`verified.jsonl` contains only runs matching DuckDB in result order, with exact keys/counts and `1e-9` relative and absolute tolerances on doubles. Each configuration runs once with fresh processes and RAM-backed data. `planning_ms` includes the planner subprocess. `execution_ms` spans release of all initialized workers through all ranks finishing, including native submission, execution and TSV output. `end_to_end_ms` includes planning, worker and exchange startup, execution and shutdown, but not data generation or reference checks. These observations do not establish steady-state throughput. Plans, logs, SQL, timings and results live in each run folder.

## Weather example

```sql
SELECT RainToday, count(*) FROM weather GROUP BY RainToday
```

`src/main.rs` registers the four local Parquet files and preserves identifier case. The four resolver URLs provide a worker count; no DataFusion service listens on those ports. The scan budget is intentionally one byte to force distribution of this tiny fixture. Static sizing, not adaptive sampling, produces the widths.

`src/extract.rs` inspects the pre-execution tree, including the task-specific leaf variants. It checks full, disjoint byte coverage. `src/lower.rs` emits a length-prefixed binary frame for each rank. The WCT1 contract fixes a nullable string key and Int64 COUNT(*) state. Frames carry a common query ID, output names, both exchange contracts, rank-specific splits and ordered scan, merge and output instructions. `run.py` forwards them over pipes. No JSON, displayed plan or SQL text drives the GPU workers.

`worker.cpp` constructs `sirius::Plan` objects directly. The hash exchange uses Murmur3 with one destination per final task, **not** per DataFusion local partition. The merge combines count states at column 1 and gathers completed rows on rank 0. Rank placement uses the first available ranks. The worker checks local port pairs and output schema before the supervisor releases the start barrier. All ranks wait for completion before teardown. Execution uses the internal `sirius::plan::execution` API in fused mode, with NIXL and host staging. The public API currently covers construction, not this execution path.

## Reproduce on presto-285-gcn-06

Requires the two original RAM trees and `/tmp/dist/weather-939/`. If needed, restore the trees following `/tmp/dist/README.md`. `bridge.sh` stages the crate in RAM beside a `dfd` link so Cargo's local dependency resolves. `build_worker.py` reuses the GCC/C++23 test target’s Ninja recipes with a separate object and executable, leaving the original unit test binary intact. Use the build script instead of invoking Cargo from this source folder.

```bash
cd /home/aocsa/dfd-sirius-weather
export BRIDGE_BUILD=$(mktemp -d /dev/shm/weather-bridge.XXXXXXXX)
out=$(mktemp -d /tmp/weather-check.XXXXXXXX)
bash bridge.sh build
bash bridge.sh run "$out/factor-2" --factor 2
bash bridge.sh run "$out/factor-1" --factor 1
bash bridge.sh verify "$out"
```

Use a new absolute output folder for each run. `--sql '…'` overrides the query; `--data` selects a flat local directory of weather Parquet files. The weather path accepts a single nullable `RainToday` key and a non-distinct count of a non-null constant, with order-preserving output aliases. Weather filters, COUNT(column), LIMIT, general expressions, joins and dynamic planning are outside this slice. The fixture TSV represents nulls with the reserved text `NULL`.

## Captured evidence

On this host the ready build is `/dev/shm/weather-bridge.PRs7K0r9`. Use that value for `BRIDGE_BUILD` to skip building again. The recorded outputs are in `/tmp/dist/weather-bridge/`. Each factor folder contains `datafusion.plan`, four native `rank-N.log` files and `result.tsv`. `checks.txt` records bidirectional `EXCEPT ALL` against DuckDB and the prior DataFusion runs. Text checks in `verify.py` are post-execution assertions only.

- Factor 2.0: 8 DataFusion buckets → 2 Sirius merge partitions, 4 → 2 → 1, native plans per rank 3/2/1/1.
- Factor 1.0: 16 DataFusion buckets → 4 Sirius merge partitions, 4 → 4 → 1, native plans per rank 3/2/2/2.

Both returned No 250000, Yes 130000 and NULL 20000. These runs validate topology and results, not relative performance.
