# DataFusion SQL → Sirius typed GPU stages

This single-host prototype supports the weather count and the lineitem plans for TPC-H Q1 and Q6, not all SQL. DataFusion Distributed `59388009` plans once. Four separate Sirius `87e40c8c` processes execute the resulting fragments on GPUs 0–3. The SQL path never executes a DataFusion operator.

## TPC-H experiment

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
