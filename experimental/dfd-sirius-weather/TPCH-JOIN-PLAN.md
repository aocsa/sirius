# DataFusion → Sirius: join experiments and scale tests

**Decision to make:** For which build sizes, selectivities and worker counts does replicating the build input beat shuffling both inputs? When does a runtime filter repay the cost of waiting for it? Keep a planner-selected baseline. Treat forced alternatives as experiments, not production defaults.

## Starting point

DataFusion Distributed `59388009` plans SQL; Sirius `87e40c8c` executes native plans on four processes and GPUs. [SF1000 evidence](/tmp/dist/tpch-sf1000/runs/verified.jsonl) covers Q1/Q6 only: 500 local Parquet files, 5,999,989,709 `lineitem` rows, DOUBLE measures. All eight runs matched DuckDB. No distributed joins, SF100, network-byte measurements or memory peaks are implied by those runs.

**Join inputs.** Use the eight existing tables on local NVMe at `/tmp/tpch/sf{10,100,1000}/<table>/part-*.parquet` ([DuckDB 2.0.1 dbgen, DOUBLE casts](/tmp/tpch/generate.py)). Each scale has one `nation` and one `region` file. [Full validation](validate_datasets.py) passed for:

- [SF10](/tmp/dist/tpch-joins/validation/sf10.json): 32 files, 3,500,159,917 bytes, 59,986,052 `lineitem` rows.
- [SF100](/tmp/dist/tpch-joins/validation/sf100.json): 302 files, 36,130,180,524 bytes, 600,037,902 `lineitem` rows.
- [SF1000](/tmp/dist/tpch-joins/validation/sf1000.json): 3,002 files, 367,838,386,409 bytes, 5,999,989,709 `lineitem` rows. All 500 `lineitem` files matched the [RAM bridge copies](/dev/shm/bridge-sf1k.8eSc6qZA/lineitem) byte for byte.

## 1. Shared prerequisites

1. Before each run, call `validate_datasets.check_manifest(root, manifest_path)` with the scale directory and its linked manifest. Abort on error. This checks inventory, sizes and nanosecond mtimes without rehashing. To recheck schemas, counts, primary keys, foreign keys and date relationships and record fresh per-file SHA-256 checksums, run `python validate_datasets.py --workers 32` with NumPy and PyArrow. Preserve the manifest with the original SQL, data types and casts.
2. Register every required table in [src/main.rs](src/main.rs). Replace the single-chain TPA1 limitation with a versioned stage graph in [src/tpch.rs](src/tpch.rs) and [src/lower.rs](src/lower.rs), preserving existing frames. Traverse both inputs; carry stage/task IDs, ordered output slots, data types, nullability, splits, hash keys, sender and target ranks, aggregate states and filter IDs. Inspect `HashJoinExec` mode and actual exchanges; disabling broadcast is not proof of a partitioned join.
3. Add typed inner joins, key comparisons, string predicates, CASE, integer sums, casts and Top-N to [tpch_worker.inc](tpch_worker.inc). Map DataFusion's left build to Sirius's right build, remapping all columns by input and position. Preserve projection order and filters. Reject unsupported semantics before releasing any worker. Check both join inputs, ports and exact split coverage. Do not mix DataFusion bucket IDs with Sirius hashes.
4. Add phase, per-edge and per-rank instrumentation before comparing plans. Save the original DataFusion plan, explicit overrides, actual native trees and resolved widths. Test mismatched key types, duplicate sends, empty ranks, skew, nulls, timeouts and cancellation. No silent fallback to CPU, a different join or a disabled filter.

## 2. Q12 first: isolate distribution from runtime filtering

**Fixed work:** filter lineitem to MAIL/SHIP and 1994 receipt dates with `shipdate < commitdate < receiptdate`. Project only order key and ship mode. Join to orders on order key. Compute both priority CASE sums, hash partial states by ship mode, merge and sort globally. Keep four join ranks, build side, downstream widths, scan splits and input data fixed between arms.

- **Partitioned:** hash both inputs by order key to the same destinations. For a filter on the orders scan before the shuffle, merge all four build filters using `runtime_filter_sink_merge` with a unique stream range, consistent total build-row input and identical filter sizing. Never use one rank's subset to reject keys belonging to another. Check a case where the only match is remote.
- **Broadcast:** broadcast the reduced lineitem build to every join rank; probe locally assigned orders. A complete replica permits local filter publication. Budget for a full hash table on each consumer; skip and record an unsafe variant before launching it.
- **Six primary arms:** each distribution × off, `FilterWait::never` (apply when available), `FilterWait::build` (wait). Run fused first. Per-plan cannot prepare a filter whose opposite endpoint is in another fragment: run matched per-plan controls only where both endpoints are together, or move them together in a separately labeled variant. Check publication/skip counters, time to filter, probe rows before/after, bytes avoided and blocked time. Label “requested but not applied” separately.

**Gate:** DuckDB keys, priority counts and order match exactly. Verify actual join placement, filter completeness, and no deadlock on an empty or delayed build. Use [Sirius Q12 fixtures](https://github.com/aocsa/sirius/blob/87e40c8c620778157dd3c81129ea4ae354d50bda/test/cpp/plan/test_tpch_plans.cpp#L500-L559) for contracts; these loopback tests do not replace real GPU runs.

## 3. Q3 and Q5: change one exchange at a time

**Q3.** Baseline: filtered customer and orders partitioned by customer key; join their output with filtered lineitem by order key. Compare broadcasting filtered BUILDING customers, then separately broadcasting reduced orders if safe. Preserve the strict order-date and ship-date boundaries. If all rows for an order meet on one rank, prove group ownership before skipping the extra group shuffle. Compare gather/sort against local Top-10 then global Top-10 only after the revenue groups are complete. Check revenue descending, order date ascending and valid ties at the cutoff.

**Q5.** Capture the planner's six-table join order. Compare early ASIA restriction via region/nation and small dimension broadcasts against partitioned joins. Compare broadcasting reduced suppliers against repartition by supplier key. Preserve `l_suppkey = s_suppkey` **and** `c_nationkey = s_nationkey`, the 1994 order-date range and region predicate. Measure projection pushdown separately from partial revenue aggregation by nation. Require a negative fixture with a cross-nation supplier; compare all nation totals and revenue ordering.

## 4. SF10, SF100 and SF1000 measurement protocol

1. Qualify each variant on SF10, including adversarial fixtures and both sides of every exchange. Advance to SF100, then SF1000 for correct, memory-safe contenders. Estimate the multi-table footprint and spill budget before execution; reserve separate space for the reference engine. Record whether data is in RAM, on NVMe or remote. Keep storage and GPU allocation identical across paired arms.
2. At each scale run one cold screening trial per configuration. For conclusions, schedule at least five matched, alternating-order pairs on identical workers with a separate warm-up; distinguish cold process, persistent worker and filesystem-cache state. Compare identical SQL, plans, partitions, build choices, versions and batch settings. Change one variable at a time. Keep failed and excluded trials with reasons.
3. Report planner process time, worker initialization, add/complete/wait, time to first output, execution and end-to-end latency, per-rank skew, input rows/s and bytes/s. Compare medians, spread and paired differences; report SF1000/SF100 elapsed ratio and throughput change. `wait()` includes execution; it is not a direct exchange timer.
4. Measure allocator high-water marks per rank, sampled NVML device usage, host/pinned pools, RSS and spill bytes. Record baselines, sampling period, reserved vs used memory and any OOM. Keep peak per GPU distinct from peak simultaneous cluster memory.
5. Capture exact logical payload bytes and batch counts per edge and sender before exchange retirement. Separate self, same-host peer, cross-host, broadcast fanout and filter bytes. Reconcile received bytes; do not add sends and receives as total traffic. Existing retirement logs round to GB. On this host shared-memory staging is **not NIC traffic**. A separately authorized multi-host run needs isolated NIC counters and matching transport configuration.
6. Compare ordered output and multiplicity against DuckDB on the same files. Compare integers and keys exactly; predeclare floating tolerances (pilot: `1e-9` relative and absolute). Retain manifests, plans, per-rank logs, raw measurements and diffs. No performance claim for a failed, unverified or mismatched plan. Prefer the simpler strategy when differences fall within measurement noise.

**Implementation order:** multi-table graph and metrics → Q12 contract tests and six arms → Q3 → Q5 → SF100 gate → SF1000 finalists. The deliverable is a set of supported plan choices by workload, not a universal fusion or broadcast policy.
