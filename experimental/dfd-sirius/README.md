# Persistent DataFusion → Sirius workers

For the [SF1000 tuned replay](sf1000/README.md), use `sf1000/replay.sh`.
It builds both engines from this checkout, verifies or generates the Parquet
inputs, and compares the same six SQL cases with a 100-second query budget.

This experiment runs the existing weather and TPC-H cases on **one trusted Linux
host with four GPUs**. The coordinator lowers the physical plan once per SQL request.
Each rank executes through the public `sirius` Rust crate. No Python process,
DuckDB SQL submission, C++ harness or DataFusion executor is involved.

See [measurements](RESULTS.md), [per-request evidence](trials.jsonl) and the
[embedded API](../../rust/README.md#typed-execution). The public API does not
require a worker, gRPC or a scheduler.

## A request from SQL to rows

1. The coordinator starts the same executable four times, setting
   `CUDA_VISIBLE_DEVICES` to a different ordinal before each child starts
   (`DFD_GPUS`, default `0,1,2,3`).
   It opens a private directory (0700) of Unix sockets, or separate loopback
   TCP endpoints with `--tcp`. It holds a single tonic channel per rank.
   `Initialize` verifies version, generation, rank and four ordered exchange
   addresses. All ranks initialize concurrently. Each has one native session,
   GPU pool, registered connection and NIXL exchange for the whole generation.
2. `planner::plan` registers Parquet files, plans a read-only SQL statement with
   DataFusion and inspects the distributed physical operators. We use the
   [pinned planner](https://github.com/datafusion-contrib/datafusion-distributed/pull/939)
   and a `WorkerResolver` for the static rank count only. The resolver's URLs
   are never contacted. DataFusion's gRPC defaults optimize thousands of
   concurrent **data** streams; they would relax the limits on this small
   control service, so we do not apply them.
3. Lowering checks split coverage and constructs one typed postorder
   [program](proto/worker/v1/plan.proto) per rank. It uses schemas, expressions,
   file ranges, join keys, filter dependencies, aggregate states and partition
   owners, never SQL or native pointers on the wire. `compile::validate`
   reconstructs all programs without GPU access, checks the common prefix of
   each rank against rank zero, and rejects overlapping ranges. A rank leaving
   the graph must stop exactly at its last sink.
4. The coordinator sends `Prepare` to all four ranks and waits for all replies.
   On the dedicated owner thread, each rank validates its program again,
   constructs public Rust plans, then prepares a single fused execution with
   that request's edge bindings. Each exchange ends a producer plan and, only
   on a receiving rank, supplies the source of a downstream plan. The same
   increasing request number identifies the query group and exchange on all
   ranks; the generation changes when processes are replaced.
5. Concurrent `Execute` streams acknowledge the start and then report a
   terminal outcome. All intermediate data, including runtime-filter merges,
   travels over Sirius exchange. Only rank zero exports the final materialized
   Arrow batches. `GetResult` streams Arrow IPC in chunks of at most 64 KiB,
   with two queued chunks, a 64 MiB encoded-result limit and an expiry.
   The cap bounds delivery, **not** the size of the native materialization.
   `GetMetrics` samples retired work. `Drain` shuts down the generation.

### Verified placements

- Weather: `SELECT RainToday, count(*) FROM weather GROUP BY RainToday`.
  Four explicit split scans and local counts, Murmur3 hash to ranks 0–1 by
  `RainToday`, two final counts, single gather to rank 0. Reference: No 250,000;
  Yes 130,000; NULL 20,000. Rank 0 runs all three stages in one process.
- SF1 Q1: four local filters and grouped partials, hash by return flag and line
  status, merge sum/count states (two slots per average), global order. Q6:
  filter, project revenue and gather four scalar sum states to one final sum.
- SF10 Q3: broadcast filtered customers; redistribute orders and lineitem by
  order key. Complete groups locally before local Top-10, gather and global
  Top-10. Q5: two partitioned joins, three broadcast builds, partial revenue,
  hash by nation, finalize, gather and sort.
- SF10 and SF100 Q12: hash both sides by order key and build on filtered
  lineitem. The build policy merges a runtime filter for the orders scan;
  the off policy uses identical placement without that filter. Partial counts
  are repartitioned by ship mode, finalized, gathered and sorted. For this
  benchmark only, the sum of the two reference counts supplies the known
  global build cardinality (310,803 or 3,115,341). A production planner needs
  an independent estimate or runtime sizing; no measured run scans for sizing.

## Running

Build `sirius_library` from the parent branch with the repository's locked
Pixi environment. Use an activated environment with the native dependencies
and a recent Rust toolchain. From this directory:

```bash
repo=$(cd ../.. && pwd)
export SIRIUS_BUILD_DIR="$repo/build/release"
export LD_LIBRARY_PATH="$SIRIUS_BUILD_DIR:$CONDA_PREFIX/lib:${LD_LIBRARY_PATH:-}"
export UCX_NET_DEVICES=lo
source "$repo/scripts/launcher_env.sh"
export DFD_CONFIG="$repo/test/cpp/integration/integration.yaml"
export DFD_WEATHER="$DATA/weather"
export DFD_SF1="$DATA/sf1" DFD_SF1_REFS="$DATA/refs/sf1"
export DFD_TPCH="$DATA" DFD_JOIN_REFS="$DATA/refs"
cargo build --locked --release
export DFD_WORKER_BIN="${CARGO_TARGET_DIR:-target}/release/dfd-sirius"
"$DFD_WORKER_BIN" --case weather
```

`DATA` is the dataset root. The variables can point to independent locations.
The weather directory contains the four original Parquet shards. SF1 contains
`lineitem/*.parquet`, `q1.sql`, `q6.sql`; its reference directory contains
`q1-duckdb.json` and `q6-duckdb.json`. For joins use `sf10/<table>/*.parquet`,
`sf100/<table>/*.parquet` and `refs/sf{10,100}/qN.{sql,json}`. References are
JSON arrays of rows. Match counts and strings exactly, floating values to
1e-9 relative tolerance with a unit floor, and only permute exact SQL ties;
include all Q3 cutoff ties in the reference. The CLI runs the fixed cases;
`planner::plan` is the entry for raw SQL in those supported shapes.

```bash
cargo test --locked
cargo test --locked --test placement -- --ignored --test-threads=1
cargo clippy --locked --all-targets -- -D warnings
# Reserve GPUs 0–3 exclusively and run the following commands serially.
cargo test --locked --lib protocol_and_recovery -- --ignored --nocapture
"$DFD_WORKER_BIN" --mode soak --output soak.jsonl
"$DFD_WORKER_BIN" --mode pairs --output uds.jsonl
"$DFD_WORKER_BIN" --mode pairs --tcp --output tcp.jsonl
python3 report.py soak.jsonl uds.jsonl tcp.jsonl report
```

`--case` restricts the run; e.g. `--mode pairs --case q12-sf100,q12-sf100-filter`.
Run outputs must not already exist. `report.py` is an optional **offline**
check of the complete matrix and produces path-free evidence.

## Reading the evidence

- Every measured pair uses distinct worker generations. Cold starts the
  timer before spawning and connecting. Warm starts a separate group, runs
  one untimed but verified primer and measures the second request on those
  same processes, connections and exchanges. Pairs 1, 3 and 5 start cold;
  2 and 4 start warm. Only process warmth is controlled: the OS page cache
  is never dropped. Do not compare these numbers directly with cold-storage
  runs or a different launcher.
- Both paths include SQL file reading, planning, graph validation, RPCs and
  Arrow decoding. Reference comparison, logging and teardown are outside.
  `channels_ms` includes waiting for listeners. `encode_ms` is an extra timed
  protobuf serialization sample, not a trace of tonic internals. Prepare,
  execute, result and metrics times are wall times over the participating
  ranks. `native_ms` measures the blocking wait including result import;
  native preparation is inside Prepare. These are overlapping measurements.
- `control_bytes` counts query protobuf bodies, excluding Arrow bytes,
  initialization, drain, gRPC envelopes and transport headers. `arrow_bytes`
  counts encoded IPC. `peer_bytes` sums deltas of the exchange's cumulative
  retired send counter, not NIC bytes or send plus receive. No estimate of
  network bandwidth is inferred from loopback.
- `ranks` records PID, engine, pool and service serials in rank order;
  serials are meaningful only within a process. Each recorded rank must have
  one control connection and no live queries. Memory is sampled on retirement:
  process RSS and live GPU allocator bytes, **not** peak GPU memory or reserved
  pool capacity. Warm drift is relative to its primer. Soak drift is relative
  to each rank's high-water mark over the first nine queries, with a 512 MiB
  limit on subsequent growth of either metric.

## Recovery and remaining gates

The [v1 service](proto/worker/v1/worker.proto) rejects stale identities, duplicate
starts and out-of-phase RPCs. One query may be active. Admission is bounded
(four queued commands, 16 streams per connection, 1 MiB messages).
The coordinator sets RPC timeouts and an overall execution budget, and ranks
enforce a local deadline and native timeout. Health and cancellation do not
wait for the engine thread. On uncertain execution, the coordinator attempts
bounded cancellation, kills and reaps the cohort, and rejects reuse. Start a
new `Cohort` for the next request; never replay an ambiguous request.

The live test withholds three starts so rank zero blocks in native wait,
then tests cancellation and timeout independently. It also covers wrong
versions, invalid/oversized submissions, stale generation and request IDs,
empty results, duplicate starts, stalled and dropped readers, a killed rank,
and a fresh generation. Both transports use the same handlers. Deliberate
peer loss may emit transport diagnostics; clean trials must finish and drain.

An initial TCP run stopped on the SF100 reuse guard. That build counted
all accepted sockets, including connections which never spoke gRPC, and
reported reconnection and active-query failures as a single error. Concurrent
NIXL diagnostics contained the bytes `GET / HT` where a length was expected.
That indicates unrelated HTTP traffic, not proof that the coordinator
reconnected. TCP now assigns a server-local ID at accept and pins all work
to the socket that successfully initialized the rank. The test opens an
unrelated idle socket and a second real channel and checks that the latter
cannot act as the initialized coordinator. This is a continuity check, not
authentication. The incomplete run is excluded from the paired results.

This is a fork experiment. Before deployment: review the new ABI and resource
lifetimes, test more devices and longer stress runs, harden process supervision
against coordinator death and port-allocation races, authenticate clients,
validate dataset access and implement admission and quotas for materialized
results. TCP is for trusted loopback tests only. Remote deployment requires
mutual TLS, authenticated rank identities and validated data-plane networking.
There is no multi-host scheduler, concurrent admission, automatic replay,
general-purpose SQL fallback or production readiness claim.

## What changed in the measured run

The [final series](RESULTS.md) used revision `0c02579` for the release soak
and both transports. Across 12 configurations, warm was faster in 60 of 60
pairs. These are repeated queries on a single host, not predictions for new
queries or uncached data.

- Weather over Unix sockets went from a median 3,924 ms to 15.6 ms. Warm
  loopback TCP took 85.5 ms. Native waits were about 12 ms on both; TCP
  result delivery alone took 41 ms versus 0.15 ms locally. The evidence
  supports keeping Unix sockets as the local default, without identifying
  the cause of the TCP delay.
- Unfiltered SF100 Q12 went from 11,072 ms to 457 ms over Unix sockets.
  Only about 3,938 ms of cold latency was startup. The slowest native wait
  also fell from 7,057 ms to 379 ms. This run does not isolate which engine
  or data caches made the second execution faster.
- With the Q12 build filter, median peer payload fell from 2.332 GB to
  0.159 GB (93.2%); warm latency was 434 ms. The five-trial ranges overlap.
  These measurements do not establish a reliable filter latency win.
- All 100 soak answers matched. Peak per-rank RSS growth over the warm-up
  envelope was 15.92 MiB. Live pool allocations were zero at retirement.
  Final logs still had 32 NIXL metadata disconnects with the same HTTP-like
  prefix (4 soak, 12 TCP, 16 Unix-socket trials). No query failed or was
  replayed in that series. The source of this traffic is unverified; isolate
  the exchange endpoints and repeat before treating those diagnostics as resolved.
