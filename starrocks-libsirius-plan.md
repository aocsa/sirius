# StarRocks fragments as one libsirius plan: gap report and step plan

Branch `integration/starrocks-libsirius`. The `path:line` references in sections
A and B are to commit `e38c6342f`, before any step was built. Section D records the decisions
taken on the plan and what is built.

Target, for `SELECT RainToday, count(*) FROM weather GROUP BY RainToday` on 4 compute nodes (CNs):

```text
worker sets: frag2[4], frag1[2], frag0[1]
bindings:    frag2 -> [CN0, CN1, CN2, CN3]   frag1 -> [CN0, CN1]   frag0 -> [CN0]

Stage S1 on frag2[4]
ExchangeSink x1 hash(RainToday) -> S2 [frag1#0..1]
└─ Aggregate partial keys=[RainToday] measures=[cnt = count(*)]
   └─ Scan weather [RainToday]  shards=files_round_robin
Stage S2 on frag1[2]
ExchangeSink x2 gather -> S3 [frag0#0]
└─ Aggregate final keys=[RainToday] measures=[cnt = count(*)]
   └─ ExchangeSource x1 <- S1 senders=[frag2#0..3]
Stage S3 on frag0[1]
Output "result"
└─ ExchangeSource x2 <- S2 senders=[frag1#0..1]
```

## A. Integration branch

**Rebased on 2026-12-04.** The base is now `upstream/main` at `f3773aeec` with one merge,
`experimental/starrocks` (`c82cf5342`), as commit `a069692ca`: #2671, #2662 and #2663 are on
`main`. The rest of this section describes the base as it was first built, on `ebdd42360`; the
new base's tree is that base merged with `main`, so its resolutions are kept. What changed:

- **Names.** `main` calls a rank a worker throughout the engine (`worker_t`,
  `exchange_service::worker()`, the setting `sirius_exchange_worker`). The 53 commits of this
  branch were replayed with that rename applied to their side of every file except this
  document and the other `starrocks-*` documents at the repository root, which keep "rank" in
  their text. Commit ids cited here are the rebased ones; job records outside the repository
  name the old ids.
- **Conflicts.** 20 files in the base (11 taken from `main`, where its merged form of the
  three PRs differs from the heads merged earlier; 9 merged by hand) and four of the 53
  commits (the sink's target list, the host-planned setting, the fragment edges' CMake entry,
  the abort watchers).
- **Function ids.** `function_id::decimal_divide` moved to the end of the enum, after the list
  ids `main` added, so `main`'s id values are kept.
- **cuCascade.** `main`'s cuCascade (`683344b92`) serves DISK through io contexts and has no
  disk backend. The ring exchange of `experimental/starrocks` now writes its landed frames
  through the space's io context (`src/exec/exchange_ring_ends.cpp`).
- The branch before the rebase is `ae619f766`, on base `c91291f72`.

**Base and order.** Base is `upstream/main` at `ebdd42360`. `main` already has both things the
result must contain: #2500's plan construction (`26b5caba3`) and the d-sirius exchange under
`src/exchange/`. `experimental/starrocks` has neither: it forked from `main` 300 commits ago
(`e034d2218`) and has no `src/exchange/`. Applied as merges, in this order:

1. #2671 (`7d16bde78`), clean.
2. #2662 (`018c1bfa2`), clean. It contains two of #2671's commits.
3. #2663 (`c8620b523`), clean.
4. `experimental/starrocks` (`c82cf5342`): 47 files conflicted, about 100 hunks.

Merges rather than a rebase: the starrocks branch is 97 commits with 13 merges of its own, and a
merge keeps every PR head identifiable. The merge commit is `c91291f72`.

**Conflicts resolved by hand** (all in step 4):

| Area | Files | Resolution |
|---|---|---|
| Rust bindings | `rust/crates/sirius-sys/src/lib.rs`, `rust/crates/sirius/src/lib.rs`, `rust/crates/sirius-ffi/src/{bridge.rs,lib.rs}`, `experimental/starrocks/Cargo.toml`, `experimental/starrocks/src/{engine.rs,ring_nixl.rs}` | `main` moved the cxx bindings to `sirius-ffi` (#2436). The branch's bridge and wrapper changes were three-way merged into `sirius-ffi`; the two old paths keep `main`'s content (the C ABI crates of #2662 and #2671). The CN depends on `sirius-ffi` and names the crate `sirius_ffi`. |
| C++ FFI | `include/sirius/ffi.hpp`, `src/sirius_ffi.cpp` | Both sides kept: `main`'s object-store API, the branch's ring exchange, inbox, interrupt and `pin_table`. |
| Config | `src/sirius_config.cpp`, plus `src/config/options/{memory,space}.hpp`, `src/config/validators.hpp` | `main` replaced the YAML reader the branch edited. The branch's `allocator: async \| async_capped` option was re-added as a declared option and applied when the GPU spaces are built. |
| Scan and pins | `src/op/scan/parquet_gpu_ingestible.{hpp,cpp}`, `src/op/scan/parquet_scan_core.cpp`, `src/op/scan/parquet_scan_types.hpp`, `src/pin_table.{hpp,cpp}`, `src/scan_manager/sirius_scan_manager.{hpp,cpp}`, `src/sirius_extension.cpp`, `test/cpp/scan/test_can_serve_with_columns.cpp` | `main` moved the Parquet coalescer to `parquet_scan_core`; the branch's file-boundary batching for pins was ported there. Per-chunk file provenance is passed through `main`'s pin insert calls after `main`'s new statistics arguments. Pin registration keeps `main`'s `unique_cols` option. |
| Context | `src/sirius_context.{hpp,cpp}` | Both sides' includes; the branch's `interrupt_check` is set where `main` now builds the completion handler. |
| Expressions | `src/expression/{from_duckdb.cpp,function_id.hpp,function_id.cpp}`, `src/expression_evaluator/{ast_op_counter.cpp,ast_supported_types.hpp}`, `src/expression_evaluator/specializations/{cast.cpp,function.cpp}`, `src/cuda/CMakeLists.txt`, three tests, `docs/super-sirius/expression-executor.md` | `main` already had unary minus and the name-and-arity function lookup, so `main`'s versions stay. `sirius_decimal_divide` and the checked numeric casts exist only on the branch and were kept, adapted to `main` treating HUGEINT as DECIMAL128. `negate` moves from function id 34 to 35. |
| Execution | `src/data/convertible_data_batch.hpp`, `src/downgrade/downgrade_executor.{hpp,cpp}`, `src/op/partition/gpu_partition_impl.{hpp,cpp}`, `src/op/sirius_physical_streaming_sink.cpp`, `src/op/sirius_physical_operator.hpp`, `src/op/sirius_physical_hash_join.cpp`, `src/pipeline/gpu_pipeline_executor.cpp`, four tests, `docs/super-sirius/streaming-fragments.md` | `main`'s structure, with the branch's spill-skip accounting, hash-key normalization, publish-on-success sink and interrupt checks re-applied. `downgrade_executor.cpp` was rebuilt from `main`'s file because the hunks did not line up. |
| Build lists | `cmake/sirius-test-sources.cmake`, `src/exec/CMakeLists.txt`, `src/memory/CMakeLists.txt`, `test/cpp/config/test_topology_config.cpp` | Unions. Sources `main` deleted from `src/exec/` stay deleted. |

The expression and execution rows were resolved by two helper agents from a written brief; I
resolved the rest. Their choices are checked by the build and the tests below, not by a second
reading.

**Fixed after the merge compiled** (in the same merge commit):

- `src/exec/exchange_staging.cpp` and `src/exec/streaming_fragment.cpp` overrode public methods of
  cuCascade's `data_repository` that are no longer virtual at the cuCascade commit `main` pins.
  They now override the `*_unlocked` hooks.
- `test/cpp/scan/test_can_serve_with_columns.cpp`: my union left one test body open.

**Submodules.** `git submodule update --init --recursive` initialized everything except
`experimental/doris/doris`, whose pinned commit `ad35a140` is not on its remote. That submodule
is deinitialized in this worktree; nothing in these builds uses it.

**Build results** (x86_64, this host).

`pixi` in `~/.pixi/bin` is an aarch64 binary; these runs used the x86_64 one in
`/scratch/prestouser/aocsa/tools/x86_64/bin`.

| What | Result |
|---|---|
| `pixi run make` (library, `sirius_unittest`, DuckDB extension) | Passes, after the two fixes above |
| `pixi run make test` | 7 of 8 shards pass. Shard 2 fails 1 test case of 825 (below). The runner stops after a failed step, so the `[multi_gpu]` and late-materialization steps did not run |
| `cargo build --release -p sirius-starrocks-cn --no-default-features` | Passes |
| Same with `--features sirius-engine` (links `build/release/libsirius.so`) | Passes |
| Same with default features (engine and `nixl-transport`), `NIXL_NO_STUBS_FALLBACK=1` | **Fails**: `nixl-sys v1.4.1` build script, "libnixl.so not found in any search path". This host has no shared x86_64 NIXL: `~/tools/nvda_nixl` is aarch64, and the Sirius build makes static archives only (`build/release/_deps/nixl-install/lib/libnixl.a`) |
| Default features with the `nixl-sys` stub fallback | Compiles and links. By the crate's own note the CN refuses the stub at start-up, so this is a compile check only |
| `cargo test --release -p sirius-starrocks-cn -p starrocks-plan-translator --no-default-features` | 425 passed, 1 ignored |
| `cargo test -p sirius --test plan` (#2662) | 2 passed (needs `LD_LIBRARY_PATH=build/release`) |
| Engine-linked CN tests, a CN against an FE, the StarRocks cluster | Not run |

The failing unit test is `pinned domain evidence requires the complete file set`
(`test/cpp/integration/test_gpu_execution_dynamic_filter_domain_evidence.cpp:435`, assertion at
`:159`, 4 assertions). It is a real disagreement between two features, not a merge slip:
`main`'s test (#2456) pins two files, scans one of them, and requires that scan to read the file
rather than the pin. The starrocks branch serves a scan over a subset of the pinned files from
the pin (`d91adeaf0`), which is what a CN needs when the FE gives each instance some of a
table's files. The checks before it in that test pass; only the "must read the file" check fails. I
left it failing: which behaviour wins is a decision, not a conflict resolution.

## B. Gap report

### B1. What libsirius plan construction can express today

The plan construction of #2500 (C ABI) and its wrappers (#2662 Rust, #2663 C++, #2671 handle
ownership) is a construction-and-describe API over two node kinds and two column types. It has no
consumer in the engine.

| Fact | Evidence |
|---|---|
| Two node kinds: Parquet scan, filter | `include/sirius-c/plan/plan.h:45`; Rust `rust/crates/sirius/src/plan.rs:316-321`; C++ `include/sirius/plan/plan.hpp:31-34`; storage is `std::variant<parquet_scan, filter>` at `src/c_api/plan_internal.hpp:94` |
| "The initial subset supports one Parquet scan of a local file or an S3 object followed by filters" | `include/sirius-c/plan/plan.h:23-26` |
| Two data types: Boolean, Int64 | `include/sirius-c/schema.h:13`; Rust `rust/crates/sirius/src/plan.rs:173-178` |
| Expressions: column reference, Int64 and Boolean literals, comparison | `include/sirius-c/plan/plan.h:99-135` |
| A scan names one location; globs are not expanded | `include/sirius-c/plan/plan.h:56-58`, `:87-91` |
| A plan is one root, built "without binding any runtime resources" | `include/sirius-c/plan/plan.h:39-42`, `:185-194` |
| No prepare, execute or start call. The C context API is create and destroy only | `include/sirius-c/context/context.h:43-54`; "Execution and object-store bindings live in `sirius-ffi`" at `rust/crates/sirius/src/lib.rs:14` |
| Nothing in the engine reads a `sirius_plan` | the only users of `sirius_plan_root`/`c_api/plan` outside `src/c_api/` are tests (`test/cpp/plan/test_c_api_plan.cpp`) |

Line by line against the target plan:

| Target plan line | Expressible today? | What is missing |
|---|---|---|
| `worker sets: frag2[4], frag1[2], frag0[1]` | No | No worker-set type anywhere in `include/sirius-c/`, `include/sirius/plan/`, `rust/crates/sirius/src/plan.rs` (a search for worker, stage, exchange, aggregate, shard, binding finds nothing) |
| `bindings: frag2 -> [CN0..CN3] ...` | No | No endpoint or binding type; the context has no endpoint list (`include/sirius-c/context/context.h`) |
| `Stage S1 on frag2[4]` (and S2, S3) | No | A plan is a single root with single-input nodes; no stage, no "runs on" property, no instance form |
| `ExchangeSink x1 hash(RainToday) -> S2 [frag1#0..1]` | No | No exchange node, exchange id, hash or gather mode, or target set |
| `ExchangeSource x1 <- S1 senders=[frag2#0..3]` | No | No exchange source leaf, no sender set |
| `Aggregate partial keys=[RainToday] measures=[cnt = count(*)]` | No | No aggregate node, no aggregate function, no partial/final phase or state schema |
| `Aggregate final ...` | No | Same |
| `Scan weather [RainToday]  shards=files_round_robin` | Partly | `sirius_plan_scan_parquet` exists, but: one file per scan, no shard rule or split list, no column projection, and `RainToday` is a string, which the schema cannot declare (`include/sirius-c/schema.h:13`) |
| `Output "result"` | No | No output node; the root is implicit (`sirius_plan_from_root`) |

So today's plan construction can express none of the nine lines in full. Only the scan has a
starting point.

The libsirius design book already specifies the missing interface (`WorkerSet`, `Exchange::hash`,
`exchange_sink`/`exchange_source`, `Plan::create_instance`, `Shards::splits`, `Bindings`,
`context.prepare`) and maps every FE field onto it (book `part-4/02-starrocks.md`, "Mapping the
frontend's vocabulary" and "Open instance plans"). None of it exists in code.

### B2. Is there an execute or prepare call for a built plan

No. See the last three rows of the first table. The only execution entry points are in the C++
FFI that the CN links today: `Context::execute_substrait` (`include/sirius/ffi.hpp:160`) and
`Fragment::build` / `run` / `result_to_arrow` (`include/sirius/ffi.hpp:472`, `:548`, `:554`), all
of which take Substrait.

**Rechecked on 2026-12-04** against upstream `main` at `f3773aeec` and the draft upstream PR 2843
(`d26240b73`). B1 and B2 still hold:

- The builder is on `main` now (PRs 2500, 2662, 2663 and 2671 are merged), and so is
  `experimental/starrocks`. `include/sirius-c/plan/plan.h` still has two node kinds
  (`sirius_plan_scan_parquet`, `sirius_plan_filter`), `include/sirius-c/schema.h` two types
  (Boolean, Int64), and `include/sirius-c/context/context.h` create and destroy only.
- PR 2843 adds the first converter from a StarRocks fragment to a libSirius `Plan`,
  `build_sirius_plan` in `starrocks-plan-translator/src/native_plan.rs`. It covers a
  single-fragment query: one complete local Parquet file, BIGINT and Boolean columns,
  comparison filters and a MySQL result sink. It refuses everything else, which includes a
  fragment that sends to an exchange (`check_result_sink`) and a scan of byte ranges or of
  several files. Its tests build and inspect plans; none runs one.
- Running a built plan is tracked upstream in issue 2839 (a CN option
  `--plan-backend=substrait|libsirius`) and issue 2461 (the prepare and execute design). Both
  are open.
- The PR's two commits apply to this branch with conflicts in four files
  (`experimental/starrocks/Cargo.toml`, `experimental/starrocks/pixi.toml`, `node_translator.rs`
  and the translator's `tests/README.md`), tried with `git merge-tree` and not merged. The
  converter would refuse every fragment of a multi-fragment query: each one either sends to
  an exchange or reads from one.

### B3. How the StarRocks translator lowers a fragment today

- **Entry.** `exec_plan_fragment` and `exec_batch_plan_fragments` hand each instance to
  `process_fragment`, which calls `run_or_register`
  (`experimental/starrocks/src/compute_node_service.rs:595`, `:643`). All GPU work is serialized on one engine
  thread that owns the one `SiriusContext` (`experimental/starrocks/src/engine.rs:1-7`, `:219`).
- **Plan body.** `starrocks-plan-translator` turns one `TExecPlanFragmentParams` into one Substrait
  plan (`experimental/starrocks/crates/starrocks-plan-translator/src/lib.rs:249`). Handled nodes:
  FILE_SCAN, HDFS_SCAN, SELECT, PROJECT, AGGREGATION, EXCHANGE, SORT, HASH_JOIN, NESTLOOP_JOIN
  (`.../node_translator.rs:206-214`); everything else, including OLAP_SCAN, is
  `UnsupportedPlanNode` (`:219`). Aggregate phases are classified as partial or merge
  (`.../agg_phase.rs:83-84`); `count` has no special `count(*)` path (`.../expr_translator.rs:829`),
  and a partial count is merged with `sum`.
- **Fragment edge, bottom.** An `EXCHANGE_NODE` becomes a Substrait `ReadRel` of the named table
  `sirius_stream_<node_id>` (`.../node_translator.rs:746`, `:868`). The engine bridge declares the
  stream's columns, senders and cardinality, then feeds it before the run: `declare_input_column`,
  `declare_input_sender`, `declare_input_cardinality` (`experimental/starrocks/src/engine.rs:477`,
  `:493`, `:524`), `relay_from` for a sender on the same CN (`:564`), `push_received` and
  `close_input` for a remote one (`:579`, `:585`).
- **Fragment edge, top.** The sink is not in the Substrait plan. A result sink is
  `result_to_arrow` (`engine.rs:629`). A data stream sink is one `declare_output` per destination
  plus `declare_output_broadcast` or `declare_output_hash_key` (`engine.rs:536-547`), which become
  a `partition_spec` on the C++ side (`src/sirius_ffi.cpp:1134-1147`) and a `STREAMING_SINK` at
  the plan root (`src/exec/streaming_fragment.cpp:303-322`; spec at
  `src/exec/streaming_fragment.hpp:69-75`). Hash partitioning runs in C++; Rust passes only key
  column indexes.
- **Where the FE's fields are read.**

  | FE field | Read at | Drives |
  |---|---|---|
  | `per_exch_num_senders` | `compute_node_service.rs:2822-2848` (`receiver_exchanges`) | expected sender count per exchange node; the receiver is parked until that many senders are complete (`local_exchange.rs:238`, `:546`) |
  | `destinations` | `compute_node_service.rs:2141-2159` | one output stream per destination, in order |
  | `output_partition.type` + destination count | `compute_node_service.rs:2343-2362` (`sink_mode`) | one destination = gather; UNPARTITIONED = broadcast; HASH_PARTITIONED = hash; anything else is refused |
  | `output_partition.partition_exprs` | `.../starrocks-plan-translator/src/lib.rs:326-334` | hash key column indexes |

  `num_senders` and `instances_number` are not read (reported by a read of another checkout of
  the same code; not re-checked on this branch).
- **Scheduling in the wrapper (the part to remove).** A fragment with exchange inputs is
  registered and parked; it runs only after every expected sender has finished, when
  `take_ready` hands it back (`experimental/starrocks/src/local_exchange.rs:238`, `:546`). Rows
  between CNs travel in the Rust ring transport (`experimental/starrocks/src/ring_transport.rs`,
  `ring_nixl.rs`) and land through `src/exec/exchange_ring*` and `exchange_inbox*`. This branch has
  no `nixl_transport.rs` or `src/exec/exchange_direct.*`; the ring replaced them upstream.

### B4. What the d-sirius exchange needs to send to 2 of 4 nodes

The exchange is in this branch and is built unconditionally: `src/exchange/CMakeLists.txt` adds
its sources to `sirius_objects`, and NIXL is a required dependency
(`cmake/sirius-dependencies.cmake:24-26`).

What already fits:

- **The source takes any sender set.** Its constructor takes `std::set<rank_t> senders`
  (`src/op/sirius_physical_exchange_source.hpp:57-62`), ends when every sender has ended, treats a
  batch from a non-member as an error and ignores an end from one
  (`src/op/sirius_physical_exchange_source.cpp:118-126`, `:142-148`). Only the planner fills it
  with every rank (`src/planner/distributed_plan.cpp:161-166`).
- **The transport does not care who takes part.** Credits are per peer, fixed at start
  (`src/exchange/transport.hpp:78-81`), and ends are counted per (sender, stream). A peer that an
  exchange never uses costs idle ring frames only.
- **Streams are addressed by number.** `make_stream_id(query, n)` with 20 bits for `n`
  (`src/exchange/transport.hpp:50-69`), so the FE's exchange node id can be `n`.

What hard-codes "every rank" or "rank i is partition i":

| Place | Today | Needed |
|---|---|---|
| `exchange_spec` (`src/op/sirius_physical_exchange_sink.hpp:37-68`) | hash, range, broadcast to all ranks; gather to one `target` | an ordered target list; gather becomes a list of one |
| `sirius_physical_exchange_sink::route` (`.cpp:216-250`) | `slices(world_size)`, `hash_partition(..., world_size, ...)`, `slices[r] = parts[r]` | partition into `targets.size()` parts; part `i` goes to rank `targets[i]` |
| End of stream (`.cpp:342-348`) | closes to `target` or to every rank | closes to the targets only |
| NULL-key and one-row-to-everyone loops (`.cpp:169`, `:182`) | loop over `world_size` | loop over targets |
| Range boundaries (`.cpp:129`) | expects `world_size - 1` boundaries | `targets.size() - 1` (not needed for this query) |
| Sender set (`src/planner/distributed_plan.cpp:161-166`) | every rank, or none off the gather target | the sending stage's workers |
| Planning model (`src/planner/distributed_plan.hpp:66-75`, `src/planner/sirius_physical_plan_generator.cpp:2442-2453`) | every rank plans the same SQL, `distribute_plan()` inserts the exchanges, then all ranks compare plan shapes in an all-gather | a host-planned fragment must get its exchange operators from the host's description, and must skip `distribute_plan()` and the shape check |
| Scan share (`src/planner/distributed_plan.cpp:540-558`) | (rank, world size) picks this rank's files | the FE's scan ranges are the share; the rank rule must not apply |
| Query number (`src/exchange/distributed_session.hpp:81-87`) | counted per connection, equal on all ranks because all run the same statements | supplied by the host, derived from the FE's query id |
| World set-up (`src/exchange/nixl_fabric.hpp:61-64`, `src/exchange/distributed_session.hpp:51-59`; `SET sirius_exchange_peers`, `sirius_exchange_rank` at `src/sirius_extension.cpp:4049-4056`) | peers and rank come from SQL settings, fixed once connected | the FFI context needs the same two values at creation; a table maps each CN's brpc address to its rank |
| Collectives (`src/exchange/all_gather.cpp`) | loop over every rank | a member list; only needed once runtime-filter merges and sort boundaries are reused (step 14) |

Two more gaps are not in the exchange itself but block its use from the CN:

- **One fragment at a time per context.** "build(), run() and Context::execute_substrait execute
  one at a time per Context" (`include/sirius/ffi.hpp:416-418`). A receiving stage must run while
  its senders run, on the same CN, or the senders stall on credits. The exchange service does
  hold what arrives before a stream is attached, but outside any repository, so it cannot spill
  (`src/exchange/exchange_service.hpp:52`, `:123-124`).
- **One instance of a stage per CN.** Exchange addressing is by rank. If the FE puts two instances
  of the same fragment on one CN, rank alone cannot tell them apart. The saved plans for this query
  never do that; the first version should refuse it.

### B5. Other findings that affect the plan

- The saved `EXPLAIN SCHEDULER` output scans an OLAP table (`/tmp/aocsa-plans/sr_scheduler_exch2.txt`,
  `0:OlapScanNode`). The translator has no OLAP scan, so for Sirius CNs `weather` must be an
  external Parquet table, so that the FE sends HDFS or file scan nodes with file ranges.
- The FE chooses the bindings. In the saved 4 → 2 → 1 plan the two middle instances are on
  backends 10004 and 10003 and the root on 10005, not on the first two nodes as in the
  hand-written target.
- The FE's scan ranges are an explicit split list per instance, so the joined plan will print
  `shards=explicit_splits`, not `files_round_robin` (same as the book's Q4 example).
- The translator turns the FE's partial aggregate into a complete `count(*)` aggregate and the
  final one into a complete `sum(cnt)` aggregate. That is correct, but it is two full aggregations
  rather than the engine's own partial/merge split (`HASH_GROUP_BY` then `MERGE_GROUP_BY`,
  `src/planner/distributed_plan.cpp:332-351`).

## C. The plan

### C1. Position on the open design point

**Each CN receives and builds the instance form: only the stages it runs, one per fragment
instance the FE sends it, with no FE change. The joined plan is a view.**

Concretely, a CN turns each `TExecPlanFragmentParams` into one stage whose edges are d-sirius
exchange operators: the sink's targets come from `destinations`, the source's sender count from
`per_exch_num_senders`, the exchange id from the FE's exchange node id. It starts the stage when
it arrives. The joined plan in the notation above is assembled from all instances' parameters by
a tool (and logged by each CN for its own stages) to explain the query and to check that every
edge agrees on both sides. It is not what runs.

Why:

1. A CN never sees the whole query. The FE sends it its own instances, one RPC per fragment, and
   does not say how many more will come. A joined plan cannot be built on a CN without changing
   the FE or adding a round of CN-to-CN plan collection before anything starts.
2. What makes an exchange correct is local to the edge: exchange id, mode, key types, number of
   partitions, number of senders. The FE already gives both ends of every edge those values.
3. The FE keeps addressing instances: it expects a status report per instance, fetches the result
   from the root instance's CN, and cancels by instance. One plan per query would have to be
   mapped back to instances for all three.
4. d-sirius's own model (every rank plans the same statement and compares plan shapes) does not
   carry over anyway once stages have different widths: a rank outside a stage's worker set must
   not run that stage, so membership has to be explicit in either form.

What the user's goal keeps: a stage per fragment, an exchange per fragment boundary, a worker
group per stage, the d-sirius exchange operators, and no fragment scheduling in the wrapper. What
changes: the plan that is "sent to d-sirius" is each CN's own stages, not the joined plan.

What the other choice (join first, send one plan to every rank) would cost:

- an FE change, or a coordinator CN that collects every fragment before any stage starts;
- a way to ship a plan between processes (the Plan IR has no serialization, and d-sirius ships no
  plan today: `src/planner/distributed_plan.hpp:66-75`);
- stage membership in the engine so that non-member ranks skip pipelines, sinks and collectives;
- a mapping from the joined plan back to FE instances for reports, result fetch and cancel.

What it would buy: one admission decision per query, whole-plan validation before any row moves,
and the d-sirius plan rewrites applied across fragment boundaries. The first two are reachable in
the instance form through the edge check (step 13); the third is step 14.

### C2. Steps

Owner tags: **[T]** translator and CN (`experimental/starrocks/`), **[E]** engine and d-sirius
exchange (`src/`), **[IR]** libsirius Plan IR, which belongs upstream with the authors of #2500,
#2662, #2663.

| # | Step | Files | Verified by | Owner | Needs |
|---|---|---|---|---|---|
| 0 | Baseline: FE plus 4 Sirius CNs on this host (one GPU each), `weather` as an external Parquet table, `SET parallel_exchange_instance_num = 2`; run the query on today's store-and-forward path | new `experimental/starrocks/integration/weather-4cn.sh` | result equals DuckDB over `weather/part-{0..3}.parquet`; `EXPLAIN SCHEDULER` shows 4, 2 and 1 instances | T | a shared x86_64 `libnixl.so` for today's ring transport (section A), or the aarch64 host that has one |
| 1 | Save the FE's fragments of the query as fixtures: the thrift bytes of all 7 instances | `experimental/starrocks/src/compute_node_service.rs` (dump switch), `experimental/starrocks/crates/starrocks-plan-translator/tests/fixtures/` | a unit test decodes the 7 fixtures | T | 0 |
| 2 | The joined plan as a view: build worker sets, bindings, stages and edges from the instances' parameters and print them in the notation above | new `experimental/starrocks/crates/starrocks-plan-translator/src/stage_plan.rs` | unit test on the fixtures prints the target plan (with the FE's real bindings and `explicit_splits`); it fails if `destinations` and `per_exch_num_senders` disagree across an edge | T | 1 |
| 3 | Plan IR: string type; scan with a file or split list and a column projection | `include/sirius-c/schema.h`, `include/sirius-c/plan/plan.h`, `src/c_api/plan.cpp`, `src/c_api/plan_internal.hpp`, `rust/crates/sirius-sys/src/handles/plan.rs`, `rust/crates/sirius/src/plan.rs`, `include/sirius/plan/plan.hpp` | C, Rust and C++ plan tests; `describe()` prints the Scan line | IR | upstream agreement |
| 4 | Plan IR: aggregate node with keys, measures (`count(*)`), and a partial or final phase with its state schema | same files as 3 | plan tests; `describe()` prints both Aggregate lines | IR | 3 |
| 5 | Plan IR: worker sets, exchange ids, `exchange_sink` (hash, gather) and `exchange_source` with sized target and sender sets, an `Output` node, and the instance form (`create_instance`) | same files as 3 | plan tests; `describe()` of the three instance plans prints S1, S2, S3; step 2's view is rebuilt from IR objects and prints the same text | IR | 4 |
| 6 | Exchange sink routes to a target list | `src/op/sirius_physical_exchange_sink.{hpp,cpp}`; no change to other operators | new case in `test/cpp/exchange/`: world of 4, targets {1, 2}; rows and ends reach ranks 1 and 2 only; existing exchange tests pass with the default (all ranks) | E | none |
| 7 | A context joins a fixed world at creation and accepts host-planned fragments: peers and rank through the FFI; fragments skip `distribute_plan()`, the shape check and the rank scan share | `include/sirius/ffi.hpp`, `src/sirius_ffi.cpp`, `src/sirius_config.hpp`, `src/planner/sirius_physical_plan_generator.cpp` (two guards), `rust/crates/sirius-ffi/src/{bridge.rs,lib.rs}` | FFI test: a context created with 2 peers runs a plain fragment over a given file list and reads exactly those files | E | none |
| 8 | Fragment edges as exchange operators: declare an exchange output (id, mode, keys, targets) or input (id, sender count) on a `Fragment`; the FE gives a receiver the count of its senders, not their ranks, so the exchange source gets a constructor that ends the stream after that many ranks end it; the lowering puts `EXCHANGE_SINK` or `EXCHANGE_SOURCE` where the streaming sink or source goes today; the host supplies the query number | new `src/exchange/fragment_edges.{hpp,cpp}`, `src/op/sirius_physical_exchange_source.{hpp,cpp}`, `src/exec/streaming_fragment.{hpp,cpp}` (one call), `include/sirius/ffi.hpp`, `src/sirius_ffi.cpp`, `rust/crates/sirius-ffi/src/{bridge.rs,lib.rs}` | new test next to `test/cpp/exchange/test_exchange_plan_reuse.cpp`: a hash-sink fragment and a source fragment exchange rows across two ranks; row counts match | E | 6, 7 |
| 9 | Several fragments of one context run at the same time | `src/sirius_ffi.cpp` (a connection per running fragment instead of one behind `conn_mutex`), `src/exec/streaming_fragment.cpp`, `experimental/starrocks/src/engine.rs` (a thread per running fragment) | FFI test: start a receiving fragment, then its sender, in one context; both finish. Second case with more data than the ring holds | E | 8 |
| 10 | CN start-up: exchange peers and rank as flags; table from brpc address to rank | `experimental/starrocks/src/lib.rs` (`ComputeNodeConfig`), `main.rs`, `engine.rs` | 4 CNs start on this host and each logs a connected world of 4 | T | 7 |
| 11 | Translator emits edges instead of stream reads: a fragment's inputs and output carry exchange id, mode, key columns, target ranks and sender ranks | `experimental/starrocks/crates/starrocks-plan-translator/src/{lib.rs,node_translator.rs}`, `experimental/starrocks/src/compute_node_service.rs` (`receiver_exchanges`, `sink_mode`, the destinations loop) | translator tests on the fixtures: S1 hash on `RainToday` to 2 targets; S2 input x1 with 4 senders and a gather output; S3 input x2 with 2 senders | T | 2, 8 |
| 12 | The CN starts every instance when it arrives; remove the parking and readiness path for data edges | `experimental/starrocks/src/{compute_node_service.rs,local_exchange.rs,engine.rs,fragment_executor.rs}` | the query from step 0 end to end: same result; CN logs show stream x1 with 4 senders and 2 targets, x2 with 2 senders and 1 target; the two CNs outside S2 receive nothing on x1 | T | 9, 10, 11 |
| 13 | Edge check and the joined view at run time: each CN logs its stages in the notation; a test joins the logs of the 4 CNs and compares with step 2 | `experimental/starrocks/src/compute_node_service.rs`, `stage_plan.rs` | the joined text equals the view from the fixtures | T | 12 |
| 14 | Reuse of d-sirius plan rewrites across fragments: the engine's partial/merge aggregate split, runtime-filter merge and sort boundaries over a member list | `src/planner/distributed_plan.cpp`, `src/exchange/all_gather.{hpp,cpp}`, translator | separate plan; not needed for the example query | E, T | 12 |

Query end, failure and cancel (map the FE query id to the exchange query number, call
`exchange_service::abort` and `forget`) are part of step 12.

### C3. What depends on upstream

Steps 3, 4 and 5 are the Plan IR and belong with the authors of #2500, #2662 and #2663. They are
construction and `describe()` only, in the style of #2500, and the book already names the
interface. Nothing in steps 6 to 13 waits for them: until they land, the view of step 2 lives in
translator structs, and stage bodies keep going to the engine as Substrait through
`sirius::ffi::Fragment`.

A prepare-and-execute call for a built Plan IR object is also upstream work and is not in this
plan. When it exists, step 11 changes from "Substrait body plus declared edges" to "one instance
plan", and step 8's FFI additions go away.

Recommendation: offer steps 3 to 5 to the PR authors as a proposal that follows the book's
names, and start on 0, 1, 2, 6 and 7, which are independent of each other and of upstream.

### C4. Risks

- **Step 9 is the largest engine item.** The FFI contract today is one run at a time per context.
  If it slips, steps 10 to 12 can still be brought up with senders run before receivers and the
  exchange service holding early arrivals, which is enough for `weather` but cannot spill.
- **The CN's NIXL build on this host.** Today's CN-to-CN transport needs the `nixl-sys` crate and a
  shared `libnixl.so`, which this host does not have for x86_64 (section A). That blocks only the
  baseline of step 0. The target path does not need it: the d-sirius exchange uses the NIXL that is
  linked statically into `libsirius`, so after step 12 the `nixl-transport` feature is no longer
  on the data path.
- **Hash agreement.** Both ends of x1 are Sirius CNs and use the same seed
  (`src/op/sirius_physical_exchange_sink.hpp:49`), so this query is safe. A native StarRocks
  backend cannot take part in a hash exchange.

## D. Decisions and status (2026-12-01)

Decisions on the plan page (`starrocks-libsirius-plan.html`):

1. The reference for the result is DuckDB only; the fixtures come from CNs without `nixl-transport`.
2. A scan of some of a pin's files reads the files, as on `main`. The branch's file-subset
   serving (`d91adeaf0`) is taken out of this branch: `src/op/scan/parquet_scan_core.cpp`,
   `parquet_scan_types.hpp`, `src/pin_table.{hpp,cpp}`, `src/scan_manager/sirius_scan_manager.{hpp,cpp}`
   and `test/cpp/scan_manager/test_cached_serving_hardening.cpp` are `main`'s again, with the
   byte-range refusal (`1642053df`) kept. The test that failed in section A passes.
3. Each CN builds its own stages from the FE's RPCs; the joined plan is a view.
4. Steps 3 to 5 (Plan IR) go to the authors of #2500 as a proposal. The proposal is not written.

| Step | State | Evidence |
|---|---|---|
| 0 | Done on the new path (`integration/weather-4cn-run.sh`): the query returns DuckDB's rows (`No 62392331`, `Yes 17607669`) on 4 engine-linked CNs in exchange mode. The old store-and-forward path was not run as a baseline | `experimental/starrocks/integration/weather-4cn.sh` starts its own FE (StarRocks 4.1.3) and 4 CNs in translate-only mode, which accept and dump every fragment and run none |
| 1 | Done | `experimental/starrocks/crates/starrocks-plan-translator/tests/fixtures/weather-4cn/`: 4 leaf, 2 merge, 1 gather instance, with a README of the SQL, the scheduler text and which CN got which instance. The dump switch already existed (`SIRIUS_CN_DUMP_FRAGMENTS`) |
| 2 | Done | `src/stage_plan.rs` in the translator crate; `cargo test -p starrocks-plan-translator --test stage_plan`: 12 passed, one of them the weather query on the 7 fixtures. Leaf bindings print `?` (the FE's thrift does not carry an instance's own address) and measures print without an alias |
| 3 to 5 | Not started (upstream) | |
| 6 | Done | `exchange_spec::targets`; `[exchange][operators]`: world of 4, targets {2, 1}, ranks 0 and 3 get neither rows nor an end |
| 7 | Done except the connect of two or more peers through the FFI, which no test covers | `sirius_exchange_host_planned`, `operator_params::plans_exchanges()` at three planner sites, `sirius::ffi::make_context_with_exchange`, `SiriusContext::with_exchange` in `sirius-ffi`; tests in `[exchange][planner]`, `[planner][distributed]`, and an FFI test on a world of one |
| 8 | Done (`06d27513b`). A fragment declares exchange inputs and an exchange output; the lowering is in `src/exchange/fragment_edges.{hpp,cpp}`; the host ends or aborts the query (`Context::end_exchange_query`, `abort_exchange_query`). Not covered: two contexts or a real network; the Rust wrapper is compiled only | `[exchange][fragment_edges]` (7 cases over the loopback fabric), one FFI test in a world of one, full suite passes |
| 9 | Done (`f3061e1f1`). Each `Fragment` has its own connection; `build()` plans under planning admission; stream views are temporary; `Context::interrupt()` cancels every run in flight. N fragments at once need `sirius.max_concurrent_queries >= N` | 7 new tests in `[sirius_ffi]` and `[fragment_edges]`; full suite passes |
| 10, 11 | Done (`fa7c5fe3c`). `--exchange-peers` and `--brpc-peers` put a CN in exchange mode; its rank is the index of its own brpc address; senders declare an exchange output to their destinations' ranks, receivers declare exchange inputs with the FE's sender counts and start on arrival; the query number is 44 bits of the FE query id. The old ring and parking path stays for a CN started without the flags, and runtime filters are off in exchange mode | 219 CN tests without the engine, 31 recorded-fragment tests |
| 12 | Done (`bdff19f06`). Exchange-mode runs are built on the engine thread and run on worker threads. The parking path is not removed, only unused in exchange mode | 222 engine-linked CN tests; a test that hangs without the change |
| 13 | Done. In exchange mode a CN logs each fragment instance it accepts as a stage (`stage_plan::describe_instance`), and a CN started with `SIRIUS_CN_DUMP_FRAGMENTS` also writes each instance in thrift binary. The translator's `stage_view` example joins what all CNs wrote into the plan of stages and fails if two ends of an exchange disagree. `weather-4cn-run.sh` compares the joined stages of its run with the recorded fixtures' stages, bindings left out; `tpch-4cn-run.sh` joins each query's instances and fails the query if they do not join | 13 stage-plan tests; a CN test of the binary dump; the weather run's stages equal the recorded ones; the 22 TPC-H queries each join into one plan at SF1 and SF10 |
| 14 | Partly done. What each of the three rewrites does in d-sirius, what exchange mode does instead and the smallest change for each are under "Step 14: plan rewrites across fragments". One runtime-filter case is in: a fragment's stream input counts as an opaque build, so the engine arms its own dynamic filter for a join whose build arrives from another fragment (`build_filter_evidence.cpp`). The aggregate split, filters that reach the scan of another fragment and sort boundaries are not built | On TPC-H SF10000 on a GB200 node, hinted Q8 goes from 160 s to 20 s, Q5 from 119 s to 19 s and Q9 from 257 s to 27 s; the 22 queries at SF100 and SF10000 return the expected rows; the C++ suite passes except one NIXL connect test that timed out in 3 runs on a shared host and passed in 2 earlier runs, one of them with this change |

`pixi run make test` on this state: all 8 shards and the `context`, `cuda_fault`, `fault_mgpu`,
`multi_gpu`, `late_mat` and `late_mat_fused` steps pass. An earlier run on the same exchange
code had one failure, `two ranks in one process exchange batches over NIXL or through host
staging` (rank 1 reached 0 of 1 peers in 120 s), while the fixture cluster was starting on the
same host; it passed alone and in the next full run.

Found while recording the fixtures:

- The FE's `EXPLAIN SCHEDULER` and the query it then runs agree on where the leaves go but not
  on the merge and gather instances.
- The FE cuts the 4 files into 31 byte-range splits and gives each leaf 7 or 8 of them, mixed
  across files, so a leaf does not read whole files.
- The exchange node ids are 2 and 4, not 1 and 2 as in the hand-written target.

A second, C++-first track on top of PR #2663 is planned in
[starrocks-libsirius-cpp-plan.md](starrocks-libsirius-cpp-plan.md).

### First end-to-end runs (2026-12-02)

`experimental/starrocks/integration/weather-4cn-run.sh` starts its own FE and 4 CNs in exchange
mode, one GPU each, runs the weather query with `parallel_exchange_instance_num = 2`, and diffs
the rows against DuckDB over the same files. It passed in 8 runs with the final script (7 by the
helper, 1 by me); the query takes about 250 ms from a cold client, about 160 ms on the CNs. The
FE placed the merges and the gather differently in each run, including one where one CN ran the
gather, a merge and a leaf at once.

What it took beyond the planned steps:

- An engine fix: `make_context_with_exchange` used `SET sirius_exchange_*`, but the FFI's
  embedded database loads no Sirius extension, so those settings do not exist there
  (`src/sirius_ffi.cpp`, in `bdff19f06`).
- The engine config needs explicit memory limits when 4 engines share a host
  (`memory.gpu.usage_limit_bytes`, `memory.host.capacity_bytes`); the defaults take 99% of a GPU
  and 90% of a NUMA node per engine.
- `UCX_TLS=cuda_copy,cuda_ipc,tcp,self`, as d-sirius's one-host launcher sets.

Open after these runs:

- One run without the `UCX_TLS` restriction crashed a CN inside UCX 1.21.0 on its first exchange
  write (`ucp_worker_add_rkey_config`, a NULL lane-distance array after the endpoint was
  reconfigured). Four later runs without the restriction and all runs with it passed, so the
  restriction is not shown to prevent it.
- Only this one aggregate has run. Joins, broadcast and ordered exchanges, failure and cancel
  during GPU work, the loss of a peer, and a query without an FE timeout are untested on 4 CNs.
- A query is ended on the gather CN when its result is delivered; the other CNs end it on an FE
  cancel or at the query deadline.
- That stream 2 reaches only the two merge CNs rests on the senders' declared targets and the
  row totals; the engine logs nothing on the receiving side.

### TPC-H in exchange mode

`experimental/starrocks/integration/tpch-4cn-run.sh` runs the 22 TPC-H queries of the test tools
repo (`tests/tpch/qNN.sql`, `FILES()` over Parquet) on an FE and 4 CNs in exchange mode and
compares each result with DuckDB through that repo's `tpch_files_compare.py`. All 22 return
DuckDB's result on `tpch_sf1` and `tpch_sf10`, with no change to the CN or the engine.

What a run needs:

- The session settings of the tools' harness: `pipeline_dop = 1` and
  `parallel_fragment_exec_instance_num = 1`. With them the FE puts at most one instance of a
  fragment on a CN, which exchange mode requires.
- `sirius.max_concurrent_queries: 16` in each engine's config. A fragment holds an admission
  permit from its start to its end, also while it waits for its senders, so a CN needs a permit
  for every fragment of a query it runs. The FE cuts these queries into up to 12 fragments.
- Data on local disk. On this host a direct 4 MiB read from `/scratch/sirius/datasets` (GPFS)
  takes either about 4 ms or about 5.5 s, so a query over it can stall for tens of seconds. The
  script copies `TPCH_SOURCE` to local disk on its first run and reads the copy.

Limits of exchange mode that these queries do not reach: runtime filters are off; a second
instance of a fragment on one CN is refused; after a CN dies the other ranks refuse queries
until every rank restarts.

### Step 14: plan rewrites across fragments

What d-sirius plans across its ranks, and what a query gets in exchange mode instead:

| Rewrite | d-sirius | Exchange mode today | Smallest change |
|---|---|---|---|
| Partial and merge aggregate | The exchange sits between `HASH_GROUP_BY` and `PARTITION`, so per-batch partials stream to the receivers, which only merge (`distributed_plan.cpp`, `hash_below`) | The translator sends each FE aggregate as a complete Substrait aggregate, and the engine wraps each one in its whole local chain. A sender partitions and merges all its partials before it sends anything, and a receiver aggregates the received rows once more before its own merge. The result is correct | Read the Substrait aggregation phase in the physical planner: an initial phase stops at the partial operator, a final phase plans only the merge. The partial layout (AVG as sum and count, wide SUM carriers) becomes the schema of the edge, so the translator has to emit that layout. About 5 files in the engine and the translator |
| Runtime filters | Each rank's Bloom for a hash-exchanged join is ORed across all ranks before the probe side is sent (`bloom_all_gather_merge`) | None across fragments: the FE's runtime filters are off, and the engine's own filter discovery stops at an exchange operator. The CN's ring path has them (`runtime_filters.rs`), with exact keys or bounds sent from the build's fragment to the scans of other fragments | A filter built where the build side ends has to reach the scan of another fragment on other ranks. The engine has no call for that. Either the CN's share protocol moves into exchange mode, or `all_gather` takes a member list and the merged filter gets a way to a scan outside its plan. The larger of the three |
| Sort boundaries | Samples are gathered from all ranks, rows are range-partitioned and the final gather keeps rank order | Every sender sorts, and the root sorts all rows again (`translate_exchange` wraps the stream read in a sort). There is no range routing and no ordered source through the edge calls | An `ordered` flag on an exchange input and a merge at the root, about 4 files. A range-partitioned sort also needs sampling over a member list, which the FE does not plan |

**The case that is built.** A join whose build side is a fragment's stream input got no dynamic
filter, because the planner asks for evidence that the build is selective and a stream read
gives none. With one more case in `build_relation_is_opaque` (a `sirius_stream_source` scan
counts as a `CTE_REF` does), the engine wires its filter into the probe scan of such a join. A
filter built from the rows that reached a rank is valid for that rank's join whether those rows
are the whole build or a hash share of it, because the filtered scan feeds only that join.

It was measured twice, with opposite results:

- On the x86 host at SF100 it changed nothing (59.9 s without, 59.2 s with, for the 22
  queries). The scans there are limited by the local disk, and it was first left out.
- On a GB200 node at SF10000 it decides Q5, Q8 and Q9. Without it the stage that scans
  `lineitem` and probes a broadcast build takes 100 to 250 s whatever happens after it: the
  engine log of one CN shows 3,313 requests to move GPU memory to host during Q8 and `Not
  wiring dynamic filter(s): build side carries no ... evidence` for its joins, so all 60 billion
  `lineitem` rows are carried to the join. With it, hinted Q8 takes 20 s instead of 160 s, Q5
  19 s instead of 119 s and Q9 27 s instead of 257 s.

A form of Q5, Q8 and Q9 with no large shuffle at all (every reduced side broadcast) took the
same time as the shuffled form, both without the filter (114 s, 182 s, timeout) and with it
(16 s, 23 s, 27 s). So for these queries the shuffle was never the cost, and a filter that
reaches the scan of another fragment (the second row of the table) is not what they lacked.

### The d-sirius SF10000 benchmark through exchange mode (2026-12-02)

The reference is the d-sirius run `v2-sf10k-n1-nogds-gcn02` of 2026-11-16: one GB200 node, 4
ranks, TPC-H SF10000 with DOUBLE money columns read from the shared file system without GDS,
each query twice, 237.1 s as the sum of the faster runs.

A harness for the same run through the FE and 4 exchange-mode CNs is in
`~/starrocks-exchange-bench` (outside the repository): the reference's 22 query texts over
`FILES()`, its order (Q1 to Q8, Q10 to Q22, Q9), each query twice, its engine config, and its
own result rows as the expected answers. `bench.sh` drives `tpch-4cn-run.sh`, whose engine
config can now be set from the environment.

What differs from the reference:

- This branch's engine is `main` plus the plan-construction PRs, not the d-sirius branch of the
  reference (`147b0f315`). It has no `SIRIUS_GDS`, no `SIRIUS_PRIORITY_DOWNSTREAM_FIRST` and no
  `enable_complete_group_having`, and it refuses `max_dynamic_filter_bloom_bytes_per_gpu` as
  removed.
- The FE plans the queries, without statistics for `FILES()` tables, and there is no DuckDB
  session, so `parquet_footer_statistics` does not apply. Each query runs in its own FE session.
- `substring(c_phone from 1 for 2)` in Q22 is written `substring(c_phone, 1, 2)`.
- Answers are compared as the TPC-H script does: rows paired on their non-fractional cells,
  numbers within 0.5%.

It could not run on the host of this work (x86_64, 4 GPUs of 98 GB):

- Reads from `/scratch` stall. During a run at SF100 the CNs' io_uring workers sat in the kernel
  for minutes, with 0% GPU use, and the CNs could not exit until the reads returned. Direct and
  buffered reads of 256 MB to 1 GB from three directories did not finish in 60 to 100 s, also
  with no other reader of mine.
- SF10000 is about 3 TB, and local disk has under 600 GB free.

So it ran on a GB200 node under Slurm; the results are at the end of this section.

**SF100 on local disk.** As a check of the harness, the 22 queries ran on TPC-H SF100 generated
with tpchgen-rs (DECIMAL money columns), each twice, against DuckDB's answers:

- 21 of 22 queries returned DuckDB's result in both runs; the faster runs sum to 59.9 s.
- Q5 failed in both runs, and with and without the filter change: `OOM at operator HASH_JOIN`
  after 100 retries. The FE joins `lineitem` with a broadcast `orders` first. The test tools
  repo has hinted forms of Q5, Q8 and Q9 for this reason (`tests/tpch-hinted`).
- The times are those of the local disk, not of the engine: it reads 1.6 GB/s, with one reader
  or six, and Q6 took 2.06 s in both of its runs.

**SF10000 on a GB200 node.** Slurm jobs 28697 (all 22 queries) and 28751 (Q2, Q10 and Q18 again,
with DOUBLE hash keys allowed), each on one exclusive node (`presto-gb200-gcn-04`):
4 GPUs of 189 GB, one CN per GPU, the FE on the same node, the float dataset read from
`/scratch`, the reference's config without the keys this engine does not have, a 300 s timeout.
The job script is `~/starrocks-exchange-bench/job.sh`.

| Query | Exchange mode run 1 (s) | run 2 (s) | d-sirius run 1 (s) | run 2 (s) | Ratio of the faster runs | Note |
|---|---:|---:|---:|---:|---:|---|
| 1 | 15.8 | 12.5 | 15.3 | 11.7 | 1.1 |  |
| 2 | fail | fail | 2.1 | 1.2 |  | GPU out of memory in a hash join (after the DOUBLE-key fix) |
| 3 | 17.4 | 17.0 | 12.9 | 12.5 | 1.4 | times from the FE audit log; rows equal the reference's up to tied rows |
| 4 | 8.1 | 8.0 | 5.5 | 5.3 | 1.5 |  |
| 5 | fail | fail | 14.0 | 13.8 |  | GPU out of memory in a hash join |
| 6 | 20.4 | 10.2 | 10.4 | 11.0 | 1.0 |  |
| 7 | 19.6 | 19.6 | 16.1 | 15.4 | 1.3 |  |
| 8 | 140.8 | 152.8 | 18.5 | 18.1 | 7.8 |  |
| 9 | fail | fail | 20.6 | 20.1 |  | timeout at 300 s |
| 10 | fail | fail | 14.6 | 14.3 |  | out of memory (after the DOUBLE-key fix) |
| 11 | 22.5 | 22.4 | 4.4 | 3.9 | 5.8 | 9.4 million result rows through the MySQL client |
| 12 | 9.3 | 9.2 | 8.4 | 8.3 | 1.1 |  |
| 13 | 9.3 | 9.0 | 7.2 | 7.1 | 1.3 |  |
| 14 | 14.8 | 14.0 | 13.1 | 13.2 | 1.1 |  |
| 15 | fail | fail | 12.6 | 13.0 |  | 0 rows, the reference has 1 |
| 16 | 3.1 | 2.9 | 1.2 | 1.2 | 2.4 |  |
| 17 | 218.7 | 220.4 | 11.7 | 11.5 | 18.9 |  |
| 18 | 110.2 | 83.3 | 7.0 | 7.0 | 12.0 | after the DOUBLE-key fix; times from the FE audit log; tied rows differ |
| 19 | 15.3 | 14.8 | 17.5 | 17.5 | 0.8 |  |
| 20 | 15.0 | 14.7 | 12.6 | 12.7 | 1.2 |  |
| 21 | fail | fail | 16.7 | 16.7 |  | timeout at 300 s |
| 22 | 57.5 | 3.4 | 2.7 | 2.7 | 1.3 |  |

- 16 of 22 queries returned the reference's rows in both runs (Q3 and Q18 up to rows tied at the
  LIMIT). Their faster runs sum to 600.3 s, against 158.4 s for the same 16 queries in the
  reference. There is no total to set against the reference's 237.1 s, because 6 queries failed;
  those 6 take 78.7 s of it.
- Twelve queries are within 0.8 to 2.4 times the reference and sum to 135.1 s against 118.0 s.
  Q8, Q17 and Q18 are 8 to 19 times slower, and Q11's time includes 9.4 million result rows
  fetched by the MySQL client.
- The failures: Q5 and Q2 end with `OOM at operator HASH_JOIN` after 100 retries and Q10 with
  `out_of_memory`; Q9 and Q21 reach the timeout; Q15 returns no row. In Q15 the FE plans the
  revenue aggregate twice and the query compares the two DOUBLE sums for equality, which is the
  likely reason (not checked further).
- Q2, Q10 and Q18 first failed at planning, because the FE hash-partitions on a DOUBLE column
  and a fragment refused such a key. With that allowed (`streaming_fragment.cpp`), all three pass
  at SF100 against DuckDB, and Q18 passes at SF10000.
- The slow and the failed queries were not analysed one by one. Two differences from d-sirius
  apply to all of them: the FE plans without statistics for `FILES()` tables, so it picks join
  orders and broadcast or shuffle joins blind, and no runtime filter crosses a fragment (step 14).
- Before the full run, the 22 queries ran once at SF100 on the node against DuckDB: 18 passed,
  Q2, Q10 and Q18 failed on the DOUBLE key and Q5 on the same hash-join error.

**The 9 slow or failed queries with join hints or rewritten.** To tell the FE's plan from the
engine, Q5, Q8 and Q9 ran with join hints and `disable_join_reorder` (a small filtered side is
broadcast into the `lineitem` scan before anything is shuffled), and Q2, Q10, Q15, Q17, Q18 and
Q21 ran in another formulation with the same answer (the selective filter applied to `lineitem`
before its aggregate or join; Q21's two sub-queries as one aggregate per order; Q15's maximum as
a top 1). The texts are in `~/starrocks-exchange-bench/tools-hinted`. Each returned DuckDB's
answer to the reference's text at SF100, and the reference's rows at SF10000 (Q18 up to tied
rows). Slurm jobs 28768 and 28827.

| Query | Form | FE's own plan, faster run (s) | Hinted or rewritten run 1 (s) | run 2 (s) | d-sirius faster run (s) | Ratio to d-sirius |
|---|---|---:|---:|---:|---:|---:|
| 2 | rewritten | out of memory | 9.8 | 6.0 | 1.2 | 5.0 |
| 5 | join hints | out of memory | 118.5 | 122.4 | 13.8 | 8.6 |
| 8 | join hints | 140.8 | 167.2 | 160.2 | 18.1 | 8.9 |
| 9 | join hints | timeout | 260.0 | 257.1 | 20.1 | 12.8 |
| 10 | rewritten | out of memory | 43.1 | 18.5 | 14.3 | 1.3 |
| 15 | rewritten | 0 rows | 15.2 | 14.8 | 12.6 | 1.2 |
| 17 | rewritten | 218.7 | 36.6 | 36.4 | 11.5 | 3.2 |
| 18 | rewritten | 83.3 | 16.5 | 16.1 | 7.0 | 2.3 |
| 21 | rewritten | timeout | 25.3 | 24.7 | 16.7 | 1.5 |

- Taking for each query the faster of its forms, the 22 queries sum to 790.5 s against the reference's 237.1 s (3.3 times).
- Q5, Q8 and Q9 are 516.5 s of that; the other 19 sum to 274.0 s against 185.1 s (1.48 times).
- For Q2, Q10, Q15, Q17, Q18 and Q21 the cause was the FE's plan: written so that the selective
  side is applied first, they run in 1.2 to 5 times the reference's time.
- For Q5, Q8 and Q9 it is not the join order alone. With hints Q5 and Q9 complete, 9 and 13
  times slower than the reference, and Q8 is no faster than with the FE's own plan. The cause
  was found afterwards and is not the shuffle: see "With the dynamic filter" below.
- In job 28768 a CN died during Q9 and Q17. The step that prepares the expected answers had
  failed there, so the check ran DuckDB over SF10000 on the node beside the CNs, and the CNs
  were killed (`Killed`, most likely the kernel's out-of-memory killer). With that step fixed,
  job 28827 ran Q9, Q17 and Q18 again with no CN lost; their times above are from it.

**Final run.** Slurm job 29062 on `presto-gb200-gcn-01`, on `f8b3b66e0` (the dynamic filter,
the FE's join order kept, and an abort that stops running fragments): the 22 queries with the
FE's own plans, then the 9 hinted or rewritten forms, each twice, in one job. The 22 queries
also ran once at SF100 on the node against DuckDB first, and all 22 passed.

| Query | FE's own plan run 1 (s) | run 2 (s) | Hinted or rewritten run 1 (s) | run 2 (s) | Form | d-sirius faster run (s) | Best here (s) | Ratio |
|---|---:|---:|---:|---:|---|---:|---:|---:|
| 1 | 15.7 | 13.0 |  |  |  | 11.7 | 13.0 | 1.1 |
| 2 | out of memory | out of memory | 10.3 | 3.1 | rewritten | 1.2 | 3.1 | 2.6 |
| 3 | 18.3 | 15.6 |  |  |  | 12.5 | 15.6 | 1.2 |
| 4 | 8.7 | 8.8 |  |  |  | 5.3 | 8.7 | 1.6 |
| 5 | 97.7 | 122.7 | 18.4 | 18.5 | join hints | 13.8 | 18.4 | 1.3 |
| 6 | 11.7 | 10.5 |  |  |  | 10.4 | 10.5 | 1.0 |
| 7 | 21.3 | 23.1 |  |  |  | 15.4 | 21.3 | 1.4 |
| 8 | 186.7 | 211.8 | 21.6 | 21.0 | join hints | 18.1 | 21.0 | 1.2 |
| 9 | timeout | timeout | 27.1 | 24.5 | join hints | 20.1 | 24.5 | 1.2 |
| 10 | 17.8 | 16.9 | 13.1 | 15.3 | rewritten | 14.3 | 13.1 | 0.9 |
| 11 | 22.8 | 22.8 |  |  |  | 3.9 | 22.8 | 5.9 |
| 12 | 9.3 | 9.4 |  |  |  | 8.3 | 9.3 | 1.1 |
| 13 | 9.3 | 9.0 |  |  |  | 7.1 | 9.0 | 1.3 |
| 14 | 14.7 | 14.9 |  |  |  | 13.1 | 14.7 | 1.1 |
| 15 | 26.8 | 0 rows | 13.8 | 13.8 | rewritten | 12.6 | 13.8 | 1.1 |
| 16 | 2.9 | 2.8 |  |  |  | 1.2 | 2.8 | 2.3 |
| 17 | 248.2 | 242.7 | 19.6 | 18.5 | rewritten | 11.5 | 18.5 | 1.6 |
| 18 | 107.2 | 99.7 | 14.3 | 13.7 | rewritten | 7.0 | 13.7 | 2.0 |
| 19 | 15.0 | 15.1 |  |  |  | 17.5 | 15.0 | 0.9 |
| 20 | 15.2 | 15.4 |  |  |  | 12.6 | 15.2 | 1.2 |
| 21 | timeout | timeout | 24.3 | 20.9 | rewritten | 16.7 | 20.9 | 1.3 |
| 22 | 8.4 | 3.4 |  |  |  | 2.7 | 3.4 | 1.3 |

- Taking for each query the faster of its forms, the 22 queries sum to 308.1 s against the
  reference's 237.1 s, 1.30 times.
- With the FE's own plans alone, 18 of 22 queries return the reference's rows in both runs
  (Q3 and Q18 up to tied rows). Q2 runs out of memory, Q9 and Q21 reach the timeout, and Q15
  returned the row in one run and no row in the other; the hinted or rewritten forms of all
  four pass.
- What is left above 1.5 times: Q11 (its time includes 9.4 million result rows fetched by the
  MySQL client), Q2, Q16, Q18, Q17 and Q4.
- **Join order.** Q5 with the FE's own plan failed because the engine changed the join order
  inside a fragment. The FE's fragment joins `lineitem` with `orders`, then `customer`,
  `supplier`, `nation` and `region`, each of which arrives through an exchange. An exchange
  input has no row estimate (the optimizer plans it as 1 row), and at SF100 the engine's
  join-order pass joined the five inputs with each other first and `lineitem` last. One of
  those joins had only `c_nationkey = s_nationkey` between its sides and asked for 481 GB. A
  context made by `make_context_with_exchange` now turns that pass off (`1ed8fecdd`). Q5 with
  the FE's own plan then passes at SF100 and at SF10000.
- **Q5 with the FE's own plan at SF10000.** The FE shuffles all of `lineitem` and the year's
  `orders` on the order key into one join stage (at SF100 it broadcasts `orders` instead). It
  passes in 83 to 137 s: 5 of 5 runs on `1ed8fecdd` and 8 of 8 on `f8b3b66e0`, in a fresh
  cluster and after Q3 and Q4 (jobs 29059, 29062, 29096, 29097). The abort fix does not change
  it. The time is that of moving GPU memory to host: in three logged runs each CN moved 530 to
  760 GiB during the query, on a 189 GB GPU with a 180 GiB host pool, because the probe rows
  arrive before the join's build side is complete.
  It reached the timeout once, in job 28984 on `1ed8fecdd`, and again in the run right after
  it in the same cluster, which on that commit was still running the first one's fragments.
  That run was not reproduced. In it the build side reached two CNs after 62 s and 163 s,
  against 33 to 48 s in the runs that pass; there is no engine log of it, so what slowed it is
  not known.
- **A failed query and the ones after it.** A fragment learned that its query was aborted
  only when it next read from or sent to the exchange. One with no exchange input, or whose
  inputs had ended, went on scanning and joining and kept its GPU memory. On `1ed8fecdd`, the
  two Q6 runs right after Q2's out-of-memory failure failed at once with `not enough capacity
  to allocate memory`, Q3 to Q7 failed the same way in the benchmark, and Q22 took 67 s right
  after Q21's timeouts. The exchange service now tells a running fragment of the abort, and
  the fragment fails its run (`f8b3b66e0`). With it the Q6 runs after Q2's failure take 12 s,
  Q22 after Q21's timeouts takes 8 s, and the whole benchmark runs in sequence in one job.
  On the x86 host the same sequence shows no gain: the cancelled fragments' scan reads
  already in flight keep the local disk busy for about 5 s, and that disk is the host's limit.

**The run repeated.** Slurm job 29098 on `presto-gb200-gcn-01` ran the same benchmark once more
on the same engine code: the 22 queries sum to 311.2 s (1.31 times the reference), against
308.1 s in job 29062. No query's best time moved by more than 2.0 s, the same four queries
fail with the FE's own plans (Q2, Q9, Q15, Q21), and Q5 with the FE's own plan took 105 s and
91 s.

**Q11.** Its 22.4 s against the reference's 3.9 s is the delivery of 9,365,098 result rows, most
of it in the benchmark's client (job 29102 for the client times):

| Step | Time from the query's start |
|---|---:|
| Every engine stage but the last has ended | 2.0 s |
| The gather CN has the result and hands all of it to the FE in one reply | 3.7 s |
| First row at the client | 5.8 s |
| Last row at the `mysql` command-line client | 7.3 to 7.5 s |
| Last row at pymysql, the benchmark's client | 22.5 to 25.2 s |

- The engine's part is as fast as the reference's whole query. The FE's own time for the query
  follows the client: 22.3 s with pymysql and 7.3 s with `mysql`.
- pymysql parses rows in Python, about 0.6 million rows a second here. At SF100 on the x86 host
  the same query returns 2,887,217 rows in 5.8 s with pymysql and 1.7 s with `mysql`.
- With the `mysql` client Q11 is 1.9 times the reference, and what is left is the result's way
  from the gather CN through the FE to the client. No other query returns enough rows for the
  client to matter: the next largest result is Q20's 380,400 rows.

**With the `mysql` client (current).** `tpch-4cn-run.sh` now reads each result with the `mysql`
command-line client instead of pymysql (`163b7b371`), and a query's time runs from the client's
start to its last row written. Slurm job 29149 on `presto-gb200-gcn-01` ran the whole benchmark
with it; the last column is job 29098, the same engine with the Python client.

| Query | FE's own plan run 1 (s) | run 2 (s) | Hinted or rewritten run 1 (s) | run 2 (s) | Form | d-sirius faster run (s) | Best here (s) | Ratio | Best with the Python client (s) |
|---|---:|---:|---:|---:|---|---:|---:|---:|---:|
| 1 | 20.5 | 13.7 |  |  |  | 11.7 | 13.7 | 1.2 | 13.0 |
| 2 | out of memory | out of memory | 8.8 | 2.7 | rewritten | 1.2 | 2.7 | 2.2 | 3.6 |
| 3 | 19.4 | 19.6 |  |  |  | 12.5 | 19.4 | 1.6 | 17.5 |
| 4 | 8.3 | 8.7 |  |  |  | 5.3 | 8.3 | 1.5 | 7.3 |
| 5 | 93.5 | 104.1 | 19.1 | 18.7 | join hints | 13.8 | 18.7 | 1.4 | 18.3 |
| 6 | 13.2 | 10.7 |  |  |  | 10.4 | 10.7 | 1.0 | 10.5 |
| 7 | 24.5 | 20.5 |  |  |  | 15.4 | 20.5 | 1.3 | 20.2 |
| 8 | 175.3 | 213.1 | 21.3 | 21.8 | join hints | 18.1 | 21.3 | 1.2 | 20.3 |
| 9 | timeout | timeout | 25.5 | 27.9 | join hints | 20.1 | 25.5 | 1.3 | 26.0 |
| 10 | 18.2 | 19.6 | 13.6 | 16.3 | rewritten | 14.3 | 13.6 | 1.0 | 15.0 |
| 11 | 7.5 | 7.6 |  |  |  | 3.9 | 7.5 | 1.9 | 22.4 |
| 12 | 9.9 | 9.6 |  |  |  | 8.3 | 9.6 | 1.2 | 9.4 |
| 13 | 9.3 | 9.2 |  |  |  | 7.1 | 9.2 | 1.3 | 9.0 |
| 14 | 15.3 | 14.7 |  |  |  | 13.1 | 14.7 | 1.1 | 14.7 |
| 15 | 0 rows | 0 rows | 14.0 | 14.1 | rewritten | 12.6 | 14.0 | 1.1 | 13.8 |
| 16 | 2.7 | 2.8 |  |  |  | 1.2 | 2.7 | 2.2 | 2.7 |
| 17 | 247.5 | 242.9 | 19.4 | 19.7 | rewritten | 11.5 | 19.4 | 1.7 | 18.5 |
| 18 | 102.0 | 117.7 | 14.2 | 14.2 | rewritten | 7.0 | 14.2 | 2.0 | 14.3 |
| 19 | 15.7 | 15.1 |  |  |  | 17.5 | 15.1 | 0.9 | 15.1 |
| 20 | 15.0 | 14.6 |  |  |  | 12.6 | 14.6 | 1.2 | 15.2 |
| 21 | timeout | timeout | 22.2 | 20.6 | rewritten | 16.7 | 20.6 | 1.2 | 20.9 |
| 22 | 5.9 | 3.8 |  |  |  | 2.7 | 3.8 | 1.4 | 3.5 |

- The 22 queries sum to 299.8 s against the reference's 237.1 s, 1.26 times. Q11 takes 7.5 s
  instead of 22.4 s, and no other query's best time moved by more than 1.9 s.
- With the FE's own plans alone the same 18 of 22 queries return the reference's rows.
- What is left above 1.5 times: Q2, Q16, Q18, Q11, Q17 and Q3.
- The comparison script paired rows on the cells whose text had no fraction. The `mysql` client
  prints a whole-number DOUBLE as `9870` where pymysql printed `9870.0`, which mispaired Q2's
  rows on the DOUBLE dataset. The script (in `~/starrocks-exchange-bench/tools`) now takes the
  measure columns from the expected answer. All 22 queries pass at SF100 with it (job 29149
  and, for Q2, job 29188).

### SF30000: a join's probe side waits for its build (2026-12-03)

At SF30000 on one GB200 node the join queries fell far behind d-sirius's one-node run
(`v2-sf30k-n1-nogds-gcn02`, 720.4 s for the 22 queries; it has its own query texts, with other
substitution values than its SF10000 run). The engine logs of both show why. d-sirius moved at
most 1,142 GiB from GPU to host in a query and wrote nothing to disk in any of its 44 runs. In
exchange mode the fragments of a query all start together, so the senders of a join's probe
side ran while the build side was still on its way, and the receivers held the probe rows on
the GPU, then on host, then on disk. In Q3 with the FE's plan the stage that produces the build
ended after 126 to 136 s, and only then did the final join run.

A receiving fragment now opens each exchange input for its senders, and a sending fragment
waits for that (`b2c503bdf`, `src/exchange/input_gate.*`; "Host-planned ranks" in
`docs/super-sirius/distributed-sirius.md`). The CN reads from the FE's plan which exchange a
join probes and which exchanges its builds read (`stage_plan::probe_inputs`): the probe input
opens once those have ended on the rank, every other input when the fragment starts.

One run of each query with engine logging, before (jobs 29348 and 29355) and after (job 29372),
on `presto-gb200-gcn-01`. GiB are summed over the 4 CNs.

| Query | Before (s) | GPU to host (GiB) | To disk (GiB) | After (s) | GPU to host (GiB) | To disk (GiB) | d-sirius (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| Q3, FE's plan | 193 | 1,602 | 1,469 | 48.7 | 76 | 0 | 36.7 |
| Q4, FE's plan | 39 | 2,120 | 46 | 31.5 | not read | not read | 15.8 |
| Q7, FE's plan | 508 | 4,024 | 1,195 | 413 | 4,561 | 3,163 | 46.9 |
| Q5, hinted | 154 | 653 | 124 | 140 | 683 | 79 | 42.1 |
| Q9, hinted | 209 | 2,566 | 1,087 | 80.6 | not read | not read | 62.5 |

- Q3 and hinted Q9 no longer wait on disk. Q3's `lineitem` scan now runs from 8 s to 46 s,
  after the `orders` join has ended.
- Q7 does not change: the FE joins `lineitem` with all 45 billion `orders` rows first, so the
  build itself does not fit. That is the FE's join order without statistics.
- Hinted Q5 does not change: about 36 billion probe rows still cross the exchange and are
  filtered at the receiver. d-sirius applies the build's Bloom filter before the exchange
  (`GPU_SCAN -> DYNAMIC_FILTER -> EXCHANGE_SINK`); here the engine wires it after the exchange
  source. Sending the filter to the senders is the open part of step 14's runtime filters.
- All 22 queries return DuckDB's rows at SF100 on the x86 host with the change.
- The full C++ suite passes on `b2c503bdf`, and the CN's 223 tests pass.

**The filter before the exchange was built and taken out again.** `dcb8a9c25` had an inner join
send its Bloom filters with the start signal, and a sender drop, from the rows it routes to a
rank, those that rank's filter rejects. It returned the right rows at SF100, and at SF30000 the
Blooms reached the senders (2.2 GB each for Q3's `lineitem`). One run of each query with it
(job 29401) shows no gain over the gate alone: Q3 46.1 s against 48.7 s, hinted Q5 149.7 s
against 140.4 s, hinted Q9 96.8 s against 80.6 s, Q7 484 s against 413 s. With the gate, Q3 is
bound by its `lineitem` scan, which runs from 8 s to 44 s with or without the filter. Hinted Q5
is bound by the stage that scans `lineitem` and probes the broadcast suppliers: on its own it
runs 100 to 138 s before the last row is sent, against 42.1 s for all of Q5 in d-sirius.

**Hinted Q5's slow stage (jobs 29416 and 29417).** Two things add up to its 100 to 138 s:

- The stage costs about 50 s by itself. Run alone (`lineitem` joined to the broadcast ASIA
  suppliers, 36.0 billion rows out, then a GROUP BY) it takes 52.5 s.
- The rest is GPU memory held by the two builds of that hinted form: the 1994 `orders` (1.7
  billion rows per CN) and all of `customer` (1.1 billion rows per CN). While the stage ran, the
  downgrade monitor of one CN asked about 6,000 times to free a median of 62 to 69 GiB and found
  nothing it could move, and the stage's exchange sink ran out of memory asking for 3.5 GB.

A form with the builds d-sirius's plan has (the ASIA customers, 225 million rows per CN, then
their 1994 orders, 341 million per CN) takes 71.4 s and 73.1 s in two runs and returns the same
rows (`~/starrocks-exchange-bench/tools-q5b-sf30k`). d-sirius is still faster because it
filters the `lineitem` scan with the Bloom of those orders, which keep 3% of all orders, and
joins the suppliers last. Here `lineitem` meets the suppliers first, and 36 billion rows go
through that join. With the reduced orders side broadcast instead of shuffled, Q5 takes 183 s
and writes 1,088 GiB to disk: the `lineitem` scan and its first join run before the second
join's build has arrived. The gate held a probe input that comes through an exchange, not a
scan in the join's own fragment.

**A scan that a join probes now waits too (`5b66fbed5`).** A fragment finds, in its own plan,
each scan that a hash join probes while an exchange input feeds the build side of that join or
of a join above it, and creates no task for the scan until those inputs have ended on the rank
(`exchange_edges::holds_probe_scans`, which the CN sets for every exchange-mode fragment).
At SF30000 (jobs 29443, 29444 and 29447):

| Query | Before the hold (s) | With the hold (s) | d-sirius (s) |
|---|---:|---:|---:|
| Q5, reduced orders side broadcast | 183 | 52.6, 53.8, 51.2 | 42.1 |
| Q5, reduced orders side shuffled | 71.4, 73.1 | 107.5, 73.2, 67.3 | 42.1 |
| Q9, hinted | 80.6, 96.8 | 95.5 | 62.5 |
| Q8, hinted | 68.7, 59.1 | 67.2 | 55.5 |
| Q17, rewritten | 55.8, 54.6 (before the gate) | 68.9 | 34.9 |
| Q18, rewritten | 44.4, 44.6 | 47.0 | 20.1 |
| Q3, FE's plan | 48.7 | 48.7 | 36.7 |
| Q4, FE's plan | 31.5 | 36.5 | 15.8 |

- The broadcast form of Q5 no longer writes to disk (74 GiB to host, none to disk, no task
  retried) and is the fastest form of Q5 here, 1.2 times d-sirius.
- The shuffled form's 107.5 s is one run of three, with 30 GiB written to disk in its last
  join; the other two runs are as before.
- Rewritten Q17 was not run with the gate alone. Its two `lineitem` scans now run one after the
  other, because the outer one is the probe side of a join whose build is the aggregate over
  the inner one: that is the likely cause of its 14 s, not checked.
- All 22 queries return DuckDB's rows at SF100 on the x86 host, the full C++ suite passes
  (in a first run the NIXL connect test timed out once, and it passes alone), and the CN's
  223 tests pass.

**The full run at SF30000 (job 29478, 2026-12-03).** The 22 queries, each twice, with the FE's
own plans, and the 9 hinted or rewritten forms, each twice, on `presto-gb200-gcn-01` with the
gate and the scan hold (`5b66fbed5`), against d-sirius's `v2-sf30k-n1-nogds-gcn02`. Q5's hinted
form is the one with d-sirius's builds and the reduced `orders` side broadcast. Times in
seconds; "Best" is the fastest passing run of either form, and every passing run returned the
expected rows.

| Query | FE's own plan, run 1 / run 2 | Hinted or rewritten, run 1 / run 2 | Best | d-sirius | Ratio |
|---|---|---|---:|---:|---:|
| 1 | 47.0 / 40.8 |  | 40.8 | 37.2 | 1.10 |
| 2 | out of memory / out of memory | 9.5 / 8.6 | 8.6 | 3.1 | 2.80 |
| 3 | 45.4 / 48.5 |  | 45.4 | 36.7 | 1.23 |
| 4 | 39.9 / 40.2 |  | 39.9 | 15.8 | 2.53 |
| 5 | 63.0 / 56.8 | 48.5 / 49.8 | 48.5 | 42.1 | 1.15 |
| 6 | 31.5 / 31.4 |  | 31.4 | 31.4 | 1.00 |
| 7 | 514.3 / 518.2 |  | 514.3 | 46.9 | 10.96 |
| 8 | 84.7 / 84.0 | 63.5 / 60.4 | 60.4 | 55.5 | 1.09 |
| 9 | timeout / timeout | 99.0 / 93.6 | 93.6 | 62.5 | 1.50 |
| 10 | 174.4 / 173.8 | 39.5 / 38.9 | 38.9 | 42.8 | 0.91 |
| 11 | 29.3 / 29.9 |  | 29.3 | 11.0 | 2.67 |
| 12 | 27.6 / 26.6 |  | 26.6 | 24.9 | 1.07 |
| 13 | 48.7 / 45.3 |  | 45.3 | 21.8 | 2.07 |
| 14 | 46.7 / 46.3 |  | 46.3 | 40.0 | 1.16 |
| 15 | 92.2 / wrong row count | 43.8 / 42.1 | 42.1 | 38.2 | 1.10 |
| 16 | 9.0 / 8.8 |  | 8.8 | 3.3 | 2.65 |
| 17 | timeout / timeout | 57.9 / 56.3 | 56.3 | 34.9 | 1.61 |
| 18 | timeout / timeout | 45.9 / 46.5 | 45.9 | 20.1 | 2.28 |
| 19 | 82.7 / 56.2 |  | 56.2 | 51.8 | 1.08 |
| 20 | 125.7 / 58.9 |  | 58.9 | 39.7 | 1.48 |
| 21 | timeout / timeout | timeout / timeout | none | 53.0 |  |
| 22 | 57.1 / 41.5 |  | 41.5 | 7.9 | 5.24 |

- 21 of the 22 queries have a passing run. Their best times sum to 1,378.9 s against 667.5 s
  for the same queries in d-sirius, 2.07 times; d-sirius's 22 queries sum to 720.4 s. Q7 alone
  is 514 s of that: without Q7 and Q21 the sum is 864.6 s against 620.6 s, 1.39 times.
- Q21 has no passing run: the FE's plan and the rewrite both reach the 600 s limit.
- With the FE's own plans, 16 of 22 queries pass in both runs. Q5 now takes 56.8 s and Q8
  84.0 s with the FE's plan, where they took 444 s and reached the limit before the gate.
- Q15 with the FE's plan returned the row in its first run and no row in its second, as at
  SF10000: its two aggregates over DOUBLE sums are compared for equality.
- Above twice d-sirius: Q7 (11.0), Q22 (5.2), Q2 (2.8), Q11 (2.7), Q16 (2.7), Q4 (2.5), Q18
  (2.3) and Q13 (2.1). None of these was analysed at this scale except Q7 (the FE's join
  order).

**Why Q21 reached the limit (job 29577, engine logging, 900 s limit).**

- **The FE's plan** did not finish in 900 s: 5,414 GiB written to disk and 3,380 task retries.
  Its first join is `lineitem` (113.8 billion late lines, the probe side in the FE's plan)
  with the SAUDI ARABIA suppliers (12 million, the build side). The engine builds on
  `lineitem` instead: its log refuses a Bloom for a build of 28.45 billion rows on one CN, a
  quarter of those lines, and the build side's PARTITION runs out of memory. JOIN_ORDER is
  off for a host's fragments, but DuckDB's build-side pass still runs. It costs a side as
  rows times row width, both exchange inputs are planned as one row, and the supplier side
  carries `s_name`, so the narrower `lineitem` side becomes the build
  (`build_probe_side_optimizer.cpp`; read from the code, not observed in a plan dump).
- **The first rewrite** finishes, in 656 s. It aggregates all of `lineitem` by order key: 45
  billion groups, 11 billion per CN, with five measures each. That wrote 3,809 GiB to disk,
  with 626 task retries.
- **A form that aggregates only the orders with a late SAUDI ARABIA line** takes 73.7 s and
  returns the expected rows, against 53.0 s in d-sirius
  (`~/starrocks-exchange-bench/tools-q21b-sf30k`; one run). With it all 22 queries have a
  passing form, and the sum of their best times is 1,452.6 s against 720.4 s, 2.02 times.

**Keeping the FE's build sides: tried and reverted (`2794bdb23`, reverted in `6637b2fee`; jobs
29583 and 29596, 2026-12-04).** With `2794bdb23` a host-planned context also turned off DuckDB's
`BUILD_SIDE_PROBE_SIDE` pass, next to `JOIN_ORDER`, so each join built on the side the FE
chose. It was reverted because of Q7 below, so the pass runs again and the "before" column is
the branch's state. FE's own plans at SF30000, seconds;
"before" is the full run above (job 29478, `5b66fbed5`), job 29583 ran each query once and job
29596 twice:

| Query | Before, run 1 / run 2 | Job 29583 | Job 29596, run 1 / run 2 |
|---|---|---|---|
| 3 | 45.4 / 48.5 | 158.5 | 46.6 / 45.0 |
| 4 | 39.9 / 40.2 | 22.4 | 19.1 / 20.1 |
| 5 | 63.0 / 56.8 | 54.5 |  |
| 7 | 514.3 / 518.2 | timeout | timeout / timeout |
| 8 | 84.7 / 84.0 | 83.7 |  |
| 10 | 174.4 / 173.8 | 80.1 | 74.3 / 101.0 |
| 13 | 48.7 / 45.3 | 43.0 | 43.6 / 42.1 |
| 20 | 125.7 / 58.9 | 56.4 |  |
| 22 | 57.1 / 41.5 | 13.0 | 14.5 / 13.7 |
| 2 | out of memory / out of memory | out of memory |  |
| 9, 17, 18, 21 | timeout / timeout | timeout |  |

- **Faster: Q4, Q10 and Q22.** Q4 takes half the time and is 1.2 times d-sirius (19.1 s against
  15.8 s). Q22 is 1.6 times d-sirius (13.0 s against 7.9 s) where it was 5.2 times. Q10 with
  the FE's plan takes 74 to 101 s where it took 174 s; its rewritten form (38.9 s) is still
  the faster one.
- **The same: Q3, Q5, Q8, Q13 and Q20.** Q3's 158.5 s in job 29583 ran right after Q18 reached
  the limit and did not repeat in job 29596.
- **Worse: Q7 reaches the 600 s limit in three runs of three**, where it took 413 to 518 s in
  five runs before. In both cases a Bloom filter is refused for one join's build because of its
  size. Before, that build had 11.25 billion rows per CN, 45 billion in all, which is every
  order. Now it has 13.67 billion per CN, 54.7 billion in all, which matches the `lineitem`
  rows shipped in 1995 and 1996 (the tables are read from the row counts, not from a plan
  dump). So the FE, without statistics, builds its `lineitem`-`orders` join on the larger and
  wider side, and DuckDB's pass happened to pick the other one. At the limit the runs had
  written 2,849 and 1,944 GiB to disk with 4,124 and 7,710 task retries (38 and 236 retries in
  the two earlier runs with engine logs), and the scan stage that the gate starts last
  ended at 350 to 573 s where it ended at 86 to 123 s. Neither choice has a row estimate
  behind it. Q7 has no hinted form, so with `2794bdb23` it had no passing run under the 600 s
  limit.
- **Q21 with the FE's plan still reaches the limit**, but its first join now builds on the
  suppliers (3.0 million build rows per CN) and its stage ends at 35 s. What is left is its
  anti and semi joins, which receive 113.8 and 180 billion `lineitem` rows through the
  exchange with no filter; 3,783 GiB went to disk (job 29583).
- **No full run was made on `2794bdb23`.** Composed from the two jobs: for the 20 queries
  other than Q7 and Q21, replacing the best times of Q4 (19.1 s) and Q22 (13.0 s) in the full
  run gives 815.3 s against d-sirius's 620.6 s, 1.31 times, where it was 1.39 times.
- On `2794bdb23` all 22 queries return DuckDB's rows at SF100 on the x86 host, the CN's 223
  tests pass and the full C++ suite passes.
- After the revert the code is that of `5a6039581`, which the full run above measured (the
  only difference between the two trees is this document). Nothing was run again.
- What the two results say together: inside a fragment neither the FE nor DuckDB has a row
  count for an exchange input, so either rule for the build side is right for some joins and
  wrong for others.
