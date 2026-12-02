# StarRocks fragments as libsirius stages, in C++ on top of PR #2663

A faster second track. It answers one question: can the fragments a StarRocks frontend (FE)
sends be built as libsirius plans with the C++ plan construction of #2663 and run as stages over
the d-sirius exchange? It does so in C++ unit tests, with no Rust compute node (CN), no FE
process and no merge of `experimental/starrocks`.

Reference: [starrocks-libsirius-plan.md](starrocks-libsirius-plan.md) (gap report, first step
plan, and section D for what is built on `integration/starrocks-libsirius`). Line references
below are to that branch at `ed4de5613` unless a `pr-2663:` prefix says otherwise.

## Is it possible?

Yes, with one caveat about what "on top of #2663" gives.

- **What #2663 has.** `pr-2663` is `main` plus two commits: the C++ wrapper
  `include/sirius/plan/plan.hpp` (`Expression`, `PlanNode::scan_parquet`, filter,
  `Plan::from_root`) and `include/sirius/schema.hpp`. `main` under it already has the d-sirius
  exchange (`src/exchange/`), streaming fragments (`src/exec/streaming_fragment.{hpp,cpp}`), the
  byte-range scan state (`src/planner/substrait_scan_ranges.hpp`) and yyjson.
- **What it lacks.** The plan construction has two node kinds over Int64 and Boolean and no call
  that runs a plan (section B1 and B2 of the reference). So this track must add the missing plan
  nodes in C and C++, and a lowering from a built plan to something the engine runs. In the first
  plan those nodes were left to the authors of #2500 (decision 4). **This track does them here,
  for C and C++ only, with no Rust wrapper.** That is the one decision of the first plan it
  changes.
- **What carries over.** The engine work already done is `main`-based and ports. A probe
  cherry-pick onto `pr-2663` (no build): `061fd13c3` applies clean; `e4e9de764` conflicts in 4
  files, 5 hunks (3 of the files are the FFI and Rust bridge, which this track does not need);
  `ed4de5613`, tried alone, conflicts in 7 files, about 10 hunks, again mostly FFI, Rust bridge
  and docs.

Nothing here needs a change under `experimental/starrocks`. The 7 recorded fragments are copied
in as test data.

## How a fragment gets from the FE to a running stage

```text
recorded FE fragment (thrift .bin, 7 instances of the weather query)
   │  one-off script, Python thrift → JSON            (test data, checked in)
   ▼
fe_fragment (C++ struct read with yyjson)             test/cpp/starrocks/
   │  C++ translator, only the node kinds this query has
   ▼
sirius::Plan, instance form (#2663 wrapper + new nodes)   include/sirius/plan/plan.hpp
   │  describe()  → the lines of the target plan
   │  lowering    → exec::fragment_spec: a SQL body + exchange edges
   ▼
streaming_fragment over the d-sirius exchange         src/exec/, src/exchange/fragment_edges.*
   │  4 loopback ranks in one process (existing test fabric)
   ▼
result == DuckDB over the same Parquet files
```

Two shortcuts keep this fast, and both are stated limits, not hidden ones:

- **The stage body is lowered to SQL text**, planned by the existing planner through a
  `logical_plan_source` (`pr-2663:src/exec/streaming_fragment.hpp:67`; the test helper
  `sql_plan_source` is at `pr-2663:test/cpp/utils/pipeline_conversion_test_utils.hpp:123`). It
  proves that a built plan carries enough to run; it is not the final lowering.
- **The input is JSON, not thrift.** A C++ thrift reader would add libthrift and generated code
  for the whole StarRocks IDL. The JSON holds the same fields with the FE's names.

## Steps

Build only the test target: `pixi run cmake --build build/release --target sirius_unittest`.
Per step, run the tags named; run the whole suite once per commit batch with
`pixi run python3 scripts/run_unit_tests.py --build-dir build/release`.

| # | Step | Files | Verified by | Needs |
|---|---|---|---|---|
| 1 | New branch `integration/starrocks-cpp` from `pr-2663`. Cherry-pick the engine commits: `061fd13c3` (sink target list, source sender count), `e4e9de764` (host-planned ranks; drop its FFI and Rust hunks), `ed4de5613` (fragment exchange edges; drop its FFI and Rust hunks and the FFI test) | `src/op/sirius_physical_exchange_{sink,source}.*`, `src/sirius_config.hpp`, `src/planner/*`, `src/exec/streaming_fragment.*`, `src/exec/stream_bind_catalog.*`, `src/exchange/fragment_edges.*`, `src/pipeline/sirius_pipeline.*`, `src/planner/query.cpp`, their tests | `[exchange]`, `[streaming_fragment]`, `[fragment_edges]`, `[plan]` pass | none |
| 2 | Fixtures: the 7 weather fragments as JSON, and the script that made them. Copy `leaf-{0..3}.bin`, `merge-{0,1}.bin`, `gather.bin` and their README from `experimental/starrocks/crates/starrocks-plan-translator/tests/fixtures/weather-4cn/` on `integration/starrocks-libsirius`; write `thrift_to_json.py` (Python bindings from the StarRocks 4.1.3 IDL, as `debug_to_thrift.py` there does, then a JSON protocol with field names) | new `test/cpp/starrocks/fixtures/weather-4cn/{*.bin,*.json,README.md,thrift_to_json.py}` | the JSON of each file names its plan nodes, `destinations`, `per_exch_num_senders` and scan ranges; spot-check against the Debug dumps in `/tmp/aocsa-integ-tools/weather-cluster/dumps` | none |
| 3 | `fe_fragment`: a C++ reader for exactly the fields the query uses: plan nodes (type, id, `num_children`, aggregation keys, functions and phase flags, file scan, exchange), descriptor slots (name, type), the output sink (`dest_node_id`, partition type and expressions, or result sink), `destinations`, `per_exch_num_senders`, `sender_id`, `fragment_instance_id`, scan ranges (path, offset, length). An unknown node type is an error, not a skip | new `test/cpp/starrocks/fe_fragment.{hpp,cpp}`, `test/cpp/starrocks/test_fe_fragment.cpp`, `cmake/sirius-test-sources.cmake` | test: 7 files load; 4 leaves, 2 merges, 1 gather; exchange ids 2 and 4; sender counts 4 and 2; 31 scan ranges in total | 2 |
| 4 | Plan construction, part 1: a string type; a Parquet scan over a list of splits (path, offset, length) with a column projection | `include/sirius-c/schema.h`, `include/sirius-c/plan/plan.h`, `src/c_api/plan.cpp`, `src/c_api/plan_internal.hpp`, `include/sirius/schema.hpp`, `include/sirius/plan/plan.hpp`, `test/cpp/plan/` | `[plan]`: `describe()` prints `Scan FILES [RainToday]  shards=explicit_splits` | 1 |
| 5 | Plan construction, part 2: an aggregate with keys, measures (`count(*)`, `sum`) and a partial or final phase | same files as 4 | `[plan]`: `describe()` prints both `Aggregate` lines | 4 |
| 6 | Plan construction, part 3: worker sets (sized), exchange ids, `exchange_sink` (hash, gather) over a target set, `exchange_source` with a schema and a sender count, `output`, and the instance form (one plan that runs as worker k of a set). Names follow the design book (`WorkerSet`, `Exchange::hash`, `Exchange::gather`, `exchange_sink`, `exchange_source`, `Plan::create_instance`) | same files as 4 | `[plan]`: `describe()` of hand-built S1, S2 and S3 prints the stage lines of the reference's target plan | 5 |
| 7 | Translator in C++: one `fe_fragment` to one instance `sirius::Plan`. Sink mode as the CN's `sink_mode` (one destination is gather, HASH_PARTITIONED is hash); partial or final from the FE's aggregation flags; aggregate output columns named by position, keys first; a table from destination address to rank built from the 7 instances | new `test/cpp/starrocks/translate_fragment.{hpp,cpp}`, `test/cpp/starrocks/test_translate_fragment.cpp` | test: the 7 plans' `describe()` text, joined, equals the text `stage_plan.rs` prints for the same fixtures (it is in `tests/stage_plan.rs` on the first branch and in the README copied in step 2); breaking one fixture's sender count fails | 3, 6 |
| 8 | Lowering: one instance plan to an `exec::fragment_spec`. Body to SQL: scan to `read_parquet([...])` with its columns, partial aggregate to `count(*) ... GROUP BY`, final to `sum(cnt) ... GROUP BY` over the input view; `exchange_source` to an `exchange_input` (id, sender count); `exchange_sink` to an `exchange_output` (id, `exchange_spec` with `targets` or `target`); the scan's splits registered in `scan_byte_ranges_state` so a leaf reads only its ranges | new `src/plan/lower_instance_plan.{hpp,cpp}` (engine side, C++ only, no C ABI yet), `test/cpp/plan/test_lower_instance_plan.cpp` | test: S1 lowered and run alone over one small file returns the partial counts; a plan with a node the lowering does not know is refused with its name | 1, 6 |
| 9 | The proof: one Catch2 test that loads the 7 fixtures, translates, lowers, and runs them as 7 fragments on 4 loopback ranks in one engine: receivers built first, then the 4 leaves, the 2 merges, the gather. Query number from the FE query id (44 bits) | new `test/cpp/starrocks/test_weather_stages.cpp` | result equals DuckDB's `SELECT RainToday, count(*) ... GROUP BY RainToday` over `/tmp/aocsa-plans/big/part-*.parquet`; stream 2 reaches only the two merge ranks; the test is skipped with a message when the data is absent | 7, 8 |
| 10 | Optional: the same on 4 processes over NIXL, one GPU each: a small driver that takes a rank, the peer list and the fixture directory and runs that rank's fragments in dependency order | new `test/cpp/starrocks/stage_runner.cpp` (hidden test, as `[nixl_multiprocess]` in `test_exchange_nixl.cpp`), a launcher under `scripts/` | same result on 4 processes | 9 |

Steps 2 and 3 are independent of 4 to 6 and can run in parallel with them.

## What this track does not show

- An FE talking to a CN: RPCs, status reports, result fetch, cancel. Those are steps 10 to 13 of
  the reference and stay in the Rust CN.
- Several fragments of one context running at the same time (step 9 of the reference). Step 9
  here runs them in dependency order, so the exchange service holds early rows in memory; fine
  for this table, not for a large one.
- A real lowering. SQL text is a stand-in; the plan-to-operators path, and a `prepare` call on
  the C ABI, are later work.
- The Rust wrapper of the new plan nodes.

## Open points for whoever runs it

1. **Byte ranges.** The FE cut the 4 files into 31 byte-range splits and gave each leaf 7 or 8
   of them, mixed across files, so a leaf must not read whole files. Step 8 assumes a SQL-planned
   scan honours ranges put in `scan_byte_ranges_state`
   (`pr-2663:src/planner/substrait_scan_ranges.hpp:48`); today the Substrait path fills it. If
   that does not hold, the fallback is a second recording over files smaller than one split, so
   each split is a whole file. Check this first in step 8.
2. **JSON or thrift.** JSON adds no dependency and is the default here. If the C++ side must read
   the FE's bytes directly, replace steps 2 and 3 with generated thrift C++ and libthrift.
3. **Where the translator lives.** Under `test/cpp/starrocks/` for now, because nothing but the
   tests calls it. It moves to `src/` when a host links it.
4. **Upstream.** Steps 4 to 6 change files that #2663, #2662 and #2500's authors own. Keep them
   as separate commits per step so they can be offered as they are;
   [starrocks-plan-ir-proposal.md](starrocks-plan-ir-proposal.md) is the note for those authors
   and needs a line saying the C and C++ side now exists.

## Constraints carried over

Local commits only; nothing pushed or posted without the user's word. No `Co-Authored-By` or
"Generated with" lines. Distributed-only logic stays under `src/exchange/` or in new files. No
Slurm, no stray processes, `/tmp/aocsa-plans` read-only. `pixi` on this host: source
`/tmp/aocsa-integ-tools/env.sh` first.
