# Fragments

A fragment is one runnable piece of a query: a bound plan, the input and output streams it
declares, and the code that builds, runs, and drains it. [Streaming
Sessions](streaming-sessions.md) covers the primitives underneath (`exec::batch_stream`,
`STREAMING_SOURCE` / `STREAMING_SINK`, `exec::stream_session`). This document covers how a plan
becomes a fragment, how declared streams get a schema before bind, and how `relay_from()` chains
fragments.

The **embedder** is the process that embeds Sirius through `sirius::ffi::Context` plus
`sirius::ffi::Fragment` (the Rust compute node, C++ tests).

| | `exec::streaming_fragment` | `sirius::ffi::Fragment` |
|---|---|---|
| **Files** | `src/exec/streaming_fragment.{hpp,cpp}` | `include/sirius/ffi.hpp`, `src/sirius_ffi.cpp` |
| **Caller** | C++ with a live `duckdb::ClientContext`: `sirius::ffi` and tests | Code that must not include DuckDB or cuDF headers, such as the Rust bindings |
| **Connection** | Borrows the caller's `ClientContext` | `Context` owns an embedded `duckdb::DuckDB` and `Connection` |
| **Transaction** | The caller supplies one for `build()` and `run()` | `build()` and `run()` each run in their own |
| **Query window** | `run()` opens and closes it | Same; `Fragment` forwards to `streaming_fragment` |

`sirius::ffi::Fragment` and `Context::execute_substrait` hold no plan of their own: both lower
Substrait and hand it to one `streaming_fragment`, which builds either terminal.

```mermaid
flowchart LR
  HP["Embedder<br/>sirius::ffi::Context + Fragment"]
  SF["streaming_fragment"]
  HP -->|always one| SF

  subgraph ResultPath["Result · zero outputs"]
    RC["RESULT_COLLECTOR"]
    AR["Arrow"]
    RC --> AR
  end

  subgraph Intermediate["Intermediate · local GPU pipeline"]
    SES["stream_session"]
    OP["SOURCE / SINK"]
    REPO["shared_data_repository"]
    SES --> OP --> REPO
  end

  SF -->|zero outputs| RC
  SF -->|declare_output| SES
```

## Quick path

```cpp
// exec::streaming_fragment: the caller owns the DuckDB transaction.
fragment_spec spec;
spec.plan_source = my_plan_source;     // ClientContext& -> bound_plan
spec.outputs     = {0};                // omit for a result fragment
streaming_fragment frag(client, std::move(spec));
frag.build();                          // plans; holds the slot only for create_plan
frag.run();                            // opens the query window, blocks, closes it
drain(frag, 0);                        // pull() until drained
```

```cpp
// Embedder: owns the connection.
auto ctx = make_context();
auto sender = make_fragment(*ctx);
sender->declare_output(0);
sender->build(substrait_plan_bytes);

auto receiver = make_fragment(*ctx);   // may be built before the sender runs
receiver->declare_input_column(0, "a", "BIGINT");
receiver->build(other_plan_bytes);     // reads view sirius_stream_0

sender->run();
receiver->relay_from(*sender, /*source_stream_id=*/0, /*input_stream_id=*/0, /*sender_id=*/0);
receiver->run();                       // every input must be closed; relay_from closed sender 0
```

## `stream_bind_catalog` and `sirius_stream_source`

**Files:** `src/exec/stream_bind_catalog.{hpp,cpp}`, `src/exec/stream_plan_bindings.{hpp,cpp}`

Input streams are not DuckDB tables, so the binder has nothing to look up.
`sirius_stream_source(id)` is a table function that stands in: bind resolves the declared names
and types, the body never runs, and the physical plan generator replaces the scan with a
`STREAMING_SOURCE`. Plans read it through a view, whose name `stream_view_name(id)` returns:

```sql
CREATE OR REPLACE VIEW main.sirius_stream_<id> AS SELECT * FROM sirius_stream_source(<id>)
```

Bind and physical planning both look up the schema in `stream_bind_catalog`, a per-connection
`duckdb::ClientContextState`:

```cpp
class stream_bind_catalog : public duckdb::ClientContextState {
 public:
  static constexpr const char* kStateKey = "sirius_stream_catalog";
  void declare(stream_id_t id, stream_input_binding binding);  // overwrites same-id entry
  void erase(stream_id_t id);                                   // no-op if absent
  const stream_input_binding& get(stream_id_t id) const;        // @throws if undeclared
  void set_built(stream_id_t id, op::sirius_physical_streaming_source* built);
};

duckdb::shared_ptr<stream_bind_catalog> catalog_for(duckdb::ClientContext& context);
```

```
streaming_fragment::build()      ── declare(id) ──►  catalog
stream_source_bind()             ◄── get(id) ──      catalog   (DuckDB bind)
create_streaming_source_plan()   ◄── get(id) ──      catalog   (builds STREAMING_SOURCE, set_built)
streaming_fragment::build()      ◄── get(id).built   → session add_source(id, *built)
streaming_fragment::build() exit ── erase(id) ──►    catalog   (success or failure)
```

`create_plan()` does not return the operator to the fragment layer; `set_built()` is how it reaches
the session.

- **A declaration lives only for its fragment's `build()`.** `build()` erases its ids on every
  exit, so fragments on one connection can reuse an id without seeing a stale schema.
- **A declared stream may be read by at most one plan leaf.** `set_built()` rejects a second bind.
  Otherwise the first leaf would never see a push or close, and its pipeline would wait forever.
  Give each reader its own stream id.
- **The catalog must exist before bind.** `SiriusContextExtensionCallback::OnConnectionOpened`
  installs it on transparent-path connections (and removes it on close);
  `sirius::ffi::Context::Impl::bring_up()` installs it for the embedder. Without it, `catalog_for()`
  throws.

## `exec::streaming_fragment`

```cpp
struct bound_plan {
  duckdb::unique_ptr<duckdb::LogicalOperator> plan;
  duckdb::shared_ptr<duckdb::PreparedStatementData> prepared;  // optional; result names/types
};

struct fragment_spec {
  logical_plan_source plan_source;                   // ClientContext& -> bound_plan, called once
  operator_source operators;                          // or: ClientContext& -> physical operators
  std::map<stream_id_t, stream_input_spec> inputs;    // schema + expected senders per input
  std::vector<stream_id_t> outputs;                   // outputs[i] = partition i; empty = result
  std::optional<op::partition_spec> partitioning;     // illegal when outputs.size() < 2
  std::optional<exchange_output> exchange_output;     // see "Exchange edges"
  std::optional<exchange_edges> edges;                // see "Exchange edges"
};
```

**Constructor.** Exactly one of `plan_source` and `operators` is required. Empty `outputs` is a `RESULT_COLLECTOR`. More than one
output requires `partitioning` (a gather to N outputs would leave N-1 empty). `partitioning` on
fewer than two outputs is rejected, so `declare_output_broadcast()` or `declare_output_hash_key()`
on 0 or 1 outputs fails at `build()` instead of silently routing every row to one destination.

**`build()`** declares the inputs on fresh repositories, runs `plan_source`, generates the
physical plan, and roots it in a `sirius_physical_streaming_sink` or
`sirius_physical_materialized_collector`. The root waits in `_plan_root` until `run()`.

With `operators` set, `build()` calls it instead: the caller returns the body as physical
operators, and nothing binds, optimizes or plans it. The body then runs the operators, in the
order, that the caller built. `exchange::make_fragment_source()` makes the leaf of an exchange
input; the inputs are already declared when `operators` runs.

- **No query window.** It holds the query-lifecycle slot (`SlotGuard`) only around
  `create_plan()`, which reads the pinned-table registry, and records that registry's epoch. The
  transparent path usually plans this way too, but re-plans inside the window when the epoch
  changed or a prepared statement executes again. Any number of fragments can be built before any runs.
- **A failed `build()` cannot be retried.** The session keeps partial registrations; create a new
  fragment.
- **Every declared input must be read by the plan.** An unread input throws; nothing would ever
  close it.
- **`prepared` types must match the plan's output types**, because the collector decodes GPU
  output with them.
- **Hash-key cast types.** cuDF `murmur3` hashes raw bytes, so an `INT32` and an `INT64` sender
  would split matching keys. When `partitioning.key_cast_types` is empty, `build()` fills one per
  key: `TINYINT`, `SMALLINT`, `INTEGER`, `HUGEINT` → `INT64` (a HUGEINT key's DECIMAL128 carrier
  hashes as its INT64 wrap, which matches a BIGINT key); `BIGINT`, `BOOLEAN`, `VARCHAR` → `EMPTY`
  (as-is);
  `DECIMAL` → `FLOAT64`; any other type throws. An out-of-range key column throws first.

**`start()`, `wait()` and `run()`**

- `start()` requires every input closed; otherwise it throws and the fragment stays startable.
  Waiting inside the window would block every other query on the engine. It then starts the run
  on a thread of its own and returns: it waits neither for admission nor for rows.
- The run opens a `StandaloneQueryScope`, rejects the plan if a table was pinned or unpinned
  since `build()`, builds the `sirius_engine` on the window's query id, executes, and calls
  `finish()`. A fragment without `fragment_spec::group` takes a query admission permit of its
  own for the window, so another fragment's run waits for the slot. A fragment with a group
  runs under the group's permit (see [Query groups](#query-groups)). A second `start()` of the
  same fragment throws.
- `wait()` blocks until the run is over and reports how it ended: `completed`, or `cancelled`
  when the host ended the query normally. It throws the run's error, or the cause that stopped
  the run. It returns no rows: a result fragment's are read with `take_result()`.
- When the run fails it poisons every output, then closes the window; otherwise a peer in
  `wait()` on an output would block forever (the S2/S3 hazard in
  [Streaming Sessions](streaming-sessions.md#execbatch_stream)). A result whose `QueryResult`
  carries an error also fails the run. A failed run is final, and `pull()` rethrows its cause.
- After the run the engine owns the plan and the fragment owns the engine, so outputs stay
  pullable; query-window cleanup does not destroy them.
- `run()` is `start()` then `wait()`. It throws where `wait()` reports `cancelled`.

Do not open a `StandaloneQueryScope` around `build()` or `run()`: on the same thread both fail
with "nested execution window"; on another thread they wait for the slot.

**`relay_from(source, source_stream, input_stream, sender)`** moves every batch parked on
`source`'s output into this fragment's input, then closes `sender`. Before anything moves it
checks: both fragments built, the source has run successfully, this fragment has not run, a shared
`ClientContext`, the source is not a result fragment, the input is declared, the sender is in the
input's expected set (when one is declared), and column count and types match
`source.sink_types()`. The source must have run because "nothing parked" on an open stream looks
the same as "ended"; relaying early would close the input after zero batches. One failure comes
after a batch moves: if the input already ended, the first push is refused and that batch is lost.
`pull`, `close_input`, and `drained` wrap the session, which is not public.

**Member declaration order is the lifetime contract** (C++ destroys in reverse; reordering is a
use-after-free): repositories, then `_result_plan` (a `RESULT_COLLECTOR` references it), then
`_plan_root` and the engine (one owns the plan, whose operators the session points at), then
`_session`, which is destroyed first.

## Exchange edges

**Files:** `src/exchange/fragment_edges.{hpp,cpp}`

For a [host-planned fragment](distributed-sirius.md#host-planned-fragments), an input or the output
can go through the exchange instead of a stream of this process. The spec carries the data, and
`fragment_edges` lowers it to the exchange operators:

```cpp
struct exchange_input  { std::uint32_t exchange_id; std::size_t sender_count; };   // stream_input_spec::exchange
struct exchange_output { std::uint32_t exchange_id; op::exchange_spec routing; };  // fragment_spec::exchange_output
struct exchange_edges  {                                                           // fragment_spec::edges
  std::shared_ptr<exchange::exchange_service> service;
  std::uint64_t query;
};
```

| Declared | Lowered to | By |
|---|---|---|
| An input with `exchange` | An unordered `EXCHANGE_SOURCE` with a sender count, in place of the `STREAMING_SOURCE` | `make_fragment_source()`, from `create_streaming_source_plan()` |
| `exchange_output` | An `EXCHANGE_SINK` at the plan's root, in place of the `STREAMING_SINK` | `make_fragment_sink()`, from `build()` |

- **Stream ids.** `query` is the host's number for the query, from 1 to 2^44 - 1: the same for
  every fragment of the query on every worker. Exchange `n` is stream `make_stream_id(query, n)`,
  so the two ends of an edge name the same stream.
- **Spec errors.** An exchange input or output needs `edges`. An exchange output excludes
  `outputs` and `partitioning`.
- **An exchange input takes no push, close or relay.** Its source attaches to the stream in
  `build()`: what the senders sent before is replayed into it, and what arrives later queues on
  it. `start()` does not need it closed. The run waits until `sender_count` workers have ended the
  stream, and holds the query window while it waits. A sender on the same worker runs meanwhile
  on another connection: under the same permit when both are members of one
  [query group](#query-groups), and otherwise only if the admission limit leaves it a permit of
  its own. The source has no port, so what queues on it stays outside any repository and cannot
  spill (#2376).
- **A failed `build()` loses the input.** The source detaches when its plan is destroyed, and the
  exchange drops what arrives for a detached stream. Abort the query; do not build the fragment
  again.
- **Hash key casts.** A hash routing without `key_cast_types` gets the casts described above for
  the streaming sink, and `normalize_key_casts`, so two exchanges that feed one join route an
  `INTEGER` key and a `BIGINT` key alike.
- **Engine.** A pipeline head that is an `EXCHANGE_SOURCE` without a child is scheduled when the
  query starts, as a `STREAMING_SOURCE` is. A pipeline whose sink is an `EXCHANGE_SINK` without a
  parent is query-terminal: the run ends once the sink has ended its stream to every target.
  Neither occurs in a plan that `distribute_plan()` rewrote, where every `EXCHANGE_SINK` is the
  child of its `EXCHANGE_SOURCE`.

**A fragment's end does not end the query.** A worker can run several fragments of one query,
one after another. A fragment's window is therefore not tied to the query, and a fragment's end
does not retire it: `exchange_service::forget()` would drop the rows that arrive for the query's
next fragment on this worker. The query ends on a worker when the
[query group](#query-groups) of its fragments there ends, or, for fragments without a group,
when their host says so.

- The run of a fragment with an exchange output waits, up to a minute, until the exchange holds
  none of the batches the query sent. Then the window closes.
- A failed run aborts the query on every worker (`exchange_service::abort()`). A fragment that
  waits for this one then fails with the abort. A run that its group stopped at a normal end of
  the query fails the query's streams on this worker only (`exchange_service::stop()`): the
  other workers' fragments of a query that had what it needed are not failed.
- `exchange::end_query(service, query)` waits for sent batches the same way, then forgets the
  query, also after an abort: `forget()` drops the abort too. A query group calls it when it
  ends, for the exchange and the query that its members' edges name, and nothing else in the
  engine does. For fragments without a group, the host calls it on each worker once the query's
  fragments there have returned.

## Query groups

**Files:** `src/exec/query_group.{hpp,cpp}`, `src/exec/query_admission.hpp`

A host with its own scheduler sends a worker the fragments of one query one at a time, in any
order. A query group is those fragments in one engine. `fragment_spec::group` names it: an id of
the host's, which need not be the query number of the exchange edges, and `query_group_options`,
which every member states alike: how many members the group expects and a timeout. A
[lowered instance plan](#instance-plans) takes it from `instance_bindings::group`. Each member
runs on a connection of its own, since a connection has one execution window at a time.

| Event | What the group does |
|---|---|
| First `start()` | Makes the group and queues it for one `access::query` permit. |
| Later `start()` | Joins. Refused on other options, beyond the expected count, or when the id has ended. A member that joins an admitted group runs at once. |
| A member runs | In a `StandaloneQueryScope` of its own, opened with a member permit (`query_admission::member_permit()`): a ticket of its own, which is the window's id, and no slot. `admission_counts().active_queries` counts the group once. |
| A member fails | The first failure is the group's cause. Every other member is stopped: one that waits for the permit wakes, one that runs gets its stop request. Each `wait()` throws that cause. |
| `query_group_registry::cancel()` | Stops the group with the host's reason, as a failure or as a normal end. After a normal end a stopped member is `cancelled`, not failed. A cancel that finds no group records the id as ended, and how. |
| Timeout | A watcher thread of the registry stops the group with a deadline error. |
| Last member retires | Once the group is sealed (every expected member joined) or stopped, it ends: it ends the exchange queries its members named, releases the permit, and remembers the id as ended. |

- **One permit.** A receiver that starts before its sender waits for rows under the group's
  permit, and the sender joins and runs. Outside a group each fragment takes a permit of its
  own, and a limit below the number of fragments a query has on the worker leaves a sender
  waiting for admission behind its receiver.
- **The group holds its permit until it is sealed.** Members that do not overlap, a sender that
  finished before its receiver arrived for example, are still one admission. The timeout bounds
  a group whose expected members never all arrive; without one, such a group keeps its permit
  until the host cancels it.
- **The group ends the query on the exchange.** A member with exchange edges names their
  service and query number to the group (`query_group_member::uses_exchange()`). When the group
  ends it calls `exchange::end_query()` once for each such pair, before it releases its permit,
  whether it completed or was stopped.
- **What the group knows of a member.** A window permit, a stop request, an outcome and the
  exchange queries it named (`query_group_member`). It names no fragment and no connection, so
  another kind of member can join the same group.
- **Stopping a run.** A fragment's stop request interrupts its connection and fails the query of
  its exchange edges: on every worker for a member's failure, a cancel as a failure or the
  deadline, and on this worker only for a cancel at a normal end. The engine polls the interrupt
  while it creates and awaits the query; a member that waits for rows ends when its streams
  fail.
- **A member that arrives after the end.** `start()` of a fragment whose group has ended, or
  was cancelled before its first member, throws. Where the end was a normal one the fragment
  is `cancelled` and fails its query's streams on this worker only; otherwise it has failed, and
  aborts the query on every worker.

## Instance plans

**Files:** `src/plan/lower_instance_plan.{hpp,cpp}`

An instance plan of the public plan API (`sirius_plan_create_instance()`,
`sirius::Plan::create_instance()`) is one stage of a host-planned query as one worker runs it.
The host states no name for a stage. Its name is derived from its terminal: `S<k>` for the sink
of exchange `k` and `S:<name>` for an output.
`plan::lower_instance_plan(plan, bindings)` turns it into a `fragment_spec`:

| Plan node | Lowered to |
|---|---|
| Exchange source | An input with `exchange`: stream id and exchange id are the node's id, the sender count is its sender set's size |
| Exchange sink | `exchange_output`: a hash on its keys to the ranks of its target set, a broadcast to all of them, or a gather to the rank of its one target |
| Output | A result fragment |
| Split scan | `GPU_SCAN` of the splits' files, the schema's columns by name, and each file's byte ranges. With runtime filters, under a `DYNAMIC_FILTER` endpoint that shares its filter channel. A predicate (`sirius_plan_scan_predicate()`) is the scan's `table_filters`, one `ExpressionFilter` per column as DuckDB's optimizer gives a planned scan, so the scan prunes row groups by their statistics and drops the other rows after the decode, under no `FILTER` |
| Partial aggregate | `HASH_GROUP_BY`, whose output is the states; with a stated HAVING (`sirius_plan_aggregate_having()`), one that has the `complete_group_having` of `distribute_plan()` for a key whose row groups the footers of its scan show whole |
| Final aggregate | `PARTITION` on the keys under `MERGE_GROUP_BY` of the states |
| Aggregate with keys and no measure | The same operators with no aggregate, which give the distinct keys, as the planner lowers a `DISTINCT` |
| Partial or final aggregate without keys | `UNGROUPED_AGGREGATE`, or `MERGE_AGGREGATE` |
| One-phase aggregate | `HASH_GROUP_BY` under `PARTITION` on the keys under `MERGE_GROUP_BY`, as the planner wraps a `GROUP BY`; without keys, `UNGROUPED_AGGREGATE` under `MERGE_AGGREGATE` |
| Filter | `FILTER` over the predicate as a `sirius::ast::node` |
| Project | `PROJECTION` over its expressions as `sirius::ast::node`s |
| Hash join | `HASH_JOIN` with the first input as probe (`children[0]`) and the second as build (`children[1]`), and the planner's `PARTITION` and `CONCAT` under each side (`planner::make_partitioned_join()`). An inner join is `JoinType::INNER`; a left semi join is `JoinType::SEMI`, whose output is the probe's columns; a left outer join is `JoinType::LEFT`, whose build columns are NULL for a probe row without a match; a right semi join is `JoinType::RIGHT_SEMI`, whose output is the build's columns, and it keeps its build rows and streams its probe rows through them (`set_kept_build_streaming(true)`, set before the wrapping) whatever the sizes of the two; a right anti join is `JoinType::RIGHT_ANTI`, whose output is the build's columns, and it keeps its build rows and streams its probe rows the same way; a right outer join is `JoinType::RIGHT`, whose probe columns are NULL for a build row without a match, and which streams its probe rows through a build that fits (`operator_params.stream_right_joins`) and else has the probe rows of a partition whole and streams its build rows; a join that counts (`sirius_plan_hash_join_count()`) is that `JoinType::RIGHT` join counting the matches of each build key (`enable_build_counts()`, as the planner folds a count by the build key into the join), whose output is the build key and the count; a null-aware left anti join is `JoinType::MARK` with no delimiter types, whose output is the probe's columns and a Boolean mark (true for a probe row with a match, false for one without, NULL for one without whose key or any build key is NULL), under a `FILTER` that keeps the rows whose mark is false and a `PROJECTION` that drops the mark, as DuckDB states a `NOT IN`. The join knows of the NULL build keys it reads, so each worker of the stage reads the whole build input, as a broadcast gives it. The runtime filters it builds are its `dynamic_filter_publish_plan`; a left outer, a right semi, a right anti, a null-aware left anti and a right outer join have none, as the plan API refuses them, and a join that counts states none |
| Nested-loop join | `NESTED_LOOP_JOIN` of type `INNER` without conditions, the planner's cross product (`make_cross_product_join()`), whose tasks aim for `cross_join_task_bytes` of output, with the first input as probe (`children[0]`) and the second as build (`children[1]`) and the planner's `PARTITION` and `CONCAT` under each side (`planner::make_partitioned_join()`). The node states no condition: one on its pairs is a filter node above it, so a `FILTER` over the join's output, as the planner lowers an inner join on any condition. It builds no runtime filter |
| Sort | `ORDER_BY` under `SORT_KEY_SAMPLE`, `SORT_SAMPLE`, `SORT_PARTITION` and `MERGE_SORT`, as the planner wraps a sort (`planner::make_total_sort()`) |
| Top-N | `TOP_N`, which keeps the first rows of each batch, under `MERGE_TOP_N`, which keeps the first of them all, as the planner wraps a top-N |

`instance_bindings` supplies what a plan leaves open: the rank of each worker of a worker set,
this rank's `exchange_service`, and the host's query number. A rank is the exchange's number for
a process (`exchange::worker_t`, which the exchange calls a worker); this section says rank to
keep it apart from the workers of a worker set.

- **Each node becomes the operator it names.** The spec carries an operator source, so the
  fragment runs no DuckDB binder or optimizer and no plan generator: a stage keeps the operators,
  the aggregate phase and the order its host stated. A scan stage of TPC-H query 1 runs
  `GPU_SCAN -> FILTER -> PROJECTION -> HASH_GROUP_BY -> EXCHANGE_SINK`; its final stage runs
  `EXCHANGE_SOURCE -> PARTITION -> MERGE_GROUP_BY -> EXCHANGE_SINK`.
- **The two aggregate halves are the planner's.** `HASH_GROUP_BY` is the local half the planner
  puts under a `PARTITION`, and `MERGE_GROUP_BY` the half above it; the SQL distributed path
  puts its exchange between the same two. A one-phase aggregate (`SIRIUS_AGGREGATE_SINGLE`) is
  both halves in one stage, built by hand as the planner's `wrap_hash_group_by()` builds them.
  The host states it where every row of a group is on one worker: TPC-H query 3 sums the revenue
  by order above a join whose two inputs are hashed on the order key.
- **A scan states its own contract.** A planned scan validates its splits against the contract
  DuckDB's bind gave it. This one allocates a contract from the plan's schema, with no bound
  read view, and reads its columns by name.
- **A join keeps its sides.** The plan says which input builds the hash table, and the lowering
  swaps nothing: no optimizer picks a build side or a join order. The join is made by
  `planner::make_hash_join()`, so it takes the planner's settings from the operator parameters.
- **A runtime filter is a dynamic filter the host placed.** A split scan names the filters it
  applies (`sirius_runtime_filter`: an id, a column and a wait) and a hash join the filters it
  builds (an id and a key position, in its `sirius_join_options`). The lowering wires them with
  the planner's machinery and none of its decisions: the scan gets one `sirius_dynamic_filter_set` channel, a consumer on it and a
  `DYNAMIC_FILTER` endpoint above it, as `assemble_gpu_scan_leaf()` builds a filtered scan, and
  the join gets a `dynamic_filter_publish_plan` with one admitted key per key position a filter
  is built from and one scan-route target per channel, bound to the scan's column. The key's
  domain is left unknown, so no coverage gate drops a filter the host planned. The join
  publishes when its build input arrives whole (one partition, or a broadcast build), also from
  an `EXCHANGE_SOURCE`; otherwise it counts `publications_skipped_build_not_whole` and the scan
  passes every row. For its filters that state `SIRIUS_FILTER_WAIT_BUILD` the scan is a
  `plan::waiting_scan` (`src/plan/waiting_scan.hpp`), a `GPU_SCAN` that makes no task before the
  build input of every join that builds one of those filters is finalized. A listener on that
  build input closes the join's publication and asks the task creator for the scan again. A
  scan whose filters all state `SIRIUS_FILTER_WAIT_NEVER` gets the endpoint and no wait: it
  starts at once, as an engine scan does, and a late filter misses the rows decoded before it.
  An id names one filter of one instance plan: each input of a join is
  lowered on its own, the join takes the scans under its probe input that name its ids, and
  two stages of one worker (`lower_worker_plans()`) can use the same id. With
  `SIRIUS_RUNTIME_FILTER_QUERY` at both ends the id names one filter of the query, and the join
  also takes the scans of the worker's stages whose sinks are under the exchange sources of its
  probe input; such a filter does not cross an exchange that no stage of the worker reads. A
  join that states a merge (the `merge` of its `sirius_join_options`) gets the merge
  `distribute_plan()` gives a join behind hash exchanges (`planner::install_filter_merge()` with an
  `op::bloom_all_gather_merge`): Blooms of one size, for the stated build rows within
  `planner::merged_bloom_keys()`, merged on the streams of the exchange numbers the host states.
  A scan that waits then waits for every worker's build input, since the task that delivers this
  worker's build publishes, and so merges, before the build input is finalized. The build input is
  lowered before the probe input, the order in which the exchange sources of a worker's chains
  take the stages that go under them. Only
  filters inside one stage are stated; the plan API has no filter that crosses an exchange.
- **An average's state is two columns.** A partial `avg` gives its sum and its count, the layout
  `HASH_GROUP_BY` emits for it, and the final phase reads them in that order. Every other
  measure's state is one column: a `min` or a `max` lowers to the engine's aggregate of that
  name in both halves, and the merge half takes the `min` of the partial `min`s. A count of a
  column's values lowers to `count` in both halves, and the merge half adds the partial counts
  up, as it does those of a count of rows.
- **Expressions are the engine's own tree.** A plan expression becomes a `sirius::ast::node`
  (reference, constant, comparison, conjunction, arithmetic call, `CASE`, `LIKE` call,
  `IS NOT NULL`, `IS NULL`, `NOT`, `year` call, `cast`, `substring` call) with the type the plan
  states; no DuckDB
  expression is bound. A NOT LIKE is a `NOT` over the `LIKE` call. A
  `LIKE` keeps the pattern the plan states: nothing rewrites `'PROMO%'` into a prefix test. An
  Int32 is `INTEGER`: the lowering adds no cast, so a scan states it for a Parquet INT32 column.
  A cast that the plan states, of an Int32 or an Int64 to a Float64, is a `sirius::ast::cast`
  to `DOUBLE`.
  A substring is a `substring` call over the String and two `BIGINT` constants, the start, which
  is 1 for the first character, and the length, as the evaluator reads them.
  The year of a date is a `BIGINT`, the type the call states and the evaluator casts cuDF's
  INT16 to. A NULL literal is a constant without a value, of the type the plan states.
- **One fragment per worker and query.** `plan::lower_worker_plans(plans, bindings)` takes every
  stage of a query that one worker runs. Where a stage reads an exchange that another of them
  sends on, the sender's `EXCHANGE_SINK` becomes the child of the reader's `EXCHANGE_SOURCE`, as
  `distribute_plan()` places a worker's own sink. The worker then runs its part of the query as
  one plan in one execution window: one admission and one arrival ticket per query, and no
  stage waits for a later one to be started. The fragment is a [query group](#query-groups) of
  one member, which `instance_bindings::group` names and stages with an exchange edge require:
  the group ends the query on the worker's exchange when the fragment's run is over.
  Stages of one worker can be two or more chains that do not feed one another, where a stage
  between them runs on other workers only. They are still one plan: with the stages given in
  dependency order, the last sink of an earlier chain goes under an exchange source of a later
  chain that only other workers send to. That source gets no row from it and keeps its pipeline
  open until the sink has finished, as the source of a worker that a gather does not target
  does. Without such a source the stages are refused when the fragment is built. A host that
  lowers stage by stage (`lower_instance_plan()`) still gets a window per stage. Without a group
  it must run the stages in dependency order and end the query itself. With one group in the
  bindings of every stage, and a connection per stage, it starts them in any order; the
  lowering refuses a group of two or more members that states no timeout.
- **One exchange, more than one reader.** An exchange has one stream and a stream one receiver,
  so the sources that share an exchange (`shared` set in the `sirius_exchange` of each) are all
  in one fragment: in one stage, or in stages of one worker that `lower_worker_plans()` takes together.
  The first read lowers the exchange's one `EXCHANGE_SOURCE`, with the worker's own sink under
  it, and every read becomes a `CTE_SCAN`. The source is the definition (`children[0]`) of a
  `CTE` at the top of the fragment's operators, whose `cte_scans` are those reads: the pipeline
  `EXCHANGE_SOURCE -> CTE` hands each batch to every reader's port, and a reader starts when
  that pipeline has finished. The exchange, the sink and the fragment are as for one reader,
  and the rows cross the exchange one time. A definition that reads another shared exchange
  has its `CTE` inside that one's. Every reader stage runs on every worker the exchange's sink
  sends to; the lowering sees one worker and does not check it. No runtime filter of the query
  crosses a shared exchange: the scan would drop the rows that one reader's join cannot match
  for the other readers too. A shared source takes no stage that no stage of the worker reads,
  which would hold every reader back, and such a stage under the definition is refused.
- **Refused by name:** a single-file scan, and a final aggregate whose input is not its keys
  followed by one state per measure (the merge halves read by position).
- **Invalid input:** a plan that is not an instance, a target set without a rank for each of its
  workers, and a sender set whose workers put two workers on one rank: an exchange source counts
  the ranks that ended its stream. When the fragment is built: a join that builds a runtime
  filter no scan under its probe input in the same stage applies, a scan that applies one no
  join of its stage builds, a filter built from a Boolean or Float64 key (the engine's
  membership filters take Int64, Int32, Date32 and String keys, `op::membership_key_supported()`),
  and a filter applied to a scan column whose type is not its key's.

## Embedder API: `sirius::ffi::Context` plus `Fragment`

**Files:** `include/sirius/ffi.hpp`, `src/sirius_ffi.cpp`

`Context` owns one engine (`duckdb::SiriusContext`), an embedded `duckdb::DuckDB` plus
`Connection`, and a `stream_bind_catalog`, shared by every `Fragment` from `make_fragment()`.
`Fragment` is a PIMPL around one `streaming_fragment` and keeps only its declarations; built, run,
and result state, the relay checks, and output poisoning all live in `streaming_fragment`. No
declared output means a result fragment, drained with `result_to_arrow()`.

```
build():  ┌─ in_transaction ──────────────────────────────────────────────────┐
          │ resolve_inputs()           type-name parsing needs a catalog lookup
          │ streaming_fragment ctor    validates outputs and partition mode
          │ streaming_fragment::build()
          │   declare inputs; plan source: create_stream_views(), lower_substrait()
          │   create_plan under the slot; erase the declared ids
          └───────────────────────────────────────────────────────────────────┘
run():    ┌─ in_transaction ─ streaming_fragment::run() ───────────────────────┐
          └───────────────────────────────────────────────────────────────────┘
```

- **One transaction each.** Type-name parsing, `CREATE VIEW`, lowering, and scans (which read
  DuckDB MVCC state) need one. `execute_substrait` wraps build, run, and `take_result()` in a single
  transaction. Views are created after `build()` declares the streams, so they bind against the
  real schemas.
- **Rollback on failure.** `in_transaction(serial, conn, body)` commits on success and otherwise
  rolls back and rethrows the original error, even if the rollback fails. Rolling back discards
  views a failed `build()` already created. The `streaming_fragment` is handed to `Fragment` only
  after the commit, so a failed FFI `build()` leaves the `Fragment` unbuilt and retryable.
- **One transaction at a time per `Context`.** Fragments share the connection, and a second
  `BEGIN` would fail and invalidate the open transaction. `in_transaction` holds the `Context`'s
  `conn_mutex`, so concurrent `build()`, `run()`, and `execute_substrait` calls wait for each other.

`run()` holds a query admission permit through execution and retirement. `build()` does not
retain one. The FFI Context still serializes its connection; concurrent SQL admission does not
establish a concurrent streaming producer/consumer contract.

## Tests

| File | Catch2 tags | Covers |
|---|---|---|
| `test/cpp/exec/test_stream_bind_catalog.cpp` | `[stream_bind_catalog]` | Catalog verbs |
| `test/cpp/exec/test_streaming_fragment.cpp` | `[integration][streaming_fragment]`, `[integration][streaming_fragment_control]` | Spec errors; relay preconditions (FRAG-7); failed runs and single-use calls (FRAG-8); hash partitioning (FRAG-9), with INTEGER and BIGINT senders (FRAG-9b); out-of-order builds and runs (FRAG-10); a window between `build()` and `run()` (FRAG-11); `run()` guards (FRAG-12); runs from two threads (FRAG-13) |
| `test/cpp/exchange/test_exchange_fragment_edges.cpp` | `[exchange][fragment_edges]` | Exchange edges between fragments on the workers of one process: hash, gather, a `DECIMAL` hash key to two targets, a join of two exchange inputs, three senders run one after another, a failed sender, `end_query()`, spec errors |
| `test/cpp/plan/test_lower_instance_plan.cpp` | `[plan][lower_plan]` | An instance plan's edges and refusals, with the one-column states of a `min`, a `max` and a count of a column; a lowered leaf stage is `HASH_GROUP_BY` over `GPU_SCAN` and sends the partial counts of its splits through its exchange; a left outer join lowers to a `HASH_JOIN` of type `LEFT` whose first input probes; a right semi join lowers to a `HASH_JOIN` of type `RIGHT_SEMI` that keeps its build rows (`kept_build_streaming()`) and whose output is the build's columns, and a right anti join to one of type `RIGHT_ANTI` that does the same; a right outer join lowers to a `HASH_JOIN` of type `RIGHT` whose first input probes, that does not keep its build rows and that may stream its probe rows (`right_may_stream()`); a join that counts lowers to a `HASH_JOIN` of type `RIGHT` that counts the matches of its build key (`build_counts()`) and whose output is the key and the count; a null-aware left anti join lowers to a `PROJECTION` of the probe's columns over a `FILTER` on the `NOT` of the mark over a `HASH_JOIN` of type `MARK` with no delimiter types; a nested-loop join lowers to a `NESTED_LOOP_JOIN` of type `INNER` without conditions, whose first input probes, over the planner's `CONCAT` and `PARTITION`, and a filter above it to a `FILTER` over the join; a scan with a runtime filter lowers under a `DYNAMIC_FILTER` and its join publishes, the runtime filters the lowering refuses, and two stages of one worker that use one filter id; and query groups of lowered fragments, each on a connection of its own: a worker's fragment as a group of one that ends the query on its exchange, two stages under one permit with the reader started first, a fragment of a logical plan and one of operators in one group, a normal-end cancel of members that wait for their input, the deadline, and a member that joins after a normal end of its query |
| `test/cpp/plan/test_tpch_plans.cpp` | `[plan][tpch_plan]` | The three stages of query 1 on one worker as one fragment (`lower_worker_plans()`), two stages of a worker that do not feed each other as one fragment, and TPC-H queries 6, 1, 2, 3, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21 and 22, all 22 of them, stated with the plan API: one stage on one worker (all but queries 2, 3, 4, 5, 7, 8, 9, 10, 11, 13, 15, 16, 17, 18, 19, 20, 21 and 22), and stages on 4 workers (query 6: 4 scans with a partial sum, gathered to a final sum; query 1: 4 scans with partial aggregates, hashed on the keys to 4 final aggregates, gathered to a sort; query 2 in a hinted form: 4 scans of the parts of a size whose type is `LIKE '%BRASS'`, and one worker's nation and another's region, each broadcast to 4 joins that each scan supplier, are each broadcast to 4 workers that each scan partsupp, whose rows probe the parts and are cut to the region's suppliers by a left semi join, hashed on the part key and the cost; the same stages again, with scans of their own, have the partial `min` of the cost by part, hashed on the part key to 4 final ones under an `IS NOT NULL` filter, hashed on the part key and the least cost, a Float64, to 4 joins on the two keys, broadcast to 4 joins that each scan supplier and whose rows probe nation and region, each scanned and broadcast a third time, and keep their first 100 by four keys, gathered to a top-N; query 3: 4 scans each of lineitem, orders and customer, orders and customer hashed on the customer key to 4 joins, their rows and lineitem hashed on the order key to 4 joins with a one-phase sum by order, one of its keys an Int32, that keep their first 10, gathered to a top-N; query 4 in a hinted form: 4 scans of the quarter's order keys, broadcast to 4 left semi joins that each scan lineitem, with their distinct order keys as a partial aggregate without measures, hashed on the key to the final one, which is the build side of 4 left semi joins that the quarter's orders, scanned by 4 workers and hashed on the key, probe, with partial counts by priority, hashed on it to 4 final counts that sort, gathered to a sort; query 5 in a hinted form: one worker scans nation and region, each broadcast to 4 joins that each scan supplier, whose rows are broadcast to 4 joins that each scan lineitem; one worker scans region, gathered to one worker that joins nation to it, broadcast to 4 left semi joins that each scan customer, whose rows and the year's orders, scanned by 4 workers, are hashed on the customer key to 4 joins, broadcast to the lineitem joins, which probe them on two keys, the order key and the Int32 nation key, with partial sums by nation, hashed on its name to 4 final sums that sort, gathered to a sort; query 7 in a hinted form: one worker scans the two nations, broadcast to 4 joins that each scan supplier, broadcast to 4 joins that each scan the two years' lineitem and take the year of the ship date; the same worker scans the two nations again, broadcast to 4 joins that each scan customer, broadcast to 4 joins that each scan orders; the lines and the orders are hashed on the order key to 4 joins whose condition beyond the key, on the two nations' names, each side's under a name of its own, is a filter above the join, with partial sums by the two names and the year, hashed on the three to 4 final sums that sort, gathered to a sort; query 8 in a hinted form: one worker scans nation and one region, each broadcast to 4 joins that each scan customer, hashed on the customer key; one worker scans nation again, broadcast to 4 joins that each scan supplier, and their rows and the parts, scanned by 4 workers, are each broadcast to 4 joins that each scan lineitem, whose rows and the two years' orders, scanned by 4 workers, are hashed on the order key to 4 joins, hashed on the customer key to 4 joins with the customers, with two partial sums, one of them over a `CASE`, by the year of the order date, an Int64, hashed on the year to 4 final sums that divide and sort, gathered to a sort; query 9 in a hinted form: 4 scans of the keys of the parts whose name is `LIKE '%green%'`, broadcast to 4 joins that each scan lineitem, hashed on the supplier key and the part key; 4 scans of the same part keys and 4 of supplier, each broadcast to 4 workers that each scan partsupp, cut to the color's parts by a left semi join, and whose rows probe the suppliers, hashed on the same two keys to 4 joins on the two keys, whose rows and the orders, scanned by 4 workers, are hashed on the order key to 4 joins whose rows probe the nations, which one worker scans and broadcasts, with partial sums by the nation's name and the year of the order date, hashed on the String and the Int64 to 4 final sums that sort, the year descending, gathered to a sort; query 10 in a hinted form: 4 scans of orders, broadcast to 4 joins that each scan lineitem with partial sums by customer, hashed on the customer key to 4 final sums, broadcast to 4 joins that each scan customer and whose rows probe the nations, which one worker scans and broadcasts, on an Int32 key, with partial sums by the query's 7 keys, one of them a Float64, hashed on the keys to 4 final sums that keep their first 20, gathered to a top-N; query 11 with the benchmark's fraction in place of the recorded plan's: one worker scans the nation, broadcast to 4 joins that each scan supplier under a runtime filter, broadcast to 4 joins that each scan partsupp under a runtime filter with partial sums of the stock's value, a cost times an Int32 quantity cast to a Float64, by part, hashed on the part key; the same stages again, with scans of their own, have the partial sum of all of the value, gathered to one worker's final sum, which it broadcasts, times the fraction, to the 4 workers of the final sums by part, where a nested-loop join pairs each sum with that one row under a filter that is the HAVING, and which sort, gathered to a sort; query 12: 4 scans of orders and 4 of lineitem, hashed on the order key to 4 joins with partial counts, hashed on the ship mode to 4 final counts, gathered to a sort; query 12 with the lineitem rows broadcast to 4 joins that each scan orders; query 13 in a hinted form: 4 scans of the customer keys, hashed on the key, and 4 scans of the orders whose comment is `NOT LIKE '%special%requests%'`, a `NOT` of a `LIKE`, with partial counts of the orders by customer, hashed on the customer key to 4 left outer joins that the customers probe and whose build side is the final counts, under a `CASE` on `IS NULL` that makes the NULL count of a customer without an order 0, a one-phase sum of it by customer and partial counts of the customers by that sum, hashed on it to 4 final counts that sort, gathered to a sort; query 14: 4 scans of lineitem and 4 of part, the part key filtered with `IS NOT NULL`, hashed on the part key to 4 joins with partial sums, one of them over a `CASE` on a `LIKE`, gathered to a final sum and a division; query 15 in a form that returns one supplier: 4 scans of lineitem with partial sums by supplier, hashed on the supplier key to 4 final sums that each keep their largest, gathered to one worker that keeps the largest of them under a filter, broadcast from it to 4 joins that each scan supplier and sort, gathered to a sort; query 16: 4 scans of the parts that are not of a brand, whose type is `NOT LIKE 'MEDIUM PLATED%'` and whose size, an Int32, is one of 8, and 4 of the keys of the suppliers whose comment is `LIKE '%Customer%Complaints%'`, each broadcast to 4 workers that each scan partsupp under a runtime filter, whose rows probe the parts and are cut to the suppliers that are `NOT IN` the complaints by a null-aware left anti join, with their distinct supplier, brand, type and size as a partial aggregate without measures, hashed on the brand, the type and the size to 4 workers that have the final distinct keys under a one-phase count of the suppliers by the three and sort, gathered to a sort; query 17 in a hinted form: 4 scans of the keys of a brand's parts in one container, broadcast to 4 joins that each scan lineitem, hashed on the part key; 4 scans of the same part keys, filtered with `IS NOT NULL`, broadcast to 4 left semi joins that each scan lineitem again with partial averages of the quantity by part, hashed on the part key to 4 joins whose build side is the final averages and whose condition beyond the part key, the quantity under a fifth of the average, is a filter above the join, under partial sums, gathered to a final sum and a division; query 18 with the quantity above which an order counts lowered to 250: 4 scans of lineitem with partial sums by order, hashed on the order key to 4 final sums under a filter, broadcast to 4 joins that each scan orders, broadcast to 4 joins that each scan customer and keep the first 100 of their partial sums, hashed on the keys to 4 final sums that keep their first 100, gathered to a top-N; query 19: 4 scans of lineitem and 4 of part, its size an Int32 compared with Int32 literals, hashed on the part key to 4 joins whose condition beyond the part key is a filter above the join, under partial sums, gathered to a final sum; query 20: 4 scans of partsupp, its quantity an Int32, and 4 of the keys of the parts whose name is `LIKE 'antique%'`, each hashed on the part key, and 4 scans of a year's lines of lineitem with partial sums of the quantity by part and supplier, hashed on the two keys to 4 final sums, hashed on the part key to 4 workers that cut partsupp to the parts by a left semi join, whose rows probe the sums on the two keys and whose condition beyond them, the quantity cast to a Float64 above half of the sum, is a filter above the join; their supplier keys are hashed on the key, as are the rows of 4 joins that each scan supplier under a runtime filter and whose rows probe the nation, which one worker scans and broadcasts, to 4 right semi joins that the supplier keys probe and whose build side is the suppliers, which sort, gathered to a sort; query 21 in a hinted form: one worker scans the nation, broadcast to 4 joins that each scan supplier, broadcast to 4 left semi joins that each scan the late lines of lineitem, whose order keys and those of the F orders, scanned by 4 workers, are hashed on the order key to 4 left semi joins, broadcast to 4 left semi joins that each scan lineitem again with the partial `min` and `max` of the supplier by order and the `min`, the `max` and the count of a `CASE` that is the supplier of a late line and else a NULL, hashed on the order key to 4 final ones under the HAVING filter, which probe the nation's suppliers with their names, scanned and broadcast a second time, broadcast to 4 joins that each scan the F orders with partial sums of the counts by supplier name, hashed on the name to 4 final sums that keep their first 100, gathered to a top-N; and query 22 with the country codes of the recorded plan: 4 scans of the customer keys of orders, hashed on the key; 4 scans of the customers whose country code, the `substring` of the first two characters of the phone number, is one of 7, with the partial average, without keys, of their positive balances, gathered to one worker's final average, which it broadcasts to 4 workers that each scan the codes' customers again, where a nested-loop join pairs each with that one row under a filter that keeps the balances above the average, hashed on the customer key to 4 right anti joins that the orders probe and whose build side is the customers, with the partial count and sum of the balance of the customers without an order by country code, hashed on the code to 4 final ones that sort, gathered to a sort); the rows equal DuckDB's, the join of query 12 probes with orders and builds from lineitem as its plan says, a lowered leaf of query 6 is `UNGROUPED_AGGREGATE` over `PROJECTION`, `FILTER` and `GPU_SCAN`, the filter of query 19 lowers to a `FILTER` directly above its `HASH_JOIN`, the left semi joins of query 4 lower to `HASH_JOIN`s of type `SEMI` and its distinct keys to `MERGE_GROUP_BY` over `PARTITION` and `HASH_GROUP_BY`, an aggregate with keys and no measure returns DuckDB's `SELECT DISTINCT` rows in one phase and in two, a lowered top-N is `MERGE_TOP_N` over `TOP_N`, and a lowered one-phase aggregate is `MERGE_GROUP_BY` over `PARTITION` and `HASH_GROUP_BY`, or `MERGE_AGGREGATE` over `UNGROUPED_AGGREGATE`, with the rows of queries 1 and 6; a min and a max of a Float64 and of an Int64 column, by a key in two phases and in one, and without keys; a count of a `CASE` whose other choice is a NULL, next to a count of rows, the same three ways; a left outer join of the first customers with their orders, whose rows without a match have NULL order columns, on one worker that builds from a scan and on 4 workers whose joins read both inputs from hash exchanges; a right semi join of the orders with the first customers, which returns each customer that has an order one time though several orders match it, the same two ways; a right anti join of the orders with the first customers, which returns each customer that has no order and none that has one or several, the same two ways, and on the 4 workers with the orders of one customer only, where three of the joins read no order and return every customer they read; a right outer join of the orders with the first customers, which returns each customer with each of its orders, the customers without an order with NULL order columns, also those whose key a `CASE` makes NULL, and no order whose customer a `CASE` makes NULL, the same two ways, and with the orders of one customer only; a null-aware left anti join of the first customers with the orders, which returns DuckDB's `NOT IN` rows: the customers without an order where no key is NULL, none of the customers whose key a `CASE` makes NULL, no row where a `CASE` makes the customer of one order NULL, and every customer, also those of a NULL key, where no order is read, on one worker that builds from a scan and on 4 workers whose joins build from a broadcast exchange; a nested-loop join of the customers with the one row of the sum of all balances, an aggregate without keys, under a filter that keeps the balances above a part of the sum, on one worker and on 4 workers whose partial sums are gathered to one worker's final sum, which it broadcasts to 4 joins that each scan customer; a nested-loop join without a condition, which returns each of the first customers with each region, on one worker and on 4 workers whose joins build from a broadcast exchange and three of which have no probe row; an Int32 column compared with an Int32 literal, grouped by and sorted by; the year of a date, an Int64, grouped by and sorted by; a `substring` of a String in a filter, as projected columns and as group keys, also where the string ends before the length or before the start; a runtime filter of the keys of a few parts, built by a join and applied by the scan of lineitem under it, on one worker, where the join's publication is counted, and on 4 workers whose joins build from a broadcast exchange |
| `test/cpp/plan/test_stage_files.cpp` | `[.][recorded_stages_nixl]` | Run by hand: one worker per process and GPU over NIXL runs the stages of a recorded StarRocks query, read from stage files that `test/cpp/starrocks/stages_from_fragments.py` writes from the frontend's fragments, with the runtime filters that a join builds for a scan of its own fragment. Each process lowers its stages to one fragment; the process with the output writes `result.tsv` |
| `test/cpp/exec/test_query_group.cpp` | `[query_group]` | The group alone, over an admission monitor: one permit for all members, member permits that hold no slot, a member that joins an admitted group, the permit kept until the group is sealed, refused members, the first failure, a stop that wakes a waiting member, a normal end and what the registry remembers of it, a cancel before the first member, the deadline, groups admitted in turn |
| `test/cpp/exec/test_streaming_fragment_group.cpp` | `[integration][streaming_fragment][query_group]` | `start()` and `wait()` of a fragment; two fragments of a group queued once behind another query; a cancel, a normal end and the deadline of a group; a fragment refused by an ended group |
| `test/cpp/exec/test_sirius_ffi_embedder.cpp` | `[isolated_context][sirius_ffi]` | Public FFI with Substrait built in the test: leaf result, `relay_from` chain, builds before runs (one and two threads), `build()` and `run()` on different threads, drop after `build()`, a failed `build()`, a hash key on one output, concurrent `run()` and `execute_substrait` |
| `test/cpp/exec/test_sirius_ffi_fragment.cpp` | `[isolated_context][sirius_ffi]` | Rollback of a `build()` that fails while resolving input types |

`[isolated_context]` tests bring up their own `SiriusContext` and GPU pools; the listener in
`test/cpp/unittest.cpp` pauses the shared test environments around them.

## Not yet ported

`Fragment::run()` blocks until `sirius_engine::execute()` finishes, so fragments run
store-and-forward and every input must be closed first. `relay_from()` only moves batches parked
on a finished local source. Remote senders need `push_arrow`, `pull_arrow`, and `drained` on
`sirius::ffi::Fragment`, plus non-blocking execution, tracked in
[#1590](https://github.com/sirius-db/sirius/issues/1590).
