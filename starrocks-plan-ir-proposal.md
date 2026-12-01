# Proposal: the Plan IR pieces a StarRocks stage needs

For the authors of #2500 (C ABI), #2662 (Rust), #2663 (C++) and #2671. Not posted anywhere yet.

## What this asks for

Construction and `describe()` only, in the style of #2500, for the smallest query that crosses
two fragment boundaries. No prepare or execute call is asked for here. Every name below is the
design book's (`docs/book/src/part-4/02-starrocks.md` at `16f10916e`, "Open instance plans" and
"Sized and unsized sets"); nothing new is invented.

The query is `SELECT RainToday, count(*) FROM weather GROUP BY RainToday` on 4 compute nodes.
A StarRocks 4.1.3 frontend sends 7 fragment instances for it. They are recorded on
`integration/starrocks-libsirius` in
`experimental/starrocks/crates/starrocks-plan-translator/tests/fixtures/weather-4cn/`, and
joined into one view by `stage_plan.rs` in that crate, which prints:

```text
worker sets: frag2[4], frag1[2], frag0[1]
bindings:    frag2 -> [?, ?, ?, ?]   frag1 -> [127.0.0.1:8260, 127.0.0.1:8160]   frag0 -> [127.0.0.1:8160]

Stage S1 on frag2[4]
ExchangeSink x2 hash(RainToday) -> S2 [frag1#0..1]
└─ Aggregate partial keys=[RainToday] measures=[count(*)]
   └─ Scan FILES [RainToday]  shards=explicit_splits
Stage S2 on frag1[2]
ExchangeSink x4 gather -> S3 [frag0#0]
└─ Aggregate final keys=[RainToday] measures=[count(*)]
   └─ ExchangeSource x2 <- S1 senders=[frag2#0..3]
Stage S3 on frag0[1]
Output "result"
└─ ExchangeSource x4 <- S2 senders=[frag1#0..1]
```

That text comes from translator structs today. The goal is that the same three instance plans
can be built as Plan IR objects and that their `describe()` prints these lines.

## What today's plan construction lacks, line by line

Today there are two node kinds, Parquet scan and filter, over Boolean and Int64
(`include/sirius-c/plan/plan.h:45`, `include/sirius-c/schema.h:13`).

| Line of the plan | Missing | The book's interface |
|---|---|---|
| `Scan FILES [RainToday]  shards=explicit_splits` | a string type; a scan over a list of splits (the frontend gives each leaf 7 or 8 byte ranges across the 4 files); a column projection | `ScanOptions::on(set).with_columns(...).with_shards(Shards::splits(ranges))`, `Relation::scan(table, options)` |
| `Aggregate partial ...`, `Aggregate final ...` | an aggregate node with keys and measures; a phase, and the state schema that crosses the exchange (a partial `count(*)` travels as one Int64 that the final phase sums) | `relation.aggregate(keys, measures)`; the book has no name for the phase yet |
| `worker sets: frag2[4], frag1[2], frag0[1]` | worker sets, sized and unsized | `WorkerSet::create("frag1", 2)`, `WorkerSet::unsized("frag2")`, `set.at(k)` |
| `ExchangeSink x2 hash(RainToday) -> S2 [frag1#0..1]` | an exchange id; hash and gather exchanges over a sized target set; a sink terminal | `Exchange::hash({"RainToday"}, frag1)`, `Exchange::gather(frag0)`, `relation.exchange_sink(id, exchange)` |
| `ExchangeSource x2 <- S1 senders=[frag2#0..3]` | a source leaf with a schema and a sized sender set | `Relation::exchange_source(id, schema, exchange, senders)` |
| `Output "result"` | a named output terminal | `relation.output("result")` |
| `Stage S1 on frag2[4]` (one plan per instance) | the instance form | `Plan::create_instance(worker, terminals, value_sinks)` |

## Suggested order

Each step is construction, validation and `describe()` across the C ABI, the Rust wrapper and
the C++ wrapper, as #2500, #2662 and #2663 did for scan and filter.

1. String type; scan with a split list and a column projection. `describe()` prints the Scan line.
2. Aggregate with keys, measures, and a partial or final phase with its state schema. `describe()`
   prints both Aggregate lines.
3. Worker sets, exchange ids, `exchange_sink` (hash, gather), `exchange_source`, `output`, and
   `create_instance`. `describe()` of the three instance plans prints S1, S2 and S3.

## What we can give back

- The 7 recorded frontend fragments and the view over them, as a test oracle for step 3.
- What the frontend actually sends, where it differs from the book's example: a receiver is told
  how many instances send to it (`per_exch_num_senders`), not which; the exchange ids are the
  frontend's exchange node ids (2 and 4 here); `EXPLAIN SCHEDULER` and the query that then runs
  can place the non-leaf instances on different nodes.
- On the engine side of the same branch: the d-sirius exchange sink takes a target list, the
  exchange source takes a sender count, and a context can join a fixed world as a host-planned
  rank. These are what an instance plan's edges will lower to.

## What does not wait for this

The compute node keeps sending each stage's body to the engine as Substrait through
`sirius::ffi::Fragment` and declares the stage's edges next to it. When an instance plan can be
built and prepared, that pair becomes one object.
