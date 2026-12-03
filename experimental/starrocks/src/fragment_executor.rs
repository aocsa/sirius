//! Execution of a translated fragment.
//!
//! A result fragment returns Arrow batches for `fetch_data`; a sender fragment parks its native
//! GPU output under [`SenderSlot`]s for a same-CN receiver to relay in, or for the NIXL transport
//! to export to a remote one. A [`StubExecutor`] stands in for the GPU engine so the StarRocks
//! dispatch and result-return plumbing can be exercised end to end without a build tree or a GPU.

use std::sync::Arc;
use std::sync::mpsc::Sender;
use std::time::Duration;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use starrocks_plan_translator::TranslatedPlan;

use crate::local_exchange::RemoteBatch;
use crate::result_store::FragmentInstanceId;
pub use crate::running_query::PendingFrees;

/// Where one sender fragment's output is parked until its receiver runs.
///
/// Keyed by the *receiver* it feeds: a sender is addressed by the exchange it produces into,
/// not by its own identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SenderSlot {
    /// Receiver fragment instance the output is destined for.
    pub(crate) fragment_instance_id: FragmentInstanceId,
    /// Receiver `EXCHANGE_NODE` id, which is also the engine-side stream id.
    pub(crate) node_id: i32,
    /// Sender ordinal within that exchange's sender set.
    pub(crate) sender_id: i32,
}

/// One parked or streamed batch exported for the ring exchange: a job on this CN's ring, held
/// until released there.
#[derive(Clone, Debug)]
pub struct RingJob {
    pub token: u64,
    pub rows: u64,
    /// Bytes the job's frames carry.
    pub stream_bytes: u64,
    /// What the receiver lands the frames by.
    pub header: Vec<u8>,
}

/// What [`OutputDrain::next_ring`] found within its timeout.
#[derive(Debug)]
pub enum RingNext {
    Job(RingJob),
    /// Nothing yet; the fragment may still produce more.
    Waiting,
    /// The stream ended and every batch was exported.
    End,
}

/// Exports one output stream of a sender fragment while it runs, from any thread.
pub trait OutputDrain: Send + std::fmt::Debug {
    /// The next batch as a ring job, waiting up to `timeout` for one. Errors once the fragment
    /// failed.
    fn next_ring(&mut self, timeout: Duration) -> Result<RingNext, String>;
}

/// Asks the executor to hand out drains for some output streams before it runs the fragment,
/// so those outputs ship while the fragment produces them.
#[derive(Debug)]
pub struct DrainHandoff {
    /// Output stream indices (positions in [`FragmentRun::outputs`]) to drain.
    pub streams: Vec<usize>,
    /// Receives one drain per stream, in `streams` order, just before the run starts. Dropped
    /// unsent when the executor does not stream or the fragment fails before running.
    pub respond: Sender<Vec<Box<dyn OutputDrain>>>,
}

/// Where one share of a runtime filter's keys sits on this CN.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeySource {
    /// A same-CN sender's output parked under this slot.
    Parked(SenderSlot),
    /// Sealed batches a remote sender delivered, by token.
    Received(Vec<u64>),
}

/// A runtime filter's keys on this CN: one column of every batch its build exchange received.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilterKeys {
    /// Position of the key in the exchange's rows.
    pub column: usize,
    pub sources: Vec<KeySource>,
}

/// Non-null rows, distinct keys, minimum and maximum of a key column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyStats {
    pub rows: u64,
    /// Distinct keys of each batch, summed: at least the true count.
    pub distinct: u64,
    pub min: i64,
    pub max: i64,
}

impl Default for KeyStats {
    /// No rows yet: `min` and `max` start at the ends of the range.
    fn default() -> Self {
        Self {
            rows: 0,
            distinct: 0,
            min: i64::MAX,
            max: i64::MIN,
        }
    }
}

/// A runtime filter to apply to a fragment: the key stream its plan reads, and where to copy
/// the keys from. The sources are only read; their receiver still gets every batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilterRun {
    /// Engine stream id of the key stream.
    pub stream_id: u64,
    pub keys: FilterKeys,
    /// Key rows, declared as the stream's cardinality.
    pub rows: u64,
}

/// Output of executing one plan fragment: Arrow batches matching the fragment output schema.
#[derive(Clone, Debug)]
pub struct FragmentResult {
    /// Result batches in fragment output order. Empty for a fragment with no output columns.
    pub(crate) batches: Vec<RecordBatch>,
}

impl FragmentResult {
    /// Builds a result from its output batches (in fragment output order).
    pub fn new(batches: Vec<RecordBatch>) -> Self {
        Self { batches }
    }

    /// The result batches in fragment output order.
    pub fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }
}

/// How an [`ExchangeOutput`] routes the fragment's rows to its target workers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExchangeRouting {
    /// Every row to the one target.
    Gather,
    /// Every row to every target.
    Broadcast,
    /// Part `i` of a hash split on these output columns to target `i`.
    Hash(Vec<usize>),
}

/// A fragment's output on the engine's exchange, in place of output streams.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExchangeOutput {
    /// The receiving `EXCHANGE_NODE` id, which names the exchange within its query.
    pub node_id: i32,
    pub routing: ExchangeRouting,
    /// The engine worker of each destination, in the FE's destination order.
    pub target_workers: Vec<u32>,
}

/// The edges of a fragment that go through the engine's exchange rather than through streams of
/// this process (exchange mode). Both ends of an edge name it by the query's number and the
/// receiving `EXCHANGE_NODE` id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExchangeEdges {
    /// The engine's number for the query: see `exchange_query_number`.
    pub query: u64,
    /// Each `EXCHANGE_NODE` the plan reads, with the number of workers that send to it.
    pub inputs: Vec<(i32, u32)>,
    /// Each `EXCHANGE_NODE` a join probes, with the `EXCHANGE_NODE`s its senders wait for: the
    /// ones the join's builds read. The senders of every other input start with the fragment.
    pub probes: Vec<(i32, Vec<i32>)>,
    pub output: Option<ExchangeOutput>,
}

/// One fragment to run: the plan, where its exchange inputs come from, and where its output goes.
#[derive(Debug)]
pub struct FragmentRun<'a> {
    /// Translated plan, including the schema of every exchange lowered to a stream read.
    pub plan: &'a TranslatedPlan,
    /// Parked sender outputs to relay into this fragment, keyed by receiver exchange node id.
    pub inputs: Vec<(i32, Vec<SenderSlot>)>,
    /// Batches remote senders wrote into this CN, as `(exchange node id, sender id, batches)`.
    pub remote_inputs: Vec<(i32, i32, Vec<RemoteBatch>)>,
    /// Non-empty for a sender fragment: park once, output stream i belongs to `outputs[i]`.
    pub outputs: Vec<SenderSlot>,
    /// Every destination receives the full output (a broadcast sink).
    pub broadcast: bool,
    /// Hash-partition key columns for a hash fan-out (empty otherwise).
    pub hash_keys: Vec<usize>,
    /// Outputs to drain while the fragment runs; the rest stay parked until it finishes.
    pub drains: Option<DrainHandoff>,
    /// Runtime filters whose key streams `plan` reads.
    pub filters: Vec<FilterRun>,
    /// The plan without its runtime filters, run instead when the keys cannot be copied (their
    /// receiver took them first, say). Filters only drop rows the join would drop anyway.
    pub fallback: Option<&'a TranslatedPlan>,
    /// The query the fragment belongs to, so a purge of it can stop the run.
    pub query: Option<FragmentInstanceId>,
    /// Exchange mode: the fragment's edges on the engine's exchange. Its inputs then arrive
    /// there and `inputs` and `remote_inputs` are empty; with an output there, `outputs` is
    /// empty and the rows are sent by the time the run returns.
    pub exchange: Option<ExchangeEdges>,
}

impl FragmentRun<'_> {
    /// Whether the fragment returns its rows: it neither parks them nor sends them.
    pub fn is_result(&self) -> bool {
        let sends = |edges: &ExchangeEdges| edges.output.is_some();
        self.outputs.is_empty() && !self.exchange.as_ref().is_some_and(sends)
    }
}

/// Runs a translated fragment, either parking its output for a downstream fragment or returning
/// its rows.
///
/// This is intentionally a synchronous, fully-materializing seam: `exec_plan_fragment` runs a
/// fragment to completion before returning, and `fetch_data` then drains the buffered rows.
///
/// TODO(starrocks-execute): a real GPU executor should not block dispatch on full materialization.
/// Evolve this into a streaming contract — dispatch registers a running fragment and returns after
/// startup, the executor pushes Arrow batches (e.g. via an Arrow C stream) into a bounded channel
/// the `ResultStore` drains, and execution is cancellable from `cancel_plan_fragment`. Large/slow
/// result queries then stream through `fetch_data` instead of risking dispatch-time timeout/OOM.
pub trait FragmentExecutor: std::fmt::Debug + Send + Sync {
    /// Executes `translated` as a result fragment (no exchange inputs, no output streams).
    fn execute(&self, translated: &TranslatedPlan) -> Result<FragmentResult, String>;

    /// Runs one fragment. Returns rows only for a result fragment
    /// ([`FragmentRun::is_result`]). The default ignores its inputs and parks or sends nothing,
    /// which is enough for the stub.
    fn run_fragment(&self, run: FragmentRun<'_>) -> Result<Option<FragmentResult>, String> {
        if !run.is_result() {
            return Ok(None);
        }
        self.execute(run.plan).map(Some)
    }

    /// Exports the next batch parked under `slot` as a ring job; `None` once drained. The caller
    /// owns the job and must release it on this CN's ring exchange.
    fn export_ring_next(&self, slot: SenderSlot) -> Result<Option<RingJob>, String> {
        Err(format!(
            "this executor cannot export the output parked under {slot:?}"
        ))
    }

    /// Rows, minimum and maximum of a runtime filter's integer keys, read in place.
    fn key_stats(&self, keys: &FilterKeys) -> Result<KeyStats, String> {
        Err(format!(
            "this executor cannot read runtime filter keys from {:?}",
            keys.sources
        ))
    }

    /// Drops one destination's claim on parked output, which is freed with the last claim. The
    /// default parks nothing, so there is nothing to drop.
    fn drop_parked(&self, _slot: SenderSlot) -> Result<(), String> {
        Ok(())
    }

    /// Drops one destination's claim on parked output without waiting for it: the drop runs
    /// once the engine is free, and counts in [`pending_frees`](Self::pending_frees) until then.
    fn drop_parked_later(&self, slot: SenderSlot) {
        let _ = self.drop_parked(slot);
    }

    /// Stops the run of `query` in progress, if any, and keeps any run of it still queued from
    /// starting. Returns at once; never touches another query's run. The default runs nothing
    /// it could stop.
    fn interrupt(&self, _query: FragmentInstanceId) {}

    /// Exchange mode: fails exchange query `query` on every worker with `reason`, so its fragments
    /// elsewhere fail instead of waiting for rows. Returns at once. The default has no exchange.
    fn abort_exchange_query(&self, _query: u64, _reason: &str) {}

    /// Exchange mode: this CN is done with exchange query `query`, failed or not, and the engine
    /// may drop what its exchange keeps for it. Returns at once. The default has no exchange.
    fn end_exchange_query(&self, _query: u64) {}

    /// GPU memory a purge asked to free that is not free yet, when the executor defers frees.
    fn pending_frees(&self) -> Option<Arc<PendingFrees>> {
        None
    }

    /// Sender fragments still parked, freed or not. The default parks nothing.
    fn parked_fragments(&self) -> usize {
        0
    }
}

/// Placeholder executor that fabricates one row so the result path works without a GPU.
#[derive(Clone, Copy, Debug, Default)]
pub struct StubExecutor;

impl FragmentExecutor for StubExecutor {
    fn execute(&self, translated: &TranslatedPlan) -> Result<FragmentResult, String> {
        // TODO(starrocks-execute): replace with a SiriusExecutor that hands
        // `translated.to_substrait_bytes()` to the embedded Sirius engine, executes it on the
        // GPU, and imports the result via the Arrow C Data Interface. That executor will hold an
        // `Arc<sirius_ffi::SiriusContext>` threaded in from `main` (see `BrpcServer::new`). For now
        // we emit one placeholder string row per output column so the FE→client path is exercised.
        let names = &translated.output_names;
        if names.is_empty() {
            return Ok(FragmentResult {
                batches: Vec::new(),
            });
        }
        let fields: Vec<Field> = names
            .iter()
            .map(|name| Field::new(name, DataType::Utf8, true))
            .collect();
        let columns: Vec<ArrayRef> = names
            .iter()
            .map(|_| Arc::new(StringArray::from(vec![Some("stub")])) as ArrayRef)
            .collect();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .map_err(|err| format!("failed to build stub result batch: {err}"))?;
        Ok(FragmentResult {
            batches: vec![batch],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan_with_outputs(names: &[&str]) -> TranslatedPlan {
        TranslatedPlan {
            plan: Default::default(),
            output_names: names.iter().map(|name| name.to_string()).collect(),
            output_partition_columns: None,
            stream_inputs: Vec::new(),
        }
    }

    #[test]
    fn stub_executor_emits_one_row_matching_output_names() {
        let result = StubExecutor
            .execute(&plan_with_outputs(&["id", "name"]))
            .unwrap();
        assert_eq!(result.batches.len(), 1);
        let batch = &result.batches[0];
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.schema().field(0).name(), "id");
        assert_eq!(batch.schema().field(1).name(), "name");
    }

    #[test]
    fn stub_executor_handles_empty_output() {
        let result = StubExecutor.execute(&plan_with_outputs(&[])).unwrap();
        assert!(result.batches.is_empty());
    }
}
