//! In-memory buffer of executed-fragment results awaiting FE `fetch_data` collection.
//!
//! StarRocks dispatches a fragment with `exec_plan_fragment`, then polls `fetch_data` with the
//! fragment instance id until end-of-stream. This store bridges those two RPCs: the exec handler
//! buffers a fragment's rows here, and each `fetch_data` poll drains them.

use std::fmt;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Condvar, Mutex, PoisonError},
    time::{Duration, Instant},
};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use starrocks_thrift::types::TUniqueId;
use uuid::Uuid;

use crate::proto::starrocks::PUniqueId;

/// StarRocks `fragment_instance_id`, the key the FE passes to `fetch_data`.
///
/// StarRocks identifies a fragment instance by a 128-bit id split into `hi`/`lo`
/// 64-bit halves (thrift `TUniqueId` on dispatch, proto `PUniqueId` on
/// `fetch_data`). It is held here as a [`Uuid`] so the two wire forms compare
/// equal and logs render the canonical hyphenated form instead of `hi-lo`.
///
/// A query id is held the same way. Both halves tell one query from another: the FE's ids are
/// UUIDv7, so two queries of one millisecond share `hi` once in 4,096.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct FragmentInstanceId(Uuid);

impl FragmentInstanceId {
    /// Packs the `hi`/`lo` 64-bit halves of a StarRocks unique id into a [`Uuid`].
    pub(crate) fn from_halves(hi: i64, lo: i64) -> Self {
        Self(Uuid::from_u64_pair(hi as u64, lo as u64))
    }

    /// The `hi` and `lo` halves.
    pub(crate) fn halves(self) -> (u64, u64) {
        self.0.as_u64_pair()
    }
}

impl From<&TUniqueId> for FragmentInstanceId {
    fn from(id: &TUniqueId) -> Self {
        Self::from_halves(id.hi, id.lo)
    }
}

impl From<&PUniqueId> for FragmentInstanceId {
    fn from(id: &PUniqueId) -> Self {
        Self::from_halves(id.hi, id.lo)
    }
}

impl fmt::Display for FragmentInstanceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// One result packet as the FE takes it: a serialized `TResultBatch` and its sequence number.
#[derive(Debug)]
pub(crate) struct ResultPacket {
    pub(crate) packet_seq: i64,
    pub(crate) bytes: Vec<u8>,
}

/// A result the client reads from this CN's Arrow Flight server.
#[derive(Debug)]
pub(crate) struct ArrowResult {
    pub(crate) schema: SchemaRef,
    pub(crate) batches: Vec<RecordBatch>,
}

impl ArrowResult {
    /// `batches` with their columns named `names`, as the FE's result sink states them. A result
    /// without batches has no column types to take, so its columns are of the null type.
    pub(crate) fn named(names: &[String], batches: Vec<RecordBatch>) -> Result<Self, String> {
        let fields: Vec<Field> = match batches.first() {
            Some(batch) => {
                let fields = batch.schema_ref().fields();
                if fields.len() != names.len() {
                    return Err(format!(
                        "the result has {} columns and its sink names {}",
                        fields.len(),
                        names.len()
                    ));
                }
                let named = |(field, name): (&Arc<Field>, &String)| {
                    Field::new(name, field.data_type().clone(), true)
                };
                fields.iter().zip(names).map(named).collect()
            }
            None => names
                .iter()
                .map(|name| Field::new(name, DataType::Null, true))
                .collect(),
        };
        let schema = Arc::new(Schema::new(fields));
        let batches = batches
            .into_iter()
            .map(|batch| RecordBatch::try_new(schema.clone(), batch.columns().to_vec()))
            .collect::<Result<_, _>>()
            .map_err(|err| format!("the result's batches differ in their columns: {err}"))?;
        Ok(Self { schema, batches })
    }
}

/// One result fragment's slot.
#[derive(Debug)]
struct Slot {
    /// The fragment's query, so a failure anywhere in the query fails this slot, and
    /// `fetch_data`, which names only the instance, finds the query.
    query: FragmentInstanceId,
    state: FragmentState,
}

/// One buffered fragment result and where the FE `fetch_data` poll is in draining it.
#[derive(Debug)]
enum FragmentState {
    /// A result fragment accepted before its exchange inputs arrived.
    Waiting,
    /// Rows produced, in the packets not yet delivered. While `open`, more packets are still
    /// being encoded. `delivered` packets have left.
    Pending {
        packets: VecDeque<ResultPacket>,
        open: bool,
        delivered: i64,
    },
    /// Rows produced for the Arrow Flight server: there until a client's stream takes them,
    /// then gone while that stream lasts. `fetch_data` waits for the stream's end.
    Arrow(Option<ArrowResult>),
    /// Rows delivered, at the given time; the next poll reports end-of-stream with the given
    /// packet sequence.
    Drained(Instant, i64),
    /// The query failed, at the given time; every poll reports the cause.
    Failed(String, Instant),
}

impl FragmentState {
    /// When the slot ended, rows delivered or failed; `None` while it still has work.
    fn ended_at(&self) -> Option<Instant> {
        match self {
            Self::Drained(at, _) | Self::Failed(_, at) => Some(*at),
            Self::Waiting | Self::Pending { .. } | Self::Arrow(_) => None,
        }
    }
}

/// What a single `fetch_data` poll should return to the FE.
#[derive(Debug)]
pub(crate) struct FetchOutcome {
    /// A serialized `TResultBatch` to ship as the response attachment, when present.
    pub(crate) attachment: Option<Vec<u8>>,
    /// Monotonic packet sequence the FE uses to detect lost packets.
    pub(crate) packet_seq: i64,
    /// End-of-stream marker; the FE stops polling once true.
    pub(crate) eos: bool,
}

/// At most this many ended slots are kept; past it the oldest is dropped early.
const MAX_ENDED_SLOTS: usize = 65_536;

/// Process-wide store of fragment results keyed by fragment instance id.
///
/// Shared across all BRPC connections via an `Arc` inside the compute-node service, so a
/// `fetch_data` poll on one connection sees results buffered by an `exec_plan_fragment` on another.
///
/// A slot that ended (rows delivered, or failed) is kept for `window` after it ended, so a repeat
/// poll still reads EOS and the poll after a failure still reads its cause, then dropped; at most
/// [`MAX_ENDED_SLOTS`] ended slots are kept.
#[derive(Debug)]
pub(crate) struct ResultStore {
    /// Buffered results, and when each ended slot ended.
    inner: Mutex<Slots>,
    /// Wakes a `take_next` blocked on a waiting fragment.
    ready: Condvar,
    /// How long an ended slot is kept.
    window: Mutex<Duration>,
}

#[derive(Debug, Default)]
struct Slots {
    by_id: HashMap<FragmentInstanceId, Slot>,
    /// Ended slots in the order they ended. An entry whose slot no longer ended at that time was
    /// dropped or replaced since, and is skipped.
    ended: VecDeque<(Instant, FragmentInstanceId)>,
}

impl Slots {
    /// Puts `state` in the slot of `query`'s instance `id`, noting when it ended if it did.
    fn set(&mut self, id: FragmentInstanceId, query: FragmentInstanceId, state: FragmentState) {
        if let Some(ended) = state.ended_at() {
            self.ended.push_back((ended, id));
        }
        self.by_id.insert(id, Slot { query, state });
    }

    /// Drops the slots that ended longer ago than `window`, and the oldest past the cap.
    fn prune(&mut self, window: Duration) {
        let now = Instant::now();
        while let Some(&(ended, id)) = self.ended.front() {
            if now.duration_since(ended) < window && self.ended.len() <= MAX_ENDED_SLOTS {
                break;
            }
            self.ended.pop_front();
            if self
                .by_id
                .get(&id)
                .and_then(|slot| slot.state.ended_at())
                .is_some_and(|at| at == ended)
            {
                self.by_id.remove(&id);
            }
        }
    }
}

impl Default for ResultStore {
    fn default() -> Self {
        Self {
            inner: Mutex::default(),
            ready: Condvar::new(),
            window: Mutex::new(crate::recent_queries::REMEMBER_FOR),
        }
    }
}

impl ResultStore {
    /// Reserves the slot of a result fragment that waits on exchange inputs, so `fetch_data`
    /// waits for its rows instead of reporting an unknown fragment. A slot that already exists is
    /// kept, so a repeated dispatch cannot hide rows or a failure behind a fresh wait.
    pub(crate) fn reserve(&self, id: FragmentInstanceId, query: FragmentInstanceId) {
        let state = FragmentState::Waiting;
        self.lock().by_id.entry(id).or_insert(Slot { query, state });
    }

    /// Opens the slot of `query`'s executed fragment `id` for its result packets: `push` adds
    /// them in delivery order, one per `fetch_data` poll, and `finish` ends them. A failure is
    /// sticky: a fragment that finishes after its query failed delivers no rows.
    pub(crate) fn begin(&self, id: FragmentInstanceId, query: FragmentInstanceId) {
        let mut results = self.lock();
        let failed = |slot: &Slot| matches!(slot.state, FragmentState::Failed(..));
        if !results.by_id.get(&id).is_some_and(failed) {
            let pending = FragmentState::Pending {
                packets: VecDeque::new(),
                open: true,
                delivered: 0,
            };
            results.set(id, query, pending);
        }
    }

    /// Adds the next packet of fragment `id`'s result. False when nobody will take it: the query
    /// failed, or its slot is gone.
    pub(crate) fn push(&self, id: FragmentInstanceId, packet: ResultPacket) -> bool {
        let mut results = self.lock();
        let taken = match results.by_id.get_mut(&id).map(|slot| &mut slot.state) {
            Some(FragmentState::Pending {
                packets,
                open: true,
                ..
            }) => {
                packets.push_back(packet);
                true
            }
            _ => false,
        };
        drop(results);
        self.ready.notify_all();
        taken
    }

    /// Fragment `id`'s result has no more packets.
    pub(crate) fn finish(&self, id: FragmentInstanceId) {
        let mut results = self.lock();
        if let Some(slot) = results.by_id.get_mut(&id)
            && let FragmentState::Pending {
                packets,
                open,
                delivered,
            } = &mut slot.state
        {
            *open = false;
            if packets.is_empty() {
                let (query, drained) = (
                    slot.query,
                    FragmentState::Drained(Instant::now(), *delivered),
                );
                results.set(id, query, drained);
            }
        }
        drop(results);
        self.ready.notify_all();
    }

    /// Puts the Arrow result of `query`'s executed fragment `id` in its slot, for the Flight
    /// server. A failure is sticky, as for `begin`.
    pub(crate) fn insert_arrow(
        &self,
        id: FragmentInstanceId,
        query: FragmentInstanceId,
        result: ArrowResult,
    ) {
        let mut results = self.lock();
        let failed = |slot: &Slot| matches!(slot.state, FragmentState::Failed(..));
        if !results.by_id.get(&id).is_some_and(failed) {
            results.set(id, query, FragmentState::Arrow(Some(result)));
        }
        drop(results);
        self.ready.notify_all();
    }

    /// Takes the Arrow result of `query`'s fragment `id` for one client stream, waiting up to
    /// `timeout` for a fragment that still runs. The caller ends the slot with `finish_arrow`.
    /// An error for a result that is not there for this query, was taken before, or failed.
    pub(crate) fn take_arrow(
        &self,
        id: FragmentInstanceId,
        query: FragmentInstanceId,
        timeout: Duration,
    ) -> Result<ArrowResult, String> {
        let deadline = Instant::now() + timeout;
        let mut guard = self.lock();
        loop {
            let slot = guard.by_id.get_mut(&id).filter(|slot| slot.query == query);
            let Some(slot) = slot else {
                return Err(format!("no result for fragment instance {id}"));
            };
            match &mut slot.state {
                FragmentState::Waiting => {}
                FragmentState::Arrow(result) => {
                    return result
                        .take()
                        .ok_or_else(|| format!("the result of fragment instance {id} was taken"));
                }
                FragmentState::Failed(error, _) => return Err(error.clone()),
                FragmentState::Pending { .. } | FragmentState::Drained(..) => {
                    return Err(format!(
                        "fragment instance {id} has no Arrow result to take"
                    ));
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "timed out after {timeout:?} waiting for fragment instance {id} to produce \
                     rows"
                ));
            }
            guard = self
                .ready
                .wait_timeout(guard, remaining)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// The client's stream of fragment `id`'s Arrow result is over, read to its end or not.
    pub(crate) fn finish_arrow(&self, id: FragmentInstanceId) {
        let mut results = self.lock();
        if let Some(slot) = results.by_id.get(&id)
            && matches!(slot.state, FragmentState::Arrow(_))
        {
            let query = slot.query;
            results.set(id, query, FragmentState::Drained(Instant::now(), 0));
        }
        drop(results);
        self.ready.notify_all();
    }

    /// The query of the fragment whose slot `id` names, if it has one.
    pub(crate) fn query_of(&self, id: FragmentInstanceId) -> Option<FragmentInstanceId> {
        self.lock().by_id.get(&id).map(|slot| slot.query)
    }

    /// Keeps an ended slot for `window` after it ended.
    pub(crate) fn set_window(&self, window: Duration) {
        *self
            .window
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = window;
    }

    /// Drops `query`'s slots whose rows were all delivered: the FE cancelled the query, so it
    /// polls no more.
    pub(crate) fn forget_delivered(&self, query: FragmentInstanceId) {
        self.lock().by_id.retain(|_, slot| {
            slot.query != query || !matches!(slot.state, FragmentState::Drained(..))
        });
    }

    /// Whether a result slot of `query` still waits for its rows.
    pub(crate) fn waits_for(&self, query: FragmentInstanceId) -> bool {
        self.lock()
            .by_id
            .values()
            .any(|slot| slot.query == query && matches!(slot.state, FragmentState::Waiting))
    }

    /// How many slots the store holds, ended or not.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lock().by_id.len()
    }

    /// Fails every result slot of `query` not yet delivered, so `fetch_data` reports `error` at
    /// once instead of waiting out its timeout, and rows nobody will fetch are freed.
    pub(crate) fn fail_query(&self, query: FragmentInstanceId, error: &str) {
        let mut slots = self.lock();
        let failing: Vec<FragmentInstanceId> = slots
            .by_id
            .iter()
            .filter(|(_, slot)| {
                slot.query == query
                    && matches!(
                        slot.state,
                        FragmentState::Waiting
                            | FragmentState::Pending { .. }
                            | FragmentState::Arrow(_)
                    )
            })
            .map(|(id, _)| *id)
            .collect();
        for id in failing {
            let failed = FragmentState::Failed(error.to_string(), Instant::now());
            slots.set(id, query, failed);
        }
        drop(slots);
        self.ready.notify_all();
    }

    /// Advances the `fetch_data` state machine for one fragment: deliver rows once, then EOS.
    /// A fragment still waiting on its exchange inputs, on its next packet, or on the client of
    /// its Arrow result blocks the caller for up to `timeout`; replying not-ready instead would
    /// desync the FE packet counter, and an early end would have the FE end the query. An id
    /// this CN never buffered is an error (StarRocks treats a missing result buffer as a failure,
    /// not an empty result), as are a failed query and a timed-out wait. A drained fragment stays
    /// in the map, for the window, so a repeat poll still reports EOS rather than reading as
    /// unknown.
    ///
    /// TODO(starrocks-execute): this is a single-poller model over a result the engine returns
    /// whole. The real executor needs (a) packets streamed while the fragment runs and (b) safety
    /// against duplicate or concurrent polls (advance state only after the response is written;
    /// keep a per-fragment in-flight guard).
    pub(crate) fn take_next(
        &self,
        id: FragmentInstanceId,
        timeout: Duration,
    ) -> Result<FetchOutcome, String> {
        let deadline = Instant::now() + timeout;
        let mut guard = self.lock();
        loop {
            let Some(slot) = guard.by_id.get_mut(&id) else {
                return Err(format!("no buffered result for fragment instance {id}"));
            };
            let query = slot.query;
            match &mut slot.state {
                FragmentState::Waiting | FragmentState::Arrow(_) => {}
                FragmentState::Pending {
                    packets,
                    open,
                    delivered,
                } => {
                    // An empty slot is open: its next packet is still being encoded.
                    if let Some(packet) = packets.pop_front() {
                        // The FE counts the packets it takes, the end-of-stream one included.
                        let packet_seq = packet.packet_seq;
                        *delivered = packet_seq + 1;
                        if packets.is_empty() && !*open {
                            let drained = FragmentState::Drained(Instant::now(), packet_seq + 1);
                            guard.set(id, query, drained);
                        }
                        return Ok(FetchOutcome {
                            attachment: Some(packet.bytes),
                            packet_seq,
                            eos: false,
                        });
                    }
                }
                FragmentState::Drained(_, packet_seq) => {
                    return Ok(FetchOutcome {
                        attachment: None,
                        packet_seq: *packet_seq,
                        eos: true,
                    });
                }
                FragmentState::Failed(error, _) => return Err(error.clone()),
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "timed out after {timeout:?} waiting for fragment instance {id} to produce \
                     rows"
                ));
            }
            guard = self
                .ready
                .wait_timeout(guard, remaining)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Locks the slots, recovering from a poisoned mutex (state is disposable result data), and
    /// drops the ended ones past the window or the cap: only those, oldest first.
    fn lock(&self) -> std::sync::MutexGuard<'_, Slots> {
        let window = *self
            .window
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut slots = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        slots.prune(window);
        slots
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A result of one packet.
    fn batch(rows: &[&str]) -> Vec<ResultPacket> {
        vec![packet(rows, 0)]
    }

    /// A whole result: every packet of it, then its end.
    fn insert(
        store: &ResultStore,
        id: FragmentInstanceId,
        query: FragmentInstanceId,
        packets: Vec<ResultPacket>,
    ) {
        store.begin(id, query);
        for packet in packets {
            store.push(id, packet);
        }
        store.finish(id);
    }

    /// A packet whose bytes stand for `rows`.
    fn packet(rows: &[&str], packet_seq: i64) -> ResultPacket {
        ResultPacket {
            packet_seq,
            bytes: rows.concat().into_bytes(),
        }
    }

    #[test]
    fn delivers_rows_once_then_reports_eos_on_repeat_polls() {
        let store = ResultStore::default();
        let id = FragmentInstanceId::from_halves(1, 2);
        insert(
            &store,
            id,
            FragmentInstanceId::from_halves(1, 0),
            batch(&["a", "b"]),
        );

        let first = store.take_next(id, Duration::ZERO).expect("known fragment");
        assert!(!first.eos);
        assert_eq!(first.attachment.unwrap(), b"ab");

        // A drained fragment keeps reporting EOS, never reverting to "unknown".
        let second = store
            .take_next(id, Duration::ZERO)
            .expect("drained fragment still known");
        assert!(second.eos);
        assert!(second.attachment.is_none());

        let third = store
            .take_next(id, Duration::ZERO)
            .expect("drained fragment still known");
        assert!(third.eos);
    }

    #[test]
    fn delivers_one_packet_per_poll_in_order_then_eos() {
        let store = ResultStore::default();
        let id = FragmentInstanceId::from_halves(1, 2);
        let packets = vec![packet(&["a", "b"], 0), packet(&["c"], 1), packet(&["d"], 2)];
        insert(&store, id, FragmentInstanceId::from_halves(1, 0), packets);

        for (seq, rows) in [(0, vec!["a", "b"]), (1, vec!["c"]), (2, vec!["d"])] {
            let poll = store.take_next(id, Duration::ZERO).expect("known fragment");
            assert!(!poll.eos);
            assert_eq!(poll.packet_seq, seq);
            assert_eq!(poll.attachment.unwrap(), rows.concat().into_bytes());
        }
        // The end-of-stream packet takes the next sequence, on every repeat poll.
        for _ in 0..2 {
            let end = store
                .take_next(id, Duration::ZERO)
                .expect("drained fragment");
            assert!(end.eos);
            assert!(end.attachment.is_none());
            assert_eq!(end.packet_seq, 3);
        }
    }

    #[test]
    fn a_poll_takes_packets_while_later_ones_are_still_encoded() {
        let store = std::sync::Arc::new(ResultStore::default());
        let (query, id) = (
            FragmentInstanceId::from_halves(4, 0),
            FragmentInstanceId::from_halves(4, 1),
        );
        store.begin(id, query);
        assert!(store.push(id, packet(&["a"], 0)));
        let first = store
            .take_next(id, Duration::ZERO)
            .expect("the first packet");
        assert!(!first.eos);
        assert_eq!(first.packet_seq, 0);

        // No packet yet and no end: the poll waits for the next one.
        let waiting = store.clone();
        let poll = std::thread::spawn(move || waiting.take_next(id, Duration::from_secs(5)));
        std::thread::sleep(Duration::from_millis(50));
        assert!(store.push(id, packet(&["b"], 1)));
        let second = poll.join().unwrap().expect("the second packet");
        assert!(!second.eos);
        assert_eq!(second.packet_seq, 1);

        // The end arrives after the last packet left.
        store.finish(id);
        let end = store.take_next(id, Duration::ZERO).expect("the end");
        assert!(end.eos);
        assert_eq!(end.packet_seq, 2);
    }

    #[test]
    fn a_packet_of_a_failed_query_is_refused() {
        let store = ResultStore::default();
        let (query, id) = (
            FragmentInstanceId::from_halves(10, 0),
            FragmentInstanceId::from_halves(10, 1),
        );
        store.begin(id, query);
        assert!(store.push(id, packet(&["a"], 0)));
        store.fail_query(query, "scan exploded");
        assert!(!store.push(id, packet(&["b"], 1)));
        store.finish(id);
        assert_eq!(
            store.take_next(id, Duration::ZERO).unwrap_err(),
            "scan exploded"
        );
    }

    #[test]
    fn an_arrow_result_holds_the_poll_until_its_stream_ends() {
        let store = ResultStore::default();
        let (query, other, id) = (
            FragmentInstanceId::from_halves(13, 0),
            FragmentInstanceId::from_halves(14, 0),
            FragmentInstanceId::from_halves(13, 1),
        );
        store.reserve(id, query);
        store.insert_arrow(id, query, ArrowResult::named(&[], Vec::new()).unwrap());

        // The FE's poll waits while no client has read the result.
        let waiting = store.take_next(id, Duration::ZERO).unwrap_err();
        assert!(waiting.contains("timed out"), "{waiting}");
        // Another query's ticket does not open it, and one stream takes it.
        assert!(store.take_arrow(id, other, Duration::ZERO).is_err());
        let result = store.take_arrow(id, query, Duration::ZERO).unwrap();
        assert!(result.batches.is_empty());
        let again = store.take_arrow(id, query, Duration::ZERO).unwrap_err();
        assert!(again.contains("was taken"), "{again}");
        assert!(store.take_next(id, Duration::ZERO).is_err());

        store.finish_arrow(id);
        let end = store.take_next(id, Duration::ZERO).expect("the end");
        assert!(end.eos);
        assert_eq!(end.packet_seq, 0);
    }

    #[test]
    fn a_failed_query_drops_its_arrow_result() {
        let store = ResultStore::default();
        let (query, id) = (
            FragmentInstanceId::from_halves(15, 0),
            FragmentInstanceId::from_halves(15, 1),
        );
        store.insert_arrow(id, query, ArrowResult::named(&[], Vec::new()).unwrap());
        store.fail_query(query, "scan exploded");
        assert_eq!(
            store.take_arrow(id, query, Duration::ZERO).unwrap_err(),
            "scan exploded"
        );
    }

    #[test]
    fn an_arrow_result_takes_its_sinks_column_names() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "col_3",
            DataType::Int64,
            false,
        )]));
        let column: arrow_array::ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![1, 2]));
        let batch = RecordBatch::try_new(schema, vec![column]).unwrap();

        let result = ArrowResult::named(&["total".to_string()], vec![batch.clone()]).unwrap();
        assert_eq!(result.schema.field(0).name(), "total");
        assert_eq!(result.batches[0].schema(), result.schema);
        assert_eq!(result.batches[0].num_rows(), 2);

        let names = ["a".to_string(), "b".to_string()];
        let err = ArrowResult::named(&names, vec![batch]).unwrap_err();
        assert!(err.contains("1 columns"), "{err}");
    }

    #[test]
    fn ended_slots_age_out_after_the_window_and_delivered_ones_go_on_a_cancel() {
        let store = ResultStore::default();
        store.set_window(Duration::from_millis(200));
        let (query, drained, failed) = (
            FragmentInstanceId::from_halves(8, 0),
            FragmentInstanceId::from_halves(8, 1),
            FragmentInstanceId::from_halves(8, 2),
        );
        insert(&store, drained, query, batch(&["a"]));
        store.take_next(drained, Duration::ZERO).unwrap();
        store.reserve(failed, query);
        store.fail_query(query, "scan exploded");
        // Inside the window a repeat poll still reads EOS, and the failure its cause.
        assert!(store.take_next(drained, Duration::ZERO).unwrap().eos);
        assert_eq!(
            store.take_next(failed, Duration::ZERO).unwrap_err(),
            "scan exploded"
        );
        std::thread::sleep(Duration::from_millis(250));
        assert_eq!(store.len(), 0, "both aged out");

        // The FE's cancel drops a delivered slot at once, never a failed one.
        store.set_window(crate::recent_queries::REMEMBER_FOR);
        insert(&store, drained, query, batch(&["a"]));
        store.take_next(drained, Duration::ZERO).unwrap();
        store.reserve(failed, query);
        store.fail_query(query, "scan exploded");
        store.forget_delivered(query);
        assert!(store.take_next(drained, Duration::ZERO).is_err());
        assert!(store.take_next(failed, Duration::ZERO).is_err());
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn a_failure_frees_rows_nobody_fetched_and_ended_slots_are_capped() {
        let store = ResultStore::default();
        let pending = FragmentInstanceId::from_halves(11, 1);
        let query = FragmentInstanceId::from_halves(11, 0);
        insert(&store, pending, query, batch(&["a"]));
        store.fail_query(query, "scan exploded");
        assert_eq!(
            store.take_next(pending, Duration::ZERO).unwrap_err(),
            "scan exploded",
            "the rows are gone; the poll reads the cause"
        );

        // Past the cap the oldest ended slot goes first.
        for lo in 0..=MAX_ENDED_SLOTS as i64 {
            let id = FragmentInstanceId::from_halves(12, lo);
            store.reserve(id, FragmentInstanceId::from_halves(12, 0));
        }
        store.fail_query(FragmentInstanceId::from_halves(12, 0), "boom");
        assert!(store.len() <= MAX_ENDED_SLOTS + 1);
    }

    #[test]
    fn unknown_fragment_is_an_error() {
        let store = ResultStore::default();
        let err = store
            .take_next(FragmentInstanceId::from_halves(9, 9), Duration::ZERO)
            .unwrap_err();
        assert!(err.contains("no buffered result"), "{err}");
    }

    #[test]
    fn reserved_fragment_blocks_until_rows_arrive() {
        let store = std::sync::Arc::new(ResultStore::default());
        let id = FragmentInstanceId::from_halves(3, 4);
        let query = FragmentInstanceId::from_halves(3, 0);
        store.reserve(id, query);
        let waiting = store.clone();
        let poll = std::thread::spawn(move || waiting.take_next(id, Duration::from_secs(5)));
        // Let the poller block first, so the Condvar wait is what delivers the rows.
        std::thread::sleep(Duration::from_millis(50));
        insert(&store, id, query, batch(&["x"]));
        let outcome = poll.join().unwrap().expect("rows arrived");
        assert_eq!(outcome.attachment.unwrap(), b"x");
    }

    #[test]
    fn reserve_keeps_an_existing_slot() {
        let store = ResultStore::default();
        let id = FragmentInstanceId::from_halves(7, 1);
        let query = FragmentInstanceId::from_halves(7, 0);
        insert(&store, id, query, batch(&["x"]));
        store.reserve(id, query);
        let outcome = store
            .take_next(id, Duration::ZERO)
            .expect("rows survive a repeated reserve");
        assert_eq!(outcome.attachment.unwrap(), b"x");
    }

    #[test]
    fn failed_query_fails_only_its_waiting_slots() {
        let store = ResultStore::default();
        let (query, other) = (
            FragmentInstanceId::from_halves(5, 0),
            FragmentInstanceId::from_halves(6, 0),
        );
        let (id, other_id) = (
            FragmentInstanceId::from_halves(5, 1),
            FragmentInstanceId::from_halves(6, 1),
        );
        store.reserve(id, query);
        store.reserve(other_id, other);
        store.fail_query(query, "merge exploded");
        let err = store.take_next(id, Duration::from_secs(5)).unwrap_err();
        assert!(err.contains("merge exploded"), "{err}");
        let err = store.take_next(other_id, Duration::ZERO).unwrap_err();
        assert!(err.contains("timed out"), "{err}");
    }

    #[test]
    fn a_query_that_shares_its_hi_half_with_another_keeps_its_slots() {
        let store = ResultStore::default();
        let id = |lo| FragmentInstanceId::from_halves(5, lo);
        let (query, twin) = (id(100), id(200));
        let (waiting, pending, drained) = (id(201), id(202), id(203));
        store.reserve(waiting, twin);
        insert(&store, pending, twin, batch(&["a"]));
        insert(&store, drained, twin, batch(&["b"]));
        store.take_next(drained, Duration::ZERO).unwrap();

        store.fail_query(query, "merge exploded");
        store.forget_delivered(query);
        assert!(!store.waits_for(query));
        assert!(store.waits_for(twin));
        assert_eq!(store.query_of(waiting), Some(twin));
        assert_eq!(store.query_of(id(101)), None);
        let rows = store.take_next(pending, Duration::ZERO).unwrap();
        assert_eq!(rows.attachment.unwrap(), b"a");
        assert!(store.take_next(drained, Duration::ZERO).unwrap().eos);
        let err = store.take_next(waiting, Duration::ZERO).unwrap_err();
        assert!(err.contains("timed out"), "{err}");
    }

    #[test]
    fn a_failure_wakes_a_blocked_poller_at_once() {
        let store = std::sync::Arc::new(ResultStore::default());
        let (query, id) = (
            FragmentInstanceId::from_halves(8, 0),
            FragmentInstanceId::from_halves(8, 1),
        );
        store.reserve(id, query);
        let waiting = store.clone();
        let poll = std::thread::spawn(move || {
            let started = std::time::Instant::now();
            (
                waiting.take_next(id, Duration::from_secs(5)),
                started.elapsed(),
            )
        });
        std::thread::sleep(Duration::from_millis(50));
        store.fail_query(query, "sender exploded");
        let (outcome, waited) = poll.join().unwrap();
        assert!(outcome.unwrap_err().contains("sender exploded"));
        assert!(waited < Duration::from_secs(2), "{waited:?}");
    }

    #[test]
    fn rows_after_a_failure_are_not_delivered() {
        let store = ResultStore::default();
        let (query, id) = (
            FragmentInstanceId::from_halves(9, 0),
            FragmentInstanceId::from_halves(9, 1),
        );
        store.reserve(id, query);
        store.fail_query(query, "merge exploded");
        insert(&store, id, query, batch(&["late"]));
        let err = store.take_next(id, Duration::ZERO).unwrap_err();
        assert!(err.contains("merge exploded"), "{err}");
    }
}
