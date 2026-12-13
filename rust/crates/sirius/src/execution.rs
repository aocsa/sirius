use crate::{ContextConfig, Execution, ExecutionError, Plan, SessionMetrics};
use sirius_sys::handles::execution as native;
use std::collections::BTreeMap;
use std::time::Duration;

/// A reusable engine on one owner thread. Only one session may be open per
/// process, including during initialization and teardown. Do not fork or use
/// another Sirius integration while the session is live.
///
/// The session and its execution stay on the calling thread. Send a
/// [`Cancellation`](crate::Cancellation) to another thread to interrupt a wait.
///
/// ```compile_fail
/// fn move_session(session: sirius::Session) {
///     std::thread::spawn(move || drop(session));
/// }
/// ```
pub struct Session(native::Session);

impl Session {
    /// Initialize a local session with `rank = 0` and `peers = &[]`. For
    /// distributed execution, open all ranks concurrently with the same list
    /// of exchange `host:port` addresses in rank order.
    ///
    /// # Errors
    /// Fails if a session is already open, peer settings are invalid or engine
    /// initialization fails. The configuration need not outlive this call.
    pub fn open(
        config: &ContextConfig,
        rank: u32,
        peers: &[String],
    ) -> Result<Self, ExecutionError> {
        native::Session::open(&config.inner, rank, peers).map(Self)
    }

    /// Prepare all rank-local plans as one query without starting it. Each edge
    /// maps partition indices to owner ranks. Plans and edges are borrowed only
    /// for this call. Use a strictly increasing query number in `1..(1 << 44)`
    /// shared across ranks, even after a failed prepare. Positive timeouts round
    /// up to whole milliseconds.
    ///
    /// The execution exclusively borrows this session until dropped or consumed
    /// by [`Execution::wait`]. Dropping a prepared execution discards it.
    ///
    /// # Errors
    /// Fails on invalid input, unsupported plans or native preparation failure.
    ///
    /// ```compile_fail
    /// # use sirius::{Session, Plan};
    /// # use std::{collections::BTreeMap, time::Duration};
    /// fn release_early(mut session: Session, plans: &[Plan]) {
    ///     let run = session.prepare(1, Duration::from_secs(5), plans, &BTreeMap::new()).unwrap();
    ///     drop(session); // still borrowed by run
    ///     run.wait().unwrap();
    /// }
    /// ```
    ///
    /// ```compile_fail
    /// fn repeat(run: sirius::Execution<'_>) {
    ///     run.wait().unwrap();
    ///     run.wait().unwrap(); // wait consumed run
    /// }
    /// ```
    pub fn prepare(
        &mut self,
        query: u64,
        timeout: Duration,
        plans: &[Plan],
        edges: &BTreeMap<u32, Vec<u32>>,
    ) -> Result<Execution<'_>, ExecutionError> {
        self.0.prepare(
            query,
            timeout,
            plans.iter().map(|plan| plan.0.native_plan()),
            edges,
        )
    }

    /// Inspect resource reuse and current allocation between queries.
    ///
    /// # Errors
    /// Returns an error if the engine cannot provide a snapshot.
    pub fn metrics(&self) -> Result<SessionMetrics, ExecutionError> {
        self.0.metrics()
    }
}

#[cfg(all(test, not(miri)))]
mod tests {
    use super::*;
    use crate::{Cancellation, ContextConfigBuilder, DataType, Field, PlanNode, Schema};

    #[test]
    fn cancellation_is_independent_and_shareable() {
        fn assert_send_sync_static<T: Send + Sync + 'static>() {}
        assert_send_sync_static::<Cancellation>();
    }

    #[test]
    fn invalid_peer_is_rejected_before_initialization() {
        let config = ContextConfigBuilder::new().unwrap().build().unwrap();
        let Err(error) = Session::open(&config, 0, &["bad\0peer".into()]) else {
            panic!("accepted a peer with an embedded NUL");
        };
        assert!(error.message.contains("NUL"));
        // Native rank validation runs before engine initialization. Check that
        // the failed call releases the Rust guard and preserves the diagnostic.
        for _ in 0..2 {
            let Err(error) = Session::open(&config, 1, &[]) else {
                panic!("accepted nonzero rank for local execution");
            };
            assert_eq!(error.status, sirius_sys::c_api::SIRIUS_INVALID_ARGUMENT);
            assert!(error.message.contains("rank"));
        }
    }

    #[test]
    #[ignore = "requires a GPU, SIRIUS_CONFIG and SIRIUS_PARQUET with nullable id: Int64"]
    fn reuse_after_drop_and_wait() -> Result<(), Box<dyn std::error::Error>> {
        let config =
            ContextConfigBuilder::from_yaml(std::env::var_os("SIRIUS_CONFIG").unwrap())?.build()?;
        let schema = Schema::new(&[Field {
            name: "id",
            data_type: DataType::Int64,
            nullable: true,
        }])?;
        let scan = PlanNode::scan_parquet(std::env::var_os("SIRIUS_PARQUET").unwrap(), &schema)?;
        let plans = [Plan::from_root(&scan)?];
        let mut session = Session::open(&config, 0, &[])?;
        assert!(Session::open(&config, 0, &[]).is_err());
        let timeout = Duration::from_secs(60);
        let edges = BTreeMap::new();
        let first = session.prepare(1, timeout, &plans, &edges)?;
        let stale = first.cancellation()?;
        drop(first);
        assert_eq!(session.metrics()?.active_queries, 0);

        let cancelled = session.prepare(2, timeout, &plans, &edges)?;
        let cancel = cancelled.cancellation()?;
        std::thread::spawn(move || cancel.cancel())
            .join()
            .unwrap()?;
        assert!(cancelled.wait().is_err());
        assert_eq!(session.metrics()?.active_queries, 0);

        let second = session.prepare(3, timeout, &plans, &edges)?;
        std::thread::spawn(move || stale.cancel()).join().unwrap()?;
        let reader = second.wait()?.expect("local result");
        let before = session.metrics()?;
        let third = session.prepare(4, timeout, &plans, &edges)?;
        drop(plans);
        let another = third.wait()?.expect("local result");
        let after = session.metrics()?;
        assert_eq!(before.engine_id, after.engine_id);
        assert_eq!(before.pool_id, after.pool_id);
        assert_eq!(after.active_queries, 0);
        drop(session);
        let rows = |reader: arrow_array::ffi_stream::RecordBatchStreamReader| {
            reader.map(|batch| batch.unwrap().num_rows()).sum::<usize>()
        };
        assert_eq!(rows(reader), rows(another));
        Ok(())
    }
}
