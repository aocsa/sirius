//! Single-owner execution over the public C ABI. Only cancellation is thread-safe.

use super::{ConfigHandle, Error, checked, factory, plan::Plan};
use crate::c_api;
use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::{RecordBatchIterator, RecordBatchReader};
use std::collections::BTreeMap;
use std::ffi::CString;
use std::marker::PhantomData;
use std::ptr::{self, NonNull};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

fn invalid(message: &str) -> Error {
    Error {
        status: c_api::SIRIUS_INVALID_ARGUMENT,
        message: message.into(),
    }
}

fn timeout_ms(timeout: Duration) -> Result<u64, Error> {
    if timeout.is_zero() {
        return Err(invalid("execution timeout must be positive"));
    }
    u64::try_from(timeout.as_nanos().div_ceil(1_000_000))
        .map_err(|_| invalid("execution timeout exceeds u64 milliseconds"))
}

static ENGINE_ACTIVE: AtomicBool = AtomicBool::new(false);

struct EngineGuard;

impl EngineGuard {
    fn acquire() -> Result<Self, Error> {
        ENGINE_ACTIVE
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .map(|_| Self)
            .map_err(|_| invalid("a Sirius session is already active in this process"))
    }
}

impl Drop for EngineGuard {
    fn drop(&mut self) {
        ENGINE_ACTIVE.store(false, Ordering::Release);
    }
}

/// A single-threaded engine, connection and optional fixed exchange.
pub struct Session {
    raw: NonNull<c_api::SiriusSession>,
    guard: Rc<EngineGuard>,
}

/// A snapshot of the session's process-local resources.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SessionMetrics {
    /// Engine identity, not an address.
    pub engine_id: u64,
    /// Memory pool identity.
    pub pool_id: u64,
    /// Exchange identity.
    pub exchange_id: u64,
    /// Current allocation in bytes.
    pub allocated_bytes: u64,
    /// Number of active queries.
    pub active_queries: u64,
    /// Cumulative payload sent to peers by retired queries.
    pub peer_bytes: u64,
}

impl Session {
    /// Open one engine. Use rank zero and empty peers for local execution.
    /// Do not overlap a session with other Sirius integrations or fork while live.
    pub fn open(config: &ConfigHandle, rank: u32, peers: &[String]) -> Result<Self, Error> {
        let names = peers
            .iter()
            .map(|peer| CString::new(peer.as_str()).map_err(|_| invalid("peer contains NUL")))
            .collect::<Result<Vec<_>, _>>()?;
        let peers: Vec<_> = names.iter().map(|name| name.as_ptr()).collect();
        let guard = Rc::new(EngineGuard::acquire()?);
        // SAFETY: config, names and the pointer array live through the call.
        // The guard covers initialization, rollback and final destruction.
        let raw = factory(|out, error| unsafe {
            c_api::sirius_session_open(
                config.0.as_ptr(),
                rank,
                peers.as_ptr(),
                peers.len(),
                out,
                error,
            )
        })?;
        Ok(Self { raw, guard })
    }

    /// Prepare one query, retaining its plans and copying partition owners.
    pub fn prepare<'p>(
        &mut self,
        query: u64,
        timeout: Duration,
        plans: impl IntoIterator<Item = &'p Plan>,
        edges: &BTreeMap<u32, Vec<u32>>,
    ) -> Result<Execution<'_>, Error> {
        let timeout = timeout_ms(timeout)?;
        let plans: Vec<_> = plans
            .into_iter()
            .map(|p| p.0.as_ptr().cast_const())
            .collect();
        let edges: Vec<_> = edges
            .iter()
            .map(|(&edge, ranks)| c_api::sirius_edge_binding {
                edge,
                ranks: ranks.as_ptr(),
                count: ranks.len(),
            })
            .collect();
        // SAFETY: the session is exclusively borrowed. The plans, rank slices
        // and both arrays are valid until the native call retains/copies them.
        let raw = factory(|out, error| unsafe {
            c_api::sirius_session_prepare(
                self.raw.as_ptr(),
                query,
                timeout,
                plans.as_ptr(),
                plans.len(),
                edges.as_ptr(),
                edges.len(),
                out,
                error,
            )
        })?;
        Ok(Execution {
            raw,
            _session: PhantomData,
            _guard: self.guard.clone(),
        })
    }

    /// Snapshot native resource identities and activity.
    pub fn metrics(&self) -> Result<SessionMetrics, Error> {
        let mut metrics = SessionMetrics::default();
        // SAFETY: self keeps the session alive; every output is distinct and writable.
        checked(|error| unsafe {
            c_api::sirius_session_metrics(
                self.raw.as_ptr(),
                &mut metrics.engine_id,
                &mut metrics.pool_id,
                &mut metrics.exchange_id,
                &mut metrics.allocated_bytes,
                &mut metrics.active_queries,
                &mut metrics.peer_bytes,
                error,
            )
        })?;
        Ok(metrics)
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // SAFETY: the unique owner destroys the session before releasing its guard.
        unsafe { c_api::sirius_session_destroy(self.raw.as_ptr()) }
    }
}

/// One prepared query. Drop without waiting to discard it without starting it.
/// Neither the session nor the execution can move to another thread.
pub struct Execution<'session> {
    raw: NonNull<c_api::SiriusExecution>,
    _session: PhantomData<&'session mut Session>,
    // Native executions retain the engine. Even mem::forget must not allow
    // opening a second engine while a leaked execution keeps the first alive.
    _guard: Rc<EngineGuard>,
}

impl Execution<'_> {
    /// Get an independent handle before entering the blocking [`Self::wait`].
    ///
    /// # Errors
    /// Returns the native error if the cancellation handle cannot be created.
    pub fn cancellation(&self) -> Result<Cancellation, Error> {
        // SAFETY: self is live on the owner thread, and factory owns both outputs.
        let raw = factory(|out, error| unsafe {
            c_api::sirius_execution_cancellation(self.raw.as_ptr(), out, error)
        })?;
        Ok(Cancellation(Mutex::new(CancelHandle(raw))))
    }

    /// Start once and block until completion. A non-output rank gets `None`.
    /// The reader owns all materialized batches, not a running query. The
    /// batches can outlive both the reader and the session.
    ///
    /// # Errors
    /// Returns the native error on execution or export failure, or an internal
    /// error if Arrow cannot import the schema or any batch.
    pub fn wait(self) -> Result<Option<RecordBatchStreamReader>, Error> {
        let mut out = ptr::null_mut();
        // SAFETY: consuming self guarantees exclusive, one-shot use. The result
        // slot is writable and, unlike an ordinary factory, may stay null.
        checked(|error| unsafe {
            c_api::sirius_execution_wait(self.raw.as_ptr(), &mut out, error)
        })?;
        NonNull::new(out)
            .map(|raw| Materialized(raw).export())
            .transpose()
    }
}

impl Drop for Execution<'_> {
    fn drop(&mut self) {
        // SAFETY: this owner releases the execution exactly once, including on error.
        unsafe { c_api::sirius_execution_destroy(self.raw.as_ptr()) }
    }
}

struct Materialized(NonNull<c_api::SiriusResult>);

impl Materialized {
    fn export(self) -> Result<RecordBatchStreamReader, Error> {
        let mut stream = FFI_ArrowArrayStream::empty();
        // SAFETY: Arrow's repr(C) stream supplies real, empty storage for the
        // opaque C declaration. Export transfers ownership to its callbacks.
        checked(|error| unsafe {
            c_api::sirius_result_export_arrow(
                self.0.as_ptr(),
                ptr::from_mut(&mut stream).cast(),
                error,
            )
        })?;
        owned_reader(stream)
    }
}

fn owned_reader(stream: FFI_ArrowArrayStream) -> Result<RecordBatchStreamReader, Error> {
    // The native stream can consult the connection, but Arrow's reader is Send.
    // Drain and release that stream on the owner thread, before the session can
    // run another query. Only the independently owned batch buffers escape.
    RecordBatchStreamReader::try_new(stream)
        .and_then(|reader| {
            let schema = reader.schema();
            let batches = reader.collect::<Result<Vec<_>, _>>()?;
            let owned = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
            RecordBatchStreamReader::try_new(FFI_ArrowArrayStream::new(Box::new(owned)))
        })
        .map_err(|error| Error {
            status: c_api::SIRIUS_INTERNAL_ERROR,
            message: error.to_string(),
        })
}

impl Drop for Materialized {
    fn drop(&mut self) {
        // SAFETY: the result handle remains ours even after exporting its data.
        unsafe { c_api::sirius_result_destroy(self.0.as_ptr()) }
    }
}

/// A thread-safe cancellation request for exactly one execution. It may outlive
/// that execution and will never target a later query. Share it via `Arc`.
pub struct Cancellation(Mutex<CancelHandle>);

struct CancelHandle(NonNull<c_api::SiriusCancellation>);

// SAFETY: the independent cancellation handle permits use and destruction off
// the owner thread. The enclosing mutex serializes requests on the same handle.
unsafe impl Send for CancelHandle {}

impl Cancellation {
    /// Request cancellation, including while another thread is waiting.
    ///
    /// # Errors
    /// Returns the native error if the request fails.
    pub fn cancel(&self) -> Result<(), Error> {
        let handle = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        // SAFETY: the borrow prevents destruction, and the lock excludes other calls.
        checked(|error| unsafe { c_api::sirius_cancellation_cancel(handle.0.as_ptr(), error) })
    }
}

impl Drop for CancelHandle {
    fn drop(&mut self) {
        // SAFETY: exclusive destruction cannot overlap any borrow through Cancellation.
        unsafe { c_api::sirius_cancellation_destroy(self.0.as_ptr()) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reader_preserves_empty_schema_and_detaches_batches() {
        let batch = arrow_array::record_batch!(("id", Int64, [Some(1), None])).unwrap();
        for batches in [vec![], vec![batch.clone(), batch.clone()]] {
            let source =
                RecordBatchIterator::new(batches.clone().into_iter().map(Ok), batch.schema());
            let reader = owned_reader(FFI_ArrowArrayStream::new(Box::new(source))).unwrap();
            assert_eq!(reader.schema(), batch.schema());
            let actual = std::thread::spawn(move || reader.collect::<Result<Vec<_>, _>>())
                .join()
                .unwrap()
                .unwrap();
            assert_eq!(actual, batches);
        }
        assert!(owned_reader(FFI_ArrowArrayStream::empty()).is_err());
    }

    #[test]
    fn timeouts_round_up_without_wrapping() {
        assert_eq!(timeout_ms(Duration::from_nanos(1)).unwrap(), 1);
        assert_eq!(timeout_ms(Duration::from_micros(1001)).unwrap(), 2);
        assert_eq!(
            timeout_ms(Duration::from_millis(u64::MAX)).unwrap(),
            u64::MAX
        );
        assert!(timeout_ms(Duration::ZERO).is_err());
        assert!(timeout_ms(Duration::MAX).is_err());
    }

    #[test]
    fn guard_excludes_other_threads_until_last_owner_drops() {
        let guard = Rc::new(EngineGuard::acquire().unwrap());
        let execution = guard.clone();
        drop(guard);
        std::thread::spawn(|| assert!(EngineGuard::acquire().is_err()))
            .join()
            .unwrap();
        drop(execution);
        EngineGuard::acquire().unwrap();
    }
}
