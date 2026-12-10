//! Bindings to the existing Sirius C++ FFI for execution and object stores.
//!
//! This API remains supported while the public C API gains execution support.
//! It requires a C++20 compiler and a matching Sirius C++ toolchain.
//! Use `sirius` for the public C ABI configuration API.
//!
//! Two entry points:
//!
//! * [`SiriusContext`] — an initialized engine, constructed from defaults or a
//!   YAML config file, able to execute a whole Substrait plan in one call.
//! * [`Fragment`] — one plan fragment of a multi-fragment query, for driving a
//!   distributed plan a piece at a time.

// Retain this dependency so its native library link directives reach consumers.
use sirius_sys as _;

/// Low-level C++ bridge, including object-store configuration.
pub mod bridge;
pub use bridge::{
    Context, ExchangeMode, ObjectStoreConfig, ObjectStoreConfigArgs, SigningMode, Transport,
    drop_object_store_prefix, make_context, make_context_from_config,
    make_context_from_config_with_object_store, make_object_store_config,
    object_store_config_for_uri,
};

use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::SchemaRef;
use cxx::{Exception, UniquePtr, let_cxx_string};

/// The C++ context of one engine.
struct ContextPtr(UniquePtr<bridge::Context>);

// SAFETY: the C++ `Context` has no thread affinity. Its header lets `build()`, `run()` and
// `execute_substrait` be called from several threads, and lets the engine be torn down on the
// thread that releases a result stream. Every use of this pointer goes through the lock of
// its `Engine`, so one thread at a time is inside the C++ object.
unsafe impl Send for ContextPtr {}

/// The C++ fragment behind a [`Fragment`].
struct FragmentPtr(UniquePtr<bridge::Fragment>);

// SAFETY: the C++ `Fragment` has no thread affinity: `run()` and destruction may happen on a
// thread other than `build()`'s. Every call into it, its destruction included, runs under the
// lock of its `Engine`, except `run()` and `wait()`: the C++ class lets a fragment run beside
// the calls of its context and of the context's other fragments, and `&mut self` keeps the
// fragment itself one thread's.
unsafe impl Send for FragmentPtr {}

/// One engine: the C++ context, and the lock that serializes every call into it and into the
/// fragments made from it.
///
/// One thread at a time enters the C++ context and its fragments, for every call but the
/// three that block on a run. That is what makes [`Fragment`] `Send` and [`SiriusContext`]
/// `Send + Sync`.
///
/// Invariant: no safe item returns a reference to, a `Pin` of, or a raw pointer to the guarded
/// `bridge::Context` or `bridge::Fragment`, and every C++ entry of a guarded object, its
/// destruction included, goes through this lock. The exceptions are [`Fragment::run`],
/// [`Fragment::wait`] and [`StageRun::run`], which block until a run is over: a fragment that
/// reads an exchange waits there for a fragment that is built and started after it, and a
/// cancel must reach a run in progress, so they cannot hold the lock. The raw items
/// re-exported from [`bridge`] reach only contexts the caller creates, which are not `Send`.
struct Engine {
    context: Mutex<ContextPtr>,
}

impl Engine {
    fn shared(context: UniquePtr<bridge::Context>) -> Arc<Self> {
        Arc::new(Self {
            context: Mutex::new(ContextPtr(context)),
        })
    }

    /// Enter the engine. A poisoned lock is entered anyway: it guards a pointer, and a panic
    /// in Rust leaves no C++ invariant broken.
    fn lock(&self) -> MutexGuard<'_, ContextPtr> {
        self.context.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        let mut context = self.lock();
        context.0 = UniquePtr::null();
    }
}

/// An initialized Sirius engine context.
///
/// Constructing one brings up the engine (GPU resources included). The engine is torn down
/// when the context and every [`Fragment`] made from it have been dropped.
///
/// Bring-up is fallible: GPU initialization or parsing a config file can fail,
/// surfaced here as a [`cxx::Exception`].
///
/// The engine keeps process-global GPU state, so it currently supports a single
/// live context per process; constructing or holding more than one concurrently
/// is unsupported and is not prevented by a runtime check. A fragment that outlives
/// its context counts as a live context.
///
/// A context can be shared between threads. Calls into one engine, from the context or
/// from its fragments, currently run one at a time: a call waits while another is in progress.
/// [`Fragment::run`], [`Fragment::wait`] and [`StageRun::run`] are the exceptions. That is a
/// limitation of this version of the binding, not a guarantee of its API.
pub struct SiriusContext {
    engine: Arc<Engine>,
}

/// Fully materialized output of one Substrait execution.
pub struct SubstraitResult {
    /// Arrow schema reported by the result stream, also available for empty results.
    pub schema: SchemaRef,
    /// Eagerly collected output batches.
    pub batches: Vec<RecordBatch>,
}

impl SiriusContext {
    /// Bring up a new, initialized Sirius engine context configured from
    /// built-in defaults.
    pub fn new() -> Result<Self, Exception> {
        Ok(Self {
            engine: Engine::shared(bridge::make_context()?),
        })
    }

    /// Bring up a new, initialized Sirius engine context configured from the
    /// YAML config file at `path`.
    pub fn from_config_file(path: &Path) -> Result<Self, Exception> {
        // cxx passes the path to the C++ `const std::string&` parameter; build
        // one from the (lossy) UTF-8 form of the platform path.
        let_cxx_string!(config_path = path.to_string_lossy().as_ref());
        Ok(Self {
            engine: Engine::shared(bridge::make_context_from_config(&config_path)?),
        })
    }

    /// Bring up a host-planned context that is worker `worker` of a fixed world of engines.
    /// `peers` is every worker's exchange listener as `host:port`, in worker order, the same on
    /// every worker. With two or more peers this connects to all of them before it returns, so
    /// start every worker's context together.
    pub fn with_exchange(
        path: Option<&Path>,
        peers: &[String],
        worker: u32,
    ) -> Result<Self, Exception> {
        let_cxx_string!(
            config_path = path
                .map(|p| p.to_string_lossy().into_owned())
                .unwrap_or_default()
        );
        let_cxx_string!(peer_list = peers.join(","));
        Ok(Self {
            engine: Engine::shared(bridge::make_context_with_exchange(
                &config_path,
                &peer_list,
                worker,
            )?),
        })
    }

    /// Execute a serialized Substrait plan on the GPU and return the result rows.
    ///
    /// `plan` is the protobuf-encoded `substrait::Plan`; its reads must be
    /// resolvable by the embedded DuckDB used for lowering (e.g. `local_files`
    /// parquet reads), and every operator must be one the GPU engine supports —
    /// there is no CPU fallback here, so an unsupported plan returns an error.
    ///
    /// The result is collected eagerly into owned [`RecordBatch`]es. DuckDB's
    /// Arrow stream converts each batch using this context's client state, so the
    /// stream is drained while the context is alive; the returned batches own
    /// their buffers and are independent of the context's lifetime.
    pub fn execute_substrait(&self, plan: &[u8]) -> Result<Vec<RecordBatch>, SiriusError> {
        Ok(self.execute_substrait_result(plan)?.batches)
    }

    /// Execute a serialized Substrait plan and retain its Arrow schema for empty results.
    pub fn execute_substrait_result(&self, plan: &[u8]) -> Result<SubstraitResult, SiriusError> {
        // The engine writes a self-owning Arrow C Data Interface stream into
        // `stream`; the FFI takes its address as an integer (a `uintptr_t`).
        let mut stream = FFI_ArrowArrayStream::empty();
        let out_stream_addr = std::ptr::addr_of_mut!(stream) as usize;
        let_cxx_string!(plan = plan);
        let mut context = self.engine.lock();
        // SAFETY: `out_stream_addr` is the address of `stream`, a live, writable
        // `FFI_ArrowArrayStream` owned by this stack frame for the call's duration.
        unsafe {
            context
                .0
                .pin_mut()
                .execute_substrait(&plan, out_stream_addr)
                .map_err(SiriusError::Engine)?;
        }
        // Drained under the engine's lock: the conversion dereferences the context.
        collect_arrow_stream(stream)
    }

    /// Create a [`Fragment`] on this context's engine.
    pub fn fragment(&self) -> Result<Fragment, SiriusError> {
        let mut context = self.engine.lock();
        // SAFETY: the fragment below holds a share of the engine, so the C++ context outlives
        // the C++ fragment.
        let inner =
            unsafe { bridge::make_fragment(context.0.pin_mut()) }.map_err(SiriusError::Engine)?;
        drop(context);
        Ok(Fragment {
            inner: FragmentPtr(inner),
            engine: Arc::clone(&self.engine),
        })
    }

    /// Stops query group `query` on this context (see [`Fragment::set_query_group`]) with
    /// `reason`: each of its fragments ends, and its [`wait`](Fragment::wait) reports `reason`.
    /// With `normal_end` the host has what it needed: a fragment this stops is cancelled, not
    /// failed. Without it the exchange query of that number also fails on every worker. A query
    /// with no fragment here yet is recorded as ended, and its fragments are refused.
    pub fn cancel_query(
        &self,
        query: u64,
        reason: &str,
        normal_end: bool,
    ) -> Result<(), SiriusError> {
        let_cxx_string!(reason = reason);
        let context = self.engine.lock();
        context
            .0
            .cancel_query(query, &reason, normal_end)
            .map_err(SiriusError::Engine)
    }

    /// A run of the stages that the stage folder `stage_dir` states for worker `worker`, this
    /// context's worker on the exchange: the typed-plan path, which runs the host's plans as
    /// stated instead of translating them to Substrait. `execution_id` names the query, the
    /// same on every worker, and `timeout_ms`, when not zero, is its deadline. Nothing runs
    /// before [`StageRun::run`], which may be called on another thread.
    pub fn stage_run(
        &self,
        stage_dir: &Path,
        worker: u32,
        execution_id: &str,
        timeout_ms: u64,
    ) -> StageRun {
        StageRun {
            engine: Arc::clone(&self.engine),
            stage_dir: stage_dir.to_string_lossy().into_owned(),
            worker,
            execution_id: execution_id.to_string(),
            timeout_ms,
        }
    }

    /// Stops the execution that a [`StageRun`] runs, or will run, under `execution_id`, with
    /// `reason`. With `normal_end` the host has what it needed: the run returns no rows and no
    /// error. Without it the execution also fails on every worker.
    pub fn cancel_execution(
        &self,
        execution_id: &str,
        reason: &str,
        normal_end: bool,
    ) -> Result<(), SiriusError> {
        let_cxx_string!(execution_id = execution_id);
        let_cxx_string!(reason = reason);
        let context = self.engine.lock();
        context
            .0
            .cancel_execution(&execution_id, &reason, normal_end)
            .map_err(SiriusError::Engine)
    }

    /// The host has finished with exchange query `query` on this worker, whether it succeeded or
    /// was aborted: waits (up to a minute) for the batches this worker sent for it, then drops what
    /// the exchange keeps for the query and whatever still arrives for it. Call it once every
    /// fragment of the query on this worker has run; no fragment's own end does this.
    pub fn end_exchange_query(&self, query: u64) -> Result<(), SiriusError> {
        let mut context = self.engine.lock();
        context
            .0
            .pin_mut()
            .end_exchange_query(query)
            .map_err(SiriusError::Engine)
    }

    /// Fail exchange query `query` on every worker with `reason`, so a fragment of it fails
    /// instead of waiting for rows. A fragment whose `run` fails does this itself.
    pub fn abort_exchange_query(&self, query: u64, reason: &str) -> Result<(), SiriusError> {
        let_cxx_string!(reason = reason);
        let mut context = self.engine.lock();
        context
            .0
            .pin_mut()
            .abort_exchange_query(query, &reason)
            .map_err(SiriusError::Engine)
    }
}

/// Collect a result stream. Call it under the engine's lock.
fn collect_arrow_stream(stream: FFI_ArrowArrayStream) -> Result<SubstraitResult, SiriusError> {
    let reader = RecordBatchStreamReader::try_new(stream).map_err(SiriusError::Arrow)?;
    let schema = reader.schema();
    let batches = reader
        .collect::<Result<Vec<_>, _>>()
        .map_err(SiriusError::Arrow)?;
    Ok(SubstraitResult { schema, batches })
}

/// One run of a worker's stages, made by [`SiriusContext::stage_run`]. It keeps its engine
/// alive, so it may outlive its [`SiriusContext`] and run on another thread.
pub struct StageRun {
    engine: Arc<Engine>,
    stage_dir: String,
    worker: u32,
    execution_id: String,
    timeout_ms: u64,
}

impl StageRun {
    /// Runs the stages and blocks until the execution is over. The rows of the query's output
    /// when this worker has it; `None` on a worker without it, and when
    /// [`SiriusContext::cancel_execution`] ended the execution normally.
    pub fn run(self) -> Result<Option<SubstraitResult>, SiriusError> {
        let mut stream = FFI_ArrowArrayStream::empty();
        let out_stream_addr = std::ptr::addr_of_mut!(stream) as usize;
        let_cxx_string!(stage_dir = self.stage_dir);
        let_cxx_string!(execution_id = self.execution_id);
        let context: *const bridge::Context = {
            let context = self.engine.lock();
            context.0.as_ref().expect("the context is initialized")
        };
        // SAFETY: `self.engine` keeps the C++ context alive at this address until this call
        // returns. C++ documents `Context::run_stages` as thread-safe, so it runs beside the
        // calls that hold the engine's lock; held here, the lock would keep
        // `cancel_execution` out for the whole run. `out_stream_addr` is the address of
        // `stream`, a live, writable `FFI_ArrowArrayStream` owned by this stack frame for the
        // call's duration.
        let wrote = unsafe {
            (*context)
                .run_stages(
                    &stage_dir,
                    self.worker,
                    &execution_id,
                    self.timeout_ms,
                    out_stream_addr,
                )
                .map_err(SiriusError::Engine)?
        };
        if !wrote {
            return Ok(None);
        }
        // Drained under the engine's lock: the conversion dereferences the context.
        let _engine = self.engine.lock();
        collect_arrow_stream(stream).map(Some)
    }
}

/// Name of the view a plan reads to consume input stream `stream_id`: [`Fragment::build`]
/// creates it, and the plan names it where a file scan would otherwise appear.
pub fn stream_view_name(stream_id: u64) -> String {
    bridge::stream_view_name(stream_id)
        .to_string_lossy()
        .into_owned()
}

/// One plan fragment of a multi-fragment query, running on the engine of the
/// [`SiriusContext`] it was made from.
///
/// A fragment is either intermediate (it declares output streams) or a result fragment (no
/// output stream; it produces Arrow). Both kinds may declare input streams that other
/// fragments feed. Usage order: declare inputs and outputs, [`build`](Self::build),
/// [`relay_from`](Self::relay_from) every sender, [`run`](Self::run), then drain through
/// another fragment's `relay_from` or through [`result_to_arrow`](Self::result_to_arrow).
/// A fragment on a context from [`SiriusContext::with_exchange`] can instead read its inputs
/// from, and send its output to, the engine's exchange between workers.
/// `sirius::ffi::Fragment` in `include/sirius/ffi.hpp` holds the contract of each call; a
/// C++ exception is returned as an error.
///
/// A fragment keeps its engine alive, so it may outlive its [`SiriusContext`], and it can be
/// moved to another thread. Calls into one engine currently run one at a time, except
/// [`run`](Self::run) and [`wait`](Self::wait): any other call, or the drop of a fragment, waits
/// while another such call of that engine is in progress. That is a limitation of this version
/// of the binding, not a guarantee of its API.
pub struct Fragment {
    inner: FragmentPtr,
    engine: Arc<Engine>,
}

impl Fragment {
    /// Declare one column of input stream `stream_id`, in plan order. `ty` is a DuckDB type
    /// name (`BIGINT`, `DECIMAL(15,2)`, `DATE`, …). Fails after `build`.
    pub fn declare_input_column(
        &mut self,
        stream_id: u64,
        name: &str,
        ty: &str,
    ) -> Result<(), SiriusError> {
        let_cxx_string!(name = name);
        let_cxx_string!(ty = ty);
        let _engine = self.engine.lock();
        self.inner
            .0
            .pin_mut()
            .declare_input_column(stream_id, &name, &ty)
            .map_err(SiriusError::Engine)
    }

    /// Declare a sender that must close input stream `stream_id` before it ends. With none
    /// declared the stream expects the single sender 0. Fails after `build`.
    pub fn declare_input_sender(
        &mut self,
        stream_id: u64,
        sender_id: u32,
    ) -> Result<(), SiriusError> {
        let _engine = self.engine.lock();
        self.inner
            .0
            .pin_mut()
            .declare_input_sender(stream_id, sender_id)
            .map_err(SiriusError::Engine)
    }

    /// Declare the row count of input stream `stream_id`, summed over its senders, so the
    /// optimizer can pick a join's build side. Fails after `build`.
    pub fn declare_input_cardinality(
        &mut self,
        stream_id: u64,
        rows: u64,
    ) -> Result<(), SiriusError> {
        let _engine = self.engine.lock();
        self.inner
            .0
            .pin_mut()
            .declare_input_cardinality(stream_id, rows)
            .map_err(SiriusError::Engine)
    }

    /// Declare an output stream. A fragment with no output stream is a result fragment; two
    /// or more need a partitioning. Fails after `build` or on a duplicate id.
    pub fn declare_output(&mut self, stream_id: u64) -> Result<(), SiriusError> {
        let _engine = self.engine.lock();
        self.inner
            .0
            .pin_mut()
            .declare_output(stream_id)
            .map_err(SiriusError::Engine)
    }

    /// Every declared output receives the full fragment output.
    pub fn declare_output_broadcast(&mut self) -> Result<(), SiriusError> {
        let _engine = self.engine.lock();
        self.inner
            .0
            .pin_mut()
            .declare_output_broadcast()
            .map_err(SiriusError::Engine)
    }

    /// Declare one hash-partition key column of a multi-output fragment. Call once per key,
    /// in partition-expression order.
    pub fn declare_output_hash_key(&mut self, column_index: u32) -> Result<(), SiriusError> {
        let _engine = self.engine.lock();
        self.inner
            .0
            .pin_mut()
            .declare_output_hash_key(column_index)
            .map_err(SiriusError::Engine)
    }

    /// The number of the query this fragment is part of, for its exchange edges: the same for
    /// every fragment of the query on every worker, from 1 to 2^44 - 1. The context must come from
    /// [`SiriusContext::with_exchange`].
    pub fn set_exchange_query(&mut self, query: u64) -> Result<(), SiriusError> {
        let _engine = self.engine.lock();
        self.inner
            .0
            .pin_mut()
            .set_exchange_query(query)
            .map_err(SiriusError::Engine)
    }

    /// The fragment's run is a member of its query's group on this context: the fragments of
    /// one host query, which share one admission permit, one cancel, one deadline and one first
    /// failure. The group's number is that of [`set_exchange_query`](Self::set_exchange_query).
    /// `expected_members` fragments join it, and it stops `timeout_ms` after its first member
    /// started (0: never). Every fragment of the query states the same two values.
    pub fn set_query_group(
        &mut self,
        expected_members: u32,
        timeout_ms: u64,
    ) -> Result<(), SiriusError> {
        let _engine = self.engine.lock();
        self.inner
            .0
            .pin_mut()
            .set_query_group(expected_members, timeout_ms)
            .map_err(SiriusError::Engine)
    }

    /// Read input stream `stream_id` (its columns declared with
    /// [`declare_input_column`](Self::declare_input_column)) from exchange `exchange_id` of the
    /// fragment's query, which `sender_count` workers send on. `run` waits for all of them.
    pub fn declare_exchange_input(
        &mut self,
        stream_id: u64,
        exchange_id: u32,
        sender_count: u32,
    ) -> Result<(), SiriusError> {
        let _engine = self.engine.lock();
        self.inner
            .0
            .pin_mut()
            .declare_exchange_input(stream_id, exchange_id, sender_count)
            .map_err(SiriusError::Engine)
    }

    /// Send the fragment's output through exchange `exchange_id` of its query instead of to
    /// output streams. `kHash` sends part `i` of a hash split on `key_columns` to
    /// `target_workers[i]`, `kBroadcast` every row to every worker of `target_workers` (empty means
    /// every worker, for both), and `kGather` every row to the one worker in `target_workers`.
    pub fn declare_exchange_output(
        &mut self,
        exchange_id: u32,
        mode: ExchangeMode,
        key_columns: &[u32],
        target_workers: &[u32],
    ) -> Result<(), SiriusError> {
        let to_cxx = |values: &[u32]| {
            let mut out = cxx::CxxVector::<u32>::new();
            for value in values {
                out.pin_mut().push(*value);
            }
            out
        };
        let key_columns = to_cxx(key_columns);
        let target_workers = to_cxx(target_workers);
        let _engine = self.engine.lock();
        self.inner
            .0
            .pin_mut()
            .declare_exchange_output(exchange_id, mode, &key_columns, &target_workers)
            .map_err(SiriusError::Engine)
    }

    /// Lower and plan the protobuf-encoded `substrait::Plan` against the declared streams. A
    /// failed build leaves the fragment unbuilt, so it may be called again.
    pub fn build(&mut self, substrait_plan: &[u8]) -> Result<(), SiriusError> {
        let_cxx_string!(plan = substrait_plan);
        let _engine = self.engine.lock();
        self.inner
            .0
            .pin_mut()
            .build(&plan)
            .map_err(SiriusError::Engine)
    }

    /// Move every batch parked on `source`'s output stream `source_stream_id` into this
    /// fragment's input stream `input_stream_id`, then close `sender_id` on it. Call it after
    /// `source.run()` and before `self.run()`. Returns the number of batches moved.
    ///
    /// A source made from another context is refused with [`SiriusError::InvalidInput`]
    /// before the engine is entered.
    ///
    /// The engine checks the fragments and the streams before it moves a batch, but not whether
    /// this fragment's input has already ended. An ended input refuses the batch after it has
    /// left `source`: the call returns an error and that batch is not returned to the source.
    ///
    /// A relay is not rolled back on error. Batches already accepted by this input stay there,
    /// and retrying does not rewind the source. The source has still run and this fragment is
    /// still built; an error does not guarantee that the sender was closed.
    pub fn relay_from(
        &mut self,
        source: &mut Fragment,
        source_stream_id: u64,
        input_stream_id: u64,
        sender_id: u32,
    ) -> Result<usize, SiriusError> {
        if !Arc::ptr_eq(&self.engine, &source.engine) {
            return Err(SiriusError::InvalidInput(
                "relay_from: the source fragment belongs to another context".to_owned(),
            ));
        }
        let _engine = self.engine.lock();
        self.inner
            .0
            .pin_mut()
            .relay_from(
                source.inner.0.pin_mut(),
                source_stream_id,
                input_stream_id,
                sender_id,
            )
            .map_err(SiriusError::Engine)
    }

    /// Close sender `sender_id` on input stream `stream_id`: the end-of-stream of a sender
    /// that is not relayed from a local fragment.
    pub fn close_input(&mut self, stream_id: u64, sender_id: u32) -> Result<(), SiriusError> {
        let _engine = self.engine.lock();
        self.inner
            .0
            .pin_mut()
            .close_input(stream_id, sender_id)
            .map_err(SiriusError::Engine)
    }

    /// Start the fragment's run on a thread of the engine and return: it waits neither for
    /// admission nor for rows.
    pub fn start(&mut self) -> Result<(), SiriusError> {
        let _engine = self.engine.lock();
        self.inner.0.pin_mut().start().map_err(SiriusError::Engine)
    }

    /// Block until the run that [`start`](Self::start) began is over. `Ok(false)`: it was
    /// cancelled because the host ended its query normally. An error is the run's failure, or
    /// the cause that stopped its query group.
    pub fn wait(&mut self) -> Result<bool, SiriusError> {
        // Not under the engine's lock: see `Engine`.
        self.inner.0.pin_mut().wait().map_err(SiriusError::Engine)
    }

    /// Execute the fragment and block until its pipelines finish. Every input must be closed
    /// first, except one read from the exchange. Runs once; after a failure, build a new
    /// fragment.
    pub fn run(&mut self) -> Result<(), SiriusError> {
        // Not under the engine's lock: see `Engine`.
        self.inner.0.pin_mut().run().map_err(SiriusError::Engine)
    }

    /// The rows of a result fragment after a successful `run`, collected eagerly. Callable
    /// once; fails on an intermediate fragment.
    pub fn result_to_arrow(&mut self) -> Result<SubstraitResult, SiriusError> {
        let mut stream = FFI_ArrowArrayStream::empty();
        let out_stream_addr = std::ptr::addr_of_mut!(stream) as usize;
        let _engine = self.engine.lock();
        // SAFETY: `out_stream_addr` is the address of `stream`, a live, writable
        // `FFI_ArrowArrayStream` owned by this stack frame for the call's duration.
        unsafe {
            self.inner
                .0
                .pin_mut()
                .result_to_arrow(out_stream_addr)
                .map_err(SiriusError::Engine)?;
        }
        // Drained under the engine's lock: the conversion dereferences the context.
        collect_arrow_stream(stream)
    }

    /// Batches parked on output stream `stream_id`; 0 before `build`.
    pub fn output_batch_count(&self, stream_id: u64) -> Result<usize, SiriusError> {
        let _engine = self.engine.lock();
        self.inner
            .0
            .output_batch_count(stream_id)
            .map_err(SiriusError::Engine)
    }

    /// Rows parked on output stream `stream_id`, without draining it.
    pub fn output_row_count(&self, stream_id: u64) -> Result<u64, SiriusError> {
        let _engine = self.engine.lock();
        self.inner
            .0
            .output_row_count(stream_id)
            .map_err(SiriusError::Engine)
    }

    /// DuckDB type names of the output columns of an intermediate fragment, in the form
    /// `declare_input_column` accepts.
    pub fn output_types(&self) -> Result<Vec<String>, SiriusError> {
        let _engine = self.engine.lock();
        let types = self.inner.0.output_types().map_err(SiriusError::Engine)?;
        Ok(types
            .iter()
            .map(|ty| ty.to_string_lossy().into_owned())
            .collect())
    }
}

impl Drop for Fragment {
    fn drop(&mut self) {
        // The C++ fragment is destroyed under the engine's lock; this fragment's share of the
        // engine is released after it.
        let _engine = self.engine.lock();
        self.inner.0 = UniquePtr::null();
    }
}

/// Error of an execution through [`SiriusContext`] or [`Fragment`].
#[derive(Debug)]
#[non_exhaustive]
pub enum SiriusError {
    /// A C++ exception reported by the engine.
    Engine(Exception),
    /// The Arrow result stream could not be consumed.
    Arrow(arrow_schema::ArrowError),
    /// The call was refused by this wrapper before the engine was entered.
    InvalidInput(String),
}

impl std::fmt::Display for SiriusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Engine(err) => write!(f, "sirius engine error: {err}"),
            Self::Arrow(err) => write!(f, "arrow result error: {err}"),
            Self::InvalidInput(message) => write!(f, "invalid input: {message}"),
        }
    }
}

impl std::error::Error for SiriusError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Engine(err) => Some(err),
            Self::Arrow(err) => Some(err),
            Self::InvalidInput(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::{Arc, Mutex};

    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use prost::Message;
    use substrait::proto::{Plan, PlanRel, ReadRel, Rel, RelRoot, plan_rel, rel};

    use super::{SiriusContext, SubstraitResult, stream_view_name};

    /// The engine keeps process-global GPU state, so at most one context may be
    /// live at a time; context-constructing tests hold this for their duration.
    static GPU_CONTEXT_LOCK: Mutex<()> = Mutex::new(());

    /// Proof-of-life: bring up a real Sirius engine context and drop it. This
    /// links the real Sirius library and exercises the full cxx round-trip +
    /// `initialize()`/teardown. Requires a GPU (construction does GPU bring-up).
    #[test]
    fn constructs_and_drops() {
        let _guard = GPU_CONTEXT_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let _ctx = SiriusContext::new().expect("bring up default Sirius context");
    }

    /// Encodes a `local_files` parquet read plan with `names` as the root output names and one
    /// item per `(path, start, length)` — `(0, 0)` meaning the whole file. The shape DuckDB's
    /// Substrait reader resolves to `parquet_scan(<path>)`; a non-zero range is what a compute
    /// node emits for one byte-range split of a distributed scan.
    fn local_files_plan_ranged(items: &[(&str, u64, u64)], names: Vec<String>) -> Vec<u8> {
        use substrait::proto::read_rel::local_files::FileOrFiles;
        use substrait::proto::read_rel::local_files::file_or_files::{
            FileFormat, ParquetReadOptions, PathType,
        };
        use substrait::proto::read_rel::{LocalFiles, ReadType};

        let read = Rel {
            rel_type: Some(rel::RelType::Read(Box::new(ReadRel {
                read_type: Some(ReadType::LocalFiles(LocalFiles {
                    items: items
                        .iter()
                        .map(|(path, start, length)| FileOrFiles {
                            path_type: Some(PathType::UriFile(path.to_string())),
                            file_format: Some(FileFormat::Parquet(ParquetReadOptions {})),
                            start: *start,
                            length: *length,
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                })),
                ..Default::default()
            }))),
        };
        root_plan(read, names)
    }

    /// Encodes a plan that reads input stream `stream_id` as `(id BIGINT, name VARCHAR)`.
    fn stream_read_plan(stream_id: u64) -> Vec<u8> {
        use substrait::proto::read_rel::{NamedTable, ReadType};
        use substrait::proto::r#type::{self, Kind, Nullability};
        use substrait::proto::{NamedStruct, Type};

        let nullability = Nullability::Nullable as i32;
        let types = vec![
            Type {
                kind: Some(Kind::I64(r#type::I64 {
                    type_variation_reference: 0,
                    nullability,
                })),
            },
            Type {
                kind: Some(Kind::String(r#type::String {
                    type_variation_reference: 0,
                    nullability,
                })),
            },
        ];
        let names = vec!["id".to_string(), "name".to_string()];
        let read = Rel {
            rel_type: Some(rel::RelType::Read(Box::new(ReadRel {
                base_schema: Some(NamedStruct {
                    names: names.clone(),
                    r#struct: Some(r#type::Struct {
                        types,
                        type_variation_reference: 0,
                        nullability: Nullability::Required as i32,
                    }),
                }),
                read_type: Some(ReadType::NamedTable(NamedTable {
                    names: vec![stream_view_name(stream_id)],
                    ..Default::default()
                })),
                ..Default::default()
            }))),
        };
        root_plan(read, names)
    }

    fn root_plan(read: Rel, names: Vec<String>) -> Vec<u8> {
        Plan {
            relations: vec![PlanRel {
                rel_type: Some(plan_rel::RelType::Root(RelRoot {
                    input: Some(read),
                    names,
                })),
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec()
    }

    /// Encodes a single-file whole-file `local_files` parquet read plan.
    fn local_files_plan(path: &str, names: Vec<String>) -> Vec<u8> {
        local_files_plan_ranged(&[(path, 0, 0)], names)
    }

    /// Writes a `(id BIGINT, name VARCHAR)` parquet with `rows` rows split into row groups of
    /// `rows_per_group`, so byte ranges of one file can own different row groups.
    fn write_multi_row_group_parquet(path: &Path, rows: i64, rows_per_group: usize) {
        use parquet::file::properties::WriterProperties;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let ids: ArrayRef = Arc::new(Int64Array::from((0..rows).collect::<Vec<_>>()));
        let names: ArrayRef = Arc::new(StringArray::from(
            (0..rows).map(|i| format!("n{i}")).collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(schema.clone(), vec![ids, names]).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(rows_per_group))
            .build();
        let file = std::fs::File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    /// Sorted `(id, name)` rows of a result, independent of batch boundaries.
    fn rows(result: &SubstraitResult) -> Vec<(i64, String)> {
        let mut rows = Vec::new();
        for batch in &result.batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id column");
            let names = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("name column");
            for i in 0..batch.num_rows() {
                rows.push((ids.value(i), names.value(i).to_string()));
            }
        }
        rows.sort();
        rows
    }

    /// Writes rows (1, "a"), (2, "b"), (3, "c") as `(id BIGINT, name VARCHAR)` parquet.
    fn write_users_parquet(path: &Path) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let names: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c"]));
        let batch = RecordBatch::try_new(schema.clone(), vec![ids, names]).unwrap();
        let file = std::fs::File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    /// End-to-end: execute a `local_files` parquet plan on the GPU and read the
    /// result rows back over the Arrow C Data Interface. Requires a GPU.
    #[test]
    fn executes_local_files_plan_on_gpu() {
        let _guard = GPU_CONTEXT_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("users.parquet");
        write_users_parquet(&path);

        let plan = local_files_plan(
            path.to_str().unwrap(),
            vec!["id".to_string(), "name".to_string()],
        );

        // Execute twice on one context to verify standalone query state is reset,
        // then drop it before inspecting the returned owned results.
        let results = {
            let ctx = SiriusContext::new().expect("bring up sirius context");
            vec![
                ctx.execute_substrait_result(&plan)
                    .expect("execute first substrait plan"),
                ctx.execute_substrait_result(&plan)
                    .expect("execute second substrait plan"),
            ]
        };

        for result in results {
            assert_eq!(result.schema.fields().len(), 2);
            assert_eq!(result.schema.field(0).name(), "id");
            assert_eq!(result.schema.field(1).name(), "name");
            let total_rows: usize = result.batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(total_rows, 3, "expected 3 rows from the parquet fixture");
        }
    }

    /// Byte-range splits of one parquet file must read every row exactly once: each split
    /// yields a disjoint subset, their union is the whole file, and one plan carrying both
    /// splits as separate LocalFiles items equals the whole-file plan. Requires a GPU.
    #[test]
    fn byte_range_splits_read_every_row_exactly_once() {
        let _guard = GPU_CONTEXT_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("many.parquet");
        // 30k rows in ~6 row groups: big enough that both halves hold data pages.
        write_multi_row_group_parquet(&path, 30000, 5000);
        let file_size = std::fs::metadata(&path).unwrap().len();
        let half = file_size / 2;
        let p = path.to_str().unwrap();
        let names = || vec!["id".to_string(), "name".to_string()];

        let ctx = SiriusContext::new().expect("bring up sirius context");
        let whole = ctx
            .execute_substrait_result(&local_files_plan(p, names()))
            .expect("whole-file plan");
        let left = ctx
            .execute_substrait_result(&local_files_plan_ranged(&[(p, 0, half)], names()))
            .expect("left split plan");
        let right = ctx
            .execute_substrait_result(&local_files_plan_ranged(
                &[(p, half, file_size - half)],
                names(),
            ))
            .expect("right split plan");

        let whole_rows = rows(&whole);
        let left_rows = rows(&left);
        let right_rows = rows(&right);
        assert_eq!(whole_rows.len(), 30000);
        assert!(!left_rows.is_empty(), "left split must own row groups");
        assert!(!right_rows.is_empty(), "right split must own row groups");
        let mut union = left_rows.clone();
        union.extend(right_rows.iter().cloned());
        union.sort();
        assert_eq!(
            union, whole_rows,
            "splits must partition the file: no duplication, no loss"
        );

        // Both splits in ONE plan (two LocalFiles items for the same path) also equal the
        // whole file — the multi-range-per-instance shape a CN emits when the FE co-locates
        // two splits of one file.
        let both = ctx
            .execute_substrait_result(&local_files_plan_ranged(
                &[(p, 0, half), (p, half, file_size - half)],
                names(),
            ))
            .expect("two-splits-one-plan");
        assert_eq!(rows(&both), whole_rows);

        // An empty split (range inside one row group) is a valid empty result, not an error.
        let empty = ctx
            .execute_substrait_result(&local_files_plan_ranged(&[(p, 10, 5)], names()))
            .expect("empty split plan");
        assert_eq!(rows(&empty).len(), 0);
    }

    /// A world of one: a receiver built here runs on another thread, where it waits for a
    /// sender that is built and run after it. Requires a GPU.
    #[test]
    fn a_receiver_runs_on_another_thread_while_its_sender_is_built_and_run() {
        let _guard = GPU_CONTEXT_LOCK
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("users.parquet");
        write_users_parquet(&path);
        // Two permits: the receiver holds one while it waits for its sender. Small spaces, so
        // the engine fits beside whatever else uses the GPU.
        let config = dir.path().join("sirius.yaml");
        let yaml = "sirius:
  max_concurrent_queries: 2
  topology:
    num_gpus: 1
  space:
    gpu:
      - device_id: 0
        memory_capacity: 2147483648
    host:
      - numa_id: 0
        memory_capacity: 4294967296
";
        std::fs::write(&config, yaml).unwrap();
        let port = (28000..30000)
            .find(|port| std::net::TcpListener::bind(("127.0.0.1", *port)).is_ok())
            .expect("a free port");
        let ctx = SiriusContext::with_exchange(Some(&config), &[format!("127.0.0.1:{port}")], 0)
            .expect("bring up a world of one");

        let mut receiver = ctx.fragment().unwrap();
        receiver.set_exchange_query(1).unwrap();
        receiver.declare_input_column(0, "id", "BIGINT").unwrap();
        receiver.declare_input_column(0, "name", "VARCHAR").unwrap();
        receiver.declare_exchange_input(0, 1, 1).unwrap();
        receiver.build(&stream_read_plan(0)).unwrap();

        let send = || -> Result<(), super::SiriusError> {
            let mut sender = ctx.fragment()?;
            sender.set_exchange_query(1)?;
            sender.declare_exchange_output(1, super::ExchangeMode::kGather, &[], &[0])?;
            sender.build(&local_files_plan(
                path.to_str().unwrap(),
                vec!["id".to_string(), "name".to_string()],
            ))?;
            sender.run()
        };
        let received = std::thread::scope(|scope| {
            let received = scope.spawn(move || {
                receiver.run().map_err(|err| err.to_string())?;
                receiver.result_to_arrow().map_err(|err| err.to_string())
            });
            if let Err(err) = send() {
                // So the receiver stops waiting and the test fails instead of hanging.
                ctx.abort_exchange_query(1, "the sender failed").unwrap();
                panic!("the sender failed: {err}");
            }
            received.join().unwrap()
        })
        .expect("run the receiver");
        assert_eq!(
            rows(&received),
            [(1, "a"), (2, "b"), (3, "c")].map(|(id, name)| (id, name.to_string()))
        );
        ctx.end_exchange_query(1).unwrap();
    }

    /// A missing config file is rejected before any GPU work (`load_from_file`
    /// throws first), so this exercises the fallible config path and the cxx
    /// exception round-trip without needing a GPU.
    #[test]
    fn missing_config_file_is_an_error() {
        let result = SiriusContext::from_config_file(Path::new(
            "/nonexistent/sirius-config-does-not-exist.yaml",
        ));
        assert!(result.is_err(), "missing config file should fail bring-up");
    }
}
