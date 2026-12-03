//! Low-level bindings to `include/sirius/ffi.hpp`.

// The `# Safety` docs on the unsafe bridge fns live on the declarations below;
// cxx's macro expansion hides them from clippy's `missing_safety_doc`, so allow
// it for the generated module.
#[allow(clippy::missing_safety_doc)]
#[cxx::bridge(namespace = "sirius::ffi")]
mod ffi {
    /// Wire transport of an object-store snapshot (mirrors `sirius::ffi::Transport`).
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    #[repr(u8)]
    enum Transport {
        #[default]
        kAuto,
        kHttp,
        kRdma,
    }
    /// SigV4 placement (mirrors `sirius::ffi::SigningMode`).
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    #[repr(u8)]
    enum SigningMode {
        #[default]
        kPresigned,
        kHeader,
    }
    /// How a fragment's exchange output routes rows to workers (mirrors
    /// `sirius::ffi::ExchangeMode`).
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    #[repr(u8)]
    enum ExchangeMode {
        kHash,
        kGather,
        kBroadcast,
    }

    /// Named fields for building an [`ObjectStoreConfig`] snapshot; see the C++ struct for
    /// the meaning of each field. `Debug` redacts all seven text values; transport and
    /// signing mode remain visible.
    #[derive(Clone, Default)]
    struct ObjectStoreConfigArgs {
        endpoint: String,
        region: String,
        access_key: String,
        secret_key: String,
        session_token: String,
        transport: Transport,
        signing_mode: SigningMode,
        ca_bundle_path: String,
        uri_prefix: String,
    }

    unsafe extern "C++" {
        include!("sirius/ffi.hpp");
        include!("sirius-ffi/src/shim.hpp");

        // The enums are defined by the C++ header; these declarations make CXX check the shared
        // declarations above against them instead of emitting a second definition.
        type Transport;
        type SigningMode;
        type ExchangeMode;

        /// RAII handle to an initialized Sirius engine context.
        type Context;

        /// Construct an initialized [`Context`] from built-in defaults, owned by
        /// the returned `UniquePtr`.
        fn make_context() -> Result<UniquePtr<Context>>;

        /// Construct an initialized [`Context`] from the YAML config file at
        /// `config_path`, owned by the returned `UniquePtr`. `config_path` binds
        /// to the C++ `const std::string&` parameter.
        fn make_context_from_config(config_path: &CxxString) -> Result<UniquePtr<Context>>;

        /// Create a [`Context`] with a ring exchange: send and receive rings of
        /// `frame_bytes` frames allocated before the engine's GPU pool, and
        /// landing limits on the GPU and host tiers. An empty `config_path`
        /// uses built-in defaults.
        fn make_context_with_ring(
            config_path: &CxxString,
            frame_bytes: u64,
            send_bytes: u64,
            recv_bytes: u64,
            gpu_landing_fraction: f64,
            host_landing_bytes: u64,
            disk_writers: u64,
        ) -> Result<UniquePtr<Context>>;

        /// Create a host-planned [`Context`] that is worker `worker` of a fixed world
        /// of engines. `peers` is every worker's exchange listener as "host:port",
        /// comma-separated in worker order. With two or more peers this connects
        /// to all of them before it returns.
        fn make_context_with_exchange(
            config_path: &CxxString,
            peers: &CxxString,
            worker: u32,
        ) -> Result<UniquePtr<Context>>;

        /// Execute a serialized Substrait plan on the GPU, writing the results
        /// into the Arrow C Data Interface stream at `out_stream_addr` — the
        /// address (as `usize`) of a caller-owned `ArrowArrayStream` the caller
        /// releases per the Arrow ABI. `plan` binds to the C++ `const
        /// std::string&` and carries the protobuf-encoded `substrait::Plan`
        /// bytes. Bound as fallible: translation or execution failure surfaces as
        /// `Err(cxx::Exception)`.
        ///
        /// # Safety
        /// `out_stream_addr` must be the address of a valid, writable
        /// `ArrowArrayStream` that outlives this call; C++ writes the result
        /// stream through it. The safe [`crate::SiriusContext`] wrapper upholds this.
        unsafe fn execute_substrait(
            self: Pin<&mut Context>,
            plan: &CxxString,
            out_stream_addr: usize,
        ) -> Result<()>;

        /// A handle that cancels this context's run in progress from another
        /// thread. It may outlive the context, after which it does nothing.
        fn interrupter(self: &Context) -> UniquePtr<Interrupter>;

        /// Handle from [`Context::interrupter`]; its methods are safe to call
        /// from any thread, concurrently with the context's own calls.
        type Interrupter;

        /// Cancel the `execute_substrait` (or fragment run) in progress on the
        /// handle's context: it stops within one GPU task and fails with
        /// DuckDB's interrupt error. With no run in progress, or once the
        /// context is gone, this does nothing.
        fn interrupt(self: &Interrupter);

        /// Holds batches a transport received until a fragment takes them by
        /// token. Callable from any thread; the contract of every method is
        /// documented on the C++ class.
        type ExchangeInbox;

        /// This context's exchange inbox, or null unless it has one GPU memory
        /// space.
        fn exchange_inbox(self: &Context) -> UniquePtr<ExchangeInbox>;

        fn release(self: &ExchangeInbox, token: u64) -> Result<()>;
        fn outstanding(self: &ExchangeInbox) -> Result<usize>;

        /// The engine's ends of the ring exchange: the send and receive rings and
        /// the copies in and out of them. Callable from any thread; the contract
        /// of every method is documented on the C++ class.
        type RingExchange;

        /// This context's ring exchange, or null unless it was made with one.
        fn ring_exchange(self: &Context) -> UniquePtr<RingExchange>;

        fn device(self: &RingExchange) -> i32;
        fn send_base(self: &RingExchange) -> usize;
        fn send_len(self: &RingExchange) -> u64;
        fn recv_base(self: &RingExchange) -> usize;
        fn recv_len(self: &RingExchange) -> u64;
        fn frame_bytes(self: &RingExchange) -> u64;

        fn lease_send(self: &RingExchange) -> Result<i64>;
        fn lease_recv(self: &RingExchange) -> Result<i64>;
        fn release_send(self: &RingExchange, frame: u32) -> Result<()>;
        fn release_recv(self: &RingExchange, frame: u32) -> Result<()>;

        fn stage(self: &RingExchange, token: u64, k: u32, frame: u32) -> Result<u64>;
        fn release_job(self: &RingExchange, token: u64) -> Result<()>;

        /// # Safety
        /// `header_addr` must point at `header_len` readable bytes that outlive
        /// this call. The safe wrapper upholds this.
        unsafe fn begin(
            self: &RingExchange,
            header_addr: usize,
            header_len: usize,
            tier: &mut u8,
            rows: &mut u64,
            frames: &mut u32,
        ) -> Result<u64>;
        fn copy_out(self: &RingExchange, landing: u64, k: u32, frame: u32, len: u64)
        -> Result<u64>;
        fn seal(self: &RingExchange, landing: u64) -> Result<u64>;
        fn abort(self: &RingExchange, landing: u64) -> Result<()>;
        fn done(self: &RingExchange, ticket: u64) -> Result<bool>;
        fn stats_line(self: &RingExchange) -> Result<UniquePtr<CxxString>>;

        /// Add the non-null rows, distinct keys (per batch, summed), minimum
        /// and maximum of a signed integer column of the sealed batch under
        /// `token`, leaving it in place.
        fn key_stats(
            self: &ExchangeInbox,
            token: u64,
            column: u32,
            rows: &mut u64,
            distinct: &mut u64,
            min: &mut i64,
            max: &mut i64,
        ) -> Result<()>;

        /// One plan fragment of a multi-fragment query. Either declares output
        /// streams (an intermediate fragment, whose results park as native GPU
        /// batches) or none (a result fragment, which produces Arrow). The
        /// contract of every method is documented on the C++ class.
        type Fragment;

        /// Create a [`Fragment`] on `context`, which must outlive it.
        fn make_fragment(context: Pin<&mut Context>) -> Result<UniquePtr<Fragment>>;

        /// Name of the view a plan reads to consume input stream `stream_id`.
        fn stream_view_name(stream_id: u64) -> UniquePtr<CxxString>;

        /// Declare one column of an input stream, in plan order. `ty` is a
        /// DuckDB type name.
        fn declare_input_column(
            self: Pin<&mut Fragment>,
            stream_id: u64,
            name: &CxxString,
            ty: &CxxString,
        ) -> Result<()>;

        /// Declare a sender that must close this input stream before it ends.
        fn declare_input_sender(
            self: Pin<&mut Fragment>,
            stream_id: u64,
            sender_id: u32,
        ) -> Result<()>;

        /// Declare the row count of an input stream, summed over its senders.
        fn declare_input_cardinality(
            self: Pin<&mut Fragment>,
            stream_id: u64,
            rows: u64,
        ) -> Result<()>;

        /// Declare an output stream. A fragment with none is a result fragment.
        fn declare_output(self: Pin<&mut Fragment>, stream_id: u64) -> Result<()>;

        /// Replicate the fragment output to every declared output stream.
        fn declare_output_broadcast(self: Pin<&mut Fragment>) -> Result<()>;

        /// Hash-partition across the declared outputs on `column_index`; call
        /// once per key column, in key order.
        fn declare_output_hash_key(self: Pin<&mut Fragment>, column_index: u32) -> Result<()>;

        /// The number of the query this fragment is part of, for its exchange
        /// edges: the same for every fragment of the query on every worker.
        fn set_exchange_query(self: Pin<&mut Fragment>, query: u64) -> Result<()>;

        /// Start a scan that a join probes once the exchange inputs the
        /// join's builds read have ended on this worker.
        fn hold_probe_scans(self: Pin<&mut Fragment>) -> Result<()>;

        /// Read input stream `stream_id` from exchange `exchange_id` of the
        /// fragment's query, which `sender_count` workers send on.
        fn declare_exchange_input(
            self: Pin<&mut Fragment>,
            stream_id: u64,
            exchange_id: u32,
            sender_count: u32,
        ) -> Result<()>;

        /// Send the fragment's output through exchange `exchange_id` of its
        /// query, routed by `mode` to `target_workers`.
        fn declare_exchange_output(
            self: Pin<&mut Fragment>,
            exchange_id: u32,
            mode: ExchangeMode,
            key_columns: &CxxVector<u32>,
            target_workers: &CxxVector<u32>,
        ) -> Result<()>;

        /// Tell the senders of exchange input `stream_id` when to start: at
        /// this fragment's start, or once its exchange inputs
        /// `after_exchange_ids` have ended on this worker.
        fn open_exchange_input(
            self: Pin<&mut Fragment>,
            stream_id: u64,
            after_exchange_ids: &CxxVector<u32>,
        ) -> Result<()>;

        /// Start `run` once every worker the exchange output sends to has
        /// opened the exchange.
        fn wait_for_exchange_receivers(self: Pin<&mut Fragment>) -> Result<()>;

        /// Plan `substrait_plan` against the declared streams.
        fn build(self: Pin<&mut Fragment>, substrait_plan: &CxxString) -> Result<()>;

        /// Move every batch parked on `source`'s output stream into this
        /// fragment's input stream as native handles, then close `sender_id`.
        /// Returns the number of batches moved.
        fn relay_from(
            self: Pin<&mut Fragment>,
            source: Pin<&mut Fragment>,
            source_stream_id: u64,
            input_stream_id: u64,
            sender_id: u32,
        ) -> Result<usize>;

        fn output_drain(self: &Fragment, stream_id: u64) -> Result<UniquePtr<OutputDrain>>;

        fn export_ring(
            self: Pin<&mut Fragment>,
            stream_id: u64,
            token: &mut u64,
            rows: &mut u64,
            stream_bytes: &mut u64,
        ) -> Result<UniquePtr<CxxVector<u8>>>;

        /// Add the non-null rows, distinct keys (per batch, summed), minimum
        /// and maximum of a signed integer column over every batch parked on
        /// an output stream, without draining it.
        fn output_key_stats(
            self: &Fragment,
            stream_id: u64,
            column: u32,
            rows: &mut u64,
            distinct: &mut u64,
            min: &mut i64,
            max: &mut i64,
        ) -> Result<()>;

        /// Push a copy of one column of every batch parked on `source`'s
        /// output stream into an input stream, leaving the source as it was.
        fn copy_output_column(
            self: Pin<&mut Fragment>,
            source: Pin<&mut Fragment>,
            source_stream_id: u64,
            input_stream_id: u64,
            column: u32,
        ) -> Result<usize>;

        /// Push a copy of one column of the sealed batch under `token` into an
        /// input stream, leaving the token for its receiver.
        fn copy_received_column(
            self: Pin<&mut Fragment>,
            input_stream_id: u64,
            token: u64,
            column: u32,
        ) -> Result<()>;

        fn push_received(self: Pin<&mut Fragment>, stream_id: u64, token: u64) -> Result<()>;

        /// Close `sender_id` on input stream `stream_id`, for a sender that is
        /// not a local fragment.
        fn close_input(self: Pin<&mut Fragment>, stream_id: u64, sender_id: u32) -> Result<()>;

        /// Execute the fragment. Blocks until its pipelines finish.
        fn run(self: Pin<&mut Fragment>) -> Result<()>;

        /// Write a result fragment's rows into the caller-owned
        /// `ArrowArrayStream` at `out_stream_addr`.
        ///
        /// # Safety
        /// `out_stream_addr` must be the address of a valid, writable
        /// `ArrowArrayStream` that outlives this call. The safe wrapper upholds
        /// this.
        unsafe fn result_to_arrow(self: Pin<&mut Fragment>, out_stream_addr: usize) -> Result<()>;

        /// Batches currently parked on an output stream.
        fn output_batch_count(self: &Fragment, stream_id: u64) -> Result<usize>;

        /// Total rows parked on an output stream, without draining it.
        fn output_row_count(self: &Fragment, stream_id: u64) -> Result<u64>;

        /// DuckDB type names of a built fragment's output columns.
        fn output_types(self: &Fragment) -> Result<UniquePtr<CxxVector<CxxString>>>;

        /// Exports one output stream of a fragment while it runs. Callable from
        /// any thread; the contract is documented on the C++ class.
        type OutputDrain;

        fn export_ring_next(
            self: &OutputDrain,
            timeout_ms: u32,
            ended: &mut bool,
            token: &mut u64,
            rows: &mut u64,
            stream_bytes: &mut u64,
        ) -> Result<UniquePtr<CxxVector<u8>>>;

        /// Pin a table into the engine's scan cache so later plans that scan
        /// the same resolved source are served from memory. Runs the same
        /// `pin_table` table function `CALL pin_table(...)` runs on the DuckDB
        /// extension path, on the context's embedded connection. `cols_joined`
        /// is a `'\n'`-separated column list (empty pins every column);
        /// `format` is `"parquet"`/`"duckdb"` or empty to infer from the path
        /// suffix; `schema_name` applies to format `duckdb` only. Must be
        /// called on the context's owning thread and never between a
        /// fragment's `build` and `run`. Returns a one-line summary; fallible
        /// (bad arguments, unmatched glob, engine failure).
        fn pin_table(
            self: Pin<&mut Context>,
            path: &CxxString,
            tier: &CxxString,
            name: &CxxString,
            cols_joined: &CxxString,
            format: &CxxString,
            schema_name: &CxxString,
        ) -> Result<UniquePtr<CxxString>>;

        /// Remove the pinned entry `name` and release its memory. Same
        /// threading contract as `pin_table`. Returns a one-line summary.
        fn unpin_table(self: Pin<&mut Context>, name: &CxxString) -> Result<UniquePtr<CxxString>>;

        /// The host has finished with exchange query `query` on this worker:
        /// waits for its sends to drain, then drops what the exchange keeps
        /// and what still arrives for it.
        fn end_exchange_query(self: Pin<&mut Context>, query: u64) -> Result<()>;

        /// Fail exchange query `query` on every worker with `reason`.
        fn abort_exchange_query(
            self: Pin<&mut Context>,
            query: u64,
            reason: &CxxString,
        ) -> Result<()>;
        /// Immutable object-store (S3 API) settings of a [`Context`]; built once from
        /// [`ObjectStoreConfigArgs`] and shared by pointer. Field semantics are documented on
        /// the C++ struct.
        type ObjectStoreConfig;

        /// Build a snapshot from named fields. No validation and no I/O here; the snapshot is
        /// checked when it is given to a context.
        fn make_object_store_config(args: &ObjectStoreConfigArgs) -> SharedPtr<ObjectStoreConfig>;

        /// A new snapshot with these credentials and every other field copied from `self`,
        /// which is left unchanged. Use an empty token for long-lived keys.
        fn with_credentials(
            self: &ObjectStoreConfig,
            new_access_key: &CxxString,
            new_secret_key: &CxxString,
            new_session_token: &CxxString,
        ) -> SharedPtr<ObjectStoreConfig>;

        /// Publish `cfg` for the scope named by its `uri_prefix`, replacing the snapshot
        /// published for exactly that prefix (the empty prefix is the default scope). Other
        /// scopes are untouched. Fails (leaving the set unchanged) when a required field is
        /// empty, the endpoint is malformed, the CA bundle is not a readable regular file, the
        /// prefix is malformed, or the configured IO backend does not honor an option. No network
        /// access; executions that already captured a set keep it. Thread-safe; a null pointer
        /// is rejected.
        fn put_object_store(self: &Context, cfg: SharedPtr<ObjectStoreConfig>) -> Result<()>;

        /// Remove the snapshot published for exactly `uri_prefix`; removing an absent prefix
        /// is a no-op. Fails on a malformed prefix without changing the published set.
        fn drop_object_store_prefix(ctx: &Context, uri_prefix: &CxxString) -> Result<()>;

        /// The snapshot that would serve `uri`: the longest matching published prefix. After
        /// the raw-key check, the default scope matches only URIs beginning with `s3://` in
        /// either ASCII case. A lookup with no matching scope returns a null snapshot, as does
        /// a lookup when nothing is published. Whenever at least one snapshot is published, a
        /// key that cannot be matched byte-for-byte (an empty, `.` or `..` segment, or a raw
        /// `%` byte) fails before any scope is selected, default scope included, as an
        /// execution would.
        fn object_store_config_for_uri(
            ctx: &Context,
            uri: &CxxString,
        ) -> Result<SharedPtr<ObjectStoreConfig>>;

        /// Construct an initialized [`Context`] from the YAML config file at `config_path`
        /// (empty = built-in defaults) with `cfg` as its object-store snapshot (null = none).
        /// `cfg` is checked before the engine is brought up; a rejected snapshot leaves no
        /// engine state.
        fn make_context_from_config_with_object_store(
            config_path: &CxxString,
            cfg: SharedPtr<ObjectStoreConfig>,
        ) -> Result<UniquePtr<Context>>;
    }
}

// Callers can format these arguments before validation, including an endpoint with user-info
// or a signed query.
impl std::fmt::Debug for ffi::ObjectStoreConfigArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectStoreConfigArgs")
            .field("endpoint", &"<redacted>")
            .field("region", &"<redacted>")
            .field("access_key", &"<redacted>")
            .field("secret_key", &"<redacted>")
            .field("session_token", &"<redacted>")
            .field("transport", &self.transport)
            .field("signing_mode", &self.signing_mode)
            .field("ca_bundle_path", &"<redacted>")
            .field("uri_prefix", &"<redacted>")
            .finish()
    }
}

pub use ffi::{
    Context, ExchangeInbox, ExchangeMode, Fragment, Interrupter, ObjectStoreConfig,
    ObjectStoreConfigArgs, OutputDrain, RingExchange, SigningMode, Transport,
    drop_object_store_prefix, make_context, make_context_from_config,
    make_context_from_config_with_object_store, make_context_with_exchange, make_context_with_ring,
    make_fragment, make_object_store_config, object_store_config_for_uri, stream_view_name,
};
