#![warn(missing_docs)]
#![doc(test(attr(forbid(unsafe_code))))]
//! Configure Sirius, construct immutable plans and execute them in Rust.
//!
//! Use [`ContextConfigBuilder`] to load a YAML configuration or select the built-in
//! defaults. Use [`Schema`], [`PlanNode`], and [`Expression`] to describe a query,
//! then call [`Plan::from_root`] to finish it. Plan construction requires no GPU or
//! engine context. For a Parquet scan, supply the schema you expect to read.
//!
//! This crate manages native handle lifetimes for you. It uses the owning handles in
//! `sirius_sys::handles` to call the public C ABI. The [C reference](https://sirius-db.github.io/sirius/c/)
//! describes the underlying handles, and the [C++ reference](https://sirius-db.github.io/sirius/cpp/)
//! documents the corresponding C++ API. Rust applications can use these bindings
//! without compiling C++. The separate C++ bridge in `sirius-ffi` also supports
//! object-store configuration.
//!
//! # Example
//!
//! Construct a scan of `data.parquet` and keep rows where `id > 10`. The example
//! prints the plan description without opening the file or executing the query.
//!
//! ```rust
#![doc = include_str!("../examples/plan.rs")]
//! ```
//!
//! # Embedded execution
//!
//! Run `cargo run -p sirius --example execute -- data.parquet sirius.yaml` on
//! a GPU host. This scans a nullable `id: Int64` twice in one [`Session`], with
//! no coordinator, IPC or exchange. [`Execution::wait`] blocks until the result
//! is materialized; the Arrow reader then owns the output independently.
//!
//! ```no_run
#![doc = include_str!("../examples/execute.rs")]
//! ```

mod config;
pub use config::{ConfigError, ContextConfig, ContextConfigBuilder};
mod execution;
pub use execution::Session;
#[doc(inline)]
pub use sirius_sys::handles::Error as ExecutionError;
#[doc(inline)]
pub use sirius_sys::handles::execution::{Cancellation, Execution, SessionMetrics};
mod plan;
// Our Plan adds Substrait import; all other builder types pass through unchanged.
pub use plan::Plan;
pub use sirius_plan_builder::*;
