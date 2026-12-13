use super::{Error, PlanNode, Schema, c_api, factory};

/// Exchange contract with native scheme, hash and aggregate identifiers.
pub struct Port<'a> {
    /// Shared edge number.
    pub edge_id: u32,
    /// Native partition scheme.
    pub scheme: u32,
    /// Native hash function or zero for an unkeyed edge.
    pub hash: u32,
    /// Hash columns, empty for an unkeyed edge.
    pub keys: &'a [usize],
    /// Number of receiving partitions.
    pub partition_count: u32,
    /// Number of sending sinks.
    pub sender_count: u32,
    /// Trailing state columns, in measure order.
    pub states: Vec<c_api::sirius_aggregate_state>,
}

impl Port<'_> {
    fn descriptor(&self) -> c_api::sirius_port {
        c_api::sirius_port {
            edge_id: self.edge_id,
            scheme: self.scheme,
            hash: self.hash,
            keys: self.keys.as_ptr(),
            key_count: self.keys.len(),
            partition_count: self.partition_count,
            sender_count: self.sender_count,
            states: self.states.as_ptr(),
            state_count: self.states.len(),
        }
    }
}

/// Combine runtime filters from multiple processes before applying the union.
/// Every participating process must use the same settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilterMerge {
    /// First reserved edge number, one per filtered column, distinct from other edges.
    pub edge_id: u32,
    /// Number of processes building the filter, at least one.
    pub sender_count: u32,
    /// Positive total build row count across all processes, used to size the filters.
    pub build_rows: u64,
}

impl PlanNode {
    /// Construct a terminal exchange sink using the supplied contract.
    pub fn exchange_sink(&self, port: &Port<'_>) -> Result<Self, Error> {
        // SAFETY: the input, port and both descriptor arrays live through the call.
        factory(|out, err| unsafe {
            c_api::sirius_plan_exchange_sink(self.0.as_ptr(), &port.descriptor(), out, err)
        })
        .map(Self)
    }

    /// Receive a partition of the supplied exchange.
    pub fn exchange_source(
        schema: &Schema,
        port: &Port<'_>,
        partition: u32,
    ) -> Result<Self, Error> {
        // SAFETY: the schema, port and both descriptor arrays live through the call.
        factory(|out, err| unsafe {
            c_api::sirius_plan_exchange_source(
                schema.0.as_ptr(),
                &port.descriptor(),
                partition,
                out,
                err,
            )
        })
        .map(Self)
    }

    /// Build a runtime filter from a column without changing the input rows.
    pub fn runtime_filter_sink(&self, id: u32, column: usize) -> Result<Self, Error> {
        // SAFETY: self retains the input for the entire call.
        factory(|out, err| unsafe {
            c_api::sirius_plan_runtime_filter_sink(self.0.as_ptr(), id, column, out, err)
        })
        .map(Self)
    }

    /// Return a new runtime filter sink with a cross-process merge.
    pub fn runtime_filter_sink_merge(&self, merge: FilterMerge) -> Result<Self, Error> {
        let merge = c_api::sirius_filter_merge {
            edge_id: merge.edge_id,
            sender_count: merge.sender_count,
            build_rows: merge.build_rows,
        };
        // SAFETY: self and the merge descriptor are borrowed for the entire call.
        factory(|out, err| unsafe {
            c_api::sirius_plan_runtime_filter_sink_merge(self.0.as_ptr(), &merge, out, err)
        })
        .map(Self)
    }

    /// Apply a runtime filter with a native wait policy.
    pub fn runtime_filter_source(&self, id: u32, column: usize, wait: u32) -> Result<Self, Error> {
        // SAFETY: self retains the input for the entire call.
        factory(|out, err| unsafe {
            c_api::sirius_plan_runtime_filter_source(self.0.as_ptr(), id, column, wait, out, err)
        })
        .map(Self)
    }
}
