use super::{DataType, FilterMerge, PlanError, PlanNode, Schema, ffi, native};

/// State of one partial measure crossing an exchange, in measure order.
/// Types refer to the original input, not the wire representation of the state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AggregateState {
    /// A non-null Int64 row count, with no input column.
    CountStar,
    /// A non-null Int64 count of non-null Int64 or Float64 values.
    Count(DataType),
    /// A nullable Int64 or Float64 sum.
    Sum(DataType),
    /// A nullable Float64 sum followed by a non-null Int64 count.
    Avg,
}

impl AggregateState {
    fn descriptor(self) -> ffi::sirius_aggregate_state {
        let (function, input) = match self {
            Self::CountStar => (ffi::SIRIUS_AGGREGATE_COUNT_STAR, 0),
            Self::Count(t) => (ffi::SIRIUS_AGGREGATE_COUNT, t as u32),
            Self::Sum(t) => (ffi::SIRIUS_AGGREGATE_SUM, t as u32),
            Self::Avg => (ffi::SIRIUS_AGGREGATE_AVG, ffi::SIRIUS_TYPE_FLOAT64),
        };
        ffi::sirius_aggregate_state { function, input }
    }
}

/// Distribution of an exchange's rows across receiving partitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionScheme<'a> {
    /// Gather all rows into the only partition.
    Single,
    /// Deliver every row to each partition.
    Broadcast,
    /// Partition by MurmurHash3 of one or more distinct zero-based key columns.
    Hash(&'a [usize]),
}

/// Local contract for one exchange edge. Sinks and sources copy their descriptors
/// and validate them against the local schema. Construction does not compare peers.
///
/// # Examples
///
/// Gather partial row counts. `CountStar` ignores `column` when counting input
/// rows, but the final aggregate needs the index of the count in the received schema.
///
/// ```
/// # use sirius_plan_builder as sirius;
/// use sirius::{AggregateFunction, AggregatePhase, AggregateState, DataType, Field,
///              Measure, PartitionScheme, Plan, PlanNode, Port, ScanSplit, Schema};
///
/// let schema = Schema::new(&[Field { name: "id", data_type: DataType::Int64, nullable: false }])?;
/// let splits = [ScanSplit::new("part.parquet", 0, 4096)];
/// let scan = PlanNode::scan_parquet_splits("orders", &splits, &schema)?;
/// let count = [Measure { function: AggregateFunction::CountStar, column: 0, name: "rows" }];
/// let partial = scan.aggregate(AggregatePhase::Partial, &[], &count)?;
/// let port = Port {
///     edge_id: 1,
///     scheme: PartitionScheme::Single,
///     partition_count: 1,
///     sender_count: 4,
///     states: &[AggregateState::CountStar],
/// };
/// let sender = Plan::from_root(&partial.exchange_sink(&port)?)?;
/// let source = PlanNode::exchange_source(&sender.root().schema(), &port, 0)?;
/// let total = source.aggregate(AggregatePhase::Final, &[], &count)?;
/// let receiver = Plan::from_root(&total.output("result")?)?;
/// assert_eq!(receiver.root().schema().field(0)?.name, "rows");
/// # Ok::<(), sirius::PlanError>(())
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Port<'a> {
    /// Edge number shared by all participating sinks and sources.
    pub edge_id: u32,
    /// How to distribute the rows.
    pub scheme: PartitionScheme<'a>,
    /// Positive number of receiving partitions, exactly one for a single edge.
    pub partition_count: u32,
    /// Positive number of sinks sending on this edge.
    pub sender_count: u32,
    /// States occupying the trailing fields. Use an empty slice for ordinary rows.
    /// An empty slice on a sink infers its input states; sources require explicit states.
    pub states: &'a [AggregateState],
}

impl Port<'_> {
    fn native(&self) -> Result<native::Port<'_>, PlanError> {
        let (scheme, hash, keys) = match self.scheme {
            PartitionScheme::Single => (ffi::SIRIUS_PARTITION_SINGLE, 0, &[][..]),
            PartitionScheme::Broadcast => (ffi::SIRIUS_PARTITION_BROADCAST, 0, &[][..]),
            PartitionScheme::Hash(keys) => {
                (ffi::SIRIUS_PARTITION_HASH, ffi::SIRIUS_HASH_MURMUR3, keys)
            }
        };
        let mut states = Vec::new();
        states
            .try_reserve_exact(self.states.len())
            .map_err(|_| PlanError::AllocationFailure(String::new()))?;
        states.extend(self.states.iter().copied().map(AggregateState::descriptor));
        Ok(native::Port {
            edge_id: self.edge_id,
            scheme,
            hash,
            keys,
            partition_count: self.partition_count,
            sender_count: self.sender_count,
            states,
        })
    }
}

/// When a runtime filter source can start emitting rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum FilterWait {
    /// Start immediately and apply the filter only after it arrives.
    Never = ffi::SIRIUS_FILTER_WAIT_NEVER,
    /// Wait until the sink has consumed its entire build input.
    Build = ffi::SIRIUS_FILTER_WAIT_BUILD,
}

impl PlanNode {
    /// Send rows to an exchange, retaining this schema. This terminal cannot be an
    /// input to another operator. Explicit states must match the input's states.
    pub fn exchange_sink(&self, port: &Port<'_>) -> Result<Self, PlanError> {
        Ok(Self(self.0.exchange_sink(&port.native()?)?))
    }

    /// Receive one zero-based partition, strictly below the port's partition count.
    /// Keys and any trailing aggregate states must fit the supplied schema.
    pub fn exchange_source(
        schema: &Schema,
        port: &Port<'_>,
        partition: u32,
    ) -> Result<Self, PlanError> {
        Ok(Self(native::PlanNode::exchange_source(
            &schema.0,
            &port.native()?,
            partition,
        )?))
    }

    /// Build a runtime filter from a zero-based column, passing every row through.
    /// Each filter ID names one sink and any number of sources with matching key types.
    /// The relationship between nodes is not checked during construction.
    pub fn runtime_filter_sink(&self, id: u32, column: usize) -> Result<Self, PlanError> {
        Ok(Self(self.0.runtime_filter_sink(id, column)?))
    }

    /// Add a cross-process union to an existing runtime filter sink without a merge.
    /// The original sink is unchanged. Sender and build row counts must be positive.
    pub fn runtime_filter_sink_merge(&self, merge: FilterMerge) -> Result<Self, PlanError> {
        Ok(Self(self.0.runtime_filter_sink_merge(merge)?))
    }

    /// Apply a runtime filter to a zero-based column. Rows that cannot match the
    /// build side may be dropped; matching rows always pass.
    pub fn runtime_filter_source(
        &self,
        id: u32,
        column: usize,
        wait: FilterWait,
    ) -> Result<Self, PlanError> {
        Ok(Self(self.0.runtime_filter_source(
            id,
            column,
            wait as u32,
        )?))
    }
}
