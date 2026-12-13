use super::{Expression, PlanError, PlanNode, ScanSplit, Schema, SortKey, ffi, native};

/// One output column for [`PlanNode::project`].
#[derive(Debug, Clone)]
pub struct NamedExpression<'a> {
    /// Unique field name, copied during projection construction.
    pub name: &'a str,
    /// A literal or expression over the projection input.
    pub expression: Expression,
}

/// What an aggregation consumes and produces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
pub enum AggregatePhase {
    /// Compute final values directly from rows.
    Single = ffi::SIRIUS_AGGREGATE_SINGLE,
    /// Compute mergeable states from rows.
    Partial = ffi::SIRIUS_AGGREGATE_PARTIAL,
    /// Merge partial states to obtain final values.
    Final = ffi::SIRIUS_AGGREGATE_FINAL,
}

/// Function computed by an aggregate measure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u32)]
#[non_exhaustive]
pub enum AggregateFunction {
    /// Count rows, including rows containing NULLs. Produces non-null Int64.
    CountStar = ffi::SIRIUS_AGGREGATE_COUNT_STAR,
    /// Count non-null values in the input column. Produces non-null Int64.
    Count = ffi::SIRIUS_AGGREGATE_COUNT,
    /// Sum an Int64 or Float64 column. Produces a nullable value of the same type.
    Sum = ffi::SIRIUS_AGGREGATE_SUM,
    /// Average a Float64 column. Produces a nullable Float64.
    Avg = ffi::SIRIUS_AGGREGATE_AVG,
}

/// One aggregate computation. Measures follow group keys in the result schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Measure<'a> {
    /// Function to compute or merge.
    pub function: AggregateFunction,
    /// Zero-based input column, ignored for `CountStar` over raw rows. In a final
    /// aggregate, the first state column for this measure, including for `CountStar`.
    pub column: usize,
    /// Unique output field name, copied during construction.
    pub name: &'a str,
}

impl PlanNode {
    /// Scan explicit ranges of local Parquet files, reading the named schema fields in order.
    /// Construction copies the nonempty table label and paths, without opening any files.
    /// Empty split lists, overlapping ranges of one path, zero lengths, overflows and
    /// invalid local paths are rejected.
    pub fn scan_parquet_splits(
        table: &str,
        splits: &[ScanSplit<'_>],
        schema: &Schema,
    ) -> Result<Self, PlanError> {
        Ok(Self(native::PlanNode::scan_parquet_splits(
            table, splits, &schema.0,
        )?))
    }

    /// Evaluate at least one expression per row in declaration order. Output names
    /// must be unique and all column references must belong to this input.
    pub fn project(&self, columns: &[NamedExpression<'_>]) -> Result<Self, PlanError> {
        let columns = columns.iter().map(|col| native::NamedExpression {
            name: col.name,
            expression: &col.expression.0,
        });
        Ok(Self(self.0.project(columns)?))
    }

    /// Group by distinct zero-based columns, followed by measures. Empty keys give
    /// a global aggregate; keys alone give distinct groups. Both cannot be empty.
    ///
    /// A partial AVG produces two fields: the sum under the measure name and a count
    /// under `<name>.count`. Other measures occupy one field each. A final aggregation
    /// must read every key in order and match the input states by function, order and
    /// starting column. See [`crate::AggregateState`] for states crossing an exchange.
    pub fn aggregate(
        &self,
        phase: AggregatePhase,
        keys: &[usize],
        measures: &[Measure<'_>],
    ) -> Result<Self, PlanError> {
        let measures = measures.iter().map(|m| native::Measure {
            function: m.function as u32,
            column: m.column,
            name: m.name,
        });
        Ok(Self(self.0.aggregate(phase as u32, keys, measures)?))
    }

    /// Probe a hash table built from the right input. Each key pair must have
    /// matching types. Both key lists must be nonempty and equally long.
    /// The output contains every matching non-null pair, probe columns first,
    /// followed by build columns. Names must be unique across both inputs.
    pub fn inner_hash_join(
        &self,
        build: &Self,
        probe_keys: &[usize],
        build_keys: &[usize],
    ) -> Result<Self, PlanError> {
        Ok(Self(
            self.0.inner_hash_join(&build.0, probe_keys, build_keys)?,
        ))
    }

    /// Retain the right input of a join, or return `None` for other operators.
    pub fn right_input(&self) -> Option<Self> {
        self.0.right_input().map(Self)
    }

    /// Order all rows by one or more distinct columns, most significant key first.
    pub fn sort(&self, keys: &[SortKey]) -> Result<Self, PlanError> {
        Ok(Self(self.0.sort(keys, None)?))
    }

    /// Keep at most `limit` rows in [`Self::sort`] order. The limit must be positive.
    pub fn top_n(&self, limit: u64, keys: &[SortKey]) -> Result<Self, PlanError> {
        Ok(Self(self.0.sort(keys, Some(limit))?))
    }

    /// Return the rows as a named result. The name must be nonempty without NULs.
    /// The result is a terminal and cannot be an input to another operator.
    pub fn output(&self, name: &str) -> Result<Self, PlanError> {
        Ok(Self(self.0.output(name)?))
    }
}
