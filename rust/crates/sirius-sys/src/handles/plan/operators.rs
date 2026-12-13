use super::{Error, Expression, NonNull, PlanNode, Schema, c_api, descriptors, factory};
use std::path::Path;

/// A local Parquet byte range. The scan reads row groups starting in this range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScanSplit<'a> {
    /// Local file path, copied when constructing the scan.
    pub path: &'a Path,
    /// First byte of the range.
    pub offset: u64,
    /// Nonzero number of bytes. The exclusive end must fit in `u64`.
    pub length: u64,
}

impl<'a> ScanSplit<'a> {
    /// Describe a range. Scan construction validates the paths and ranges together.
    pub fn new(path: &'a (impl AsRef<Path> + ?Sized), offset: u64, length: u64) -> Self {
        Self {
            path: path.as_ref(),
            offset,
            length,
        }
    }
}

/// An output name and borrowed expression for projection.
pub struct NamedExpression<'a> {
    /// Output field name.
    pub name: &'a str,
    /// Expression retained by the projection.
    pub expression: &'a Expression,
}

/// A borrowed measure descriptor using the native aggregate function identifier.
pub struct Measure<'a> {
    /// Native aggregate function.
    pub function: u32,
    /// Input or first state column.
    pub column: usize,
    /// Output field name.
    pub name: &'a str,
}

/// Ordering of a single column for a sort or Top-N.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKey {
    /// Zero-based input column.
    pub column: usize,
    /// If true, order non-null values from greatest to least.
    pub descending: bool,
    /// If true, place null values before non-null values, independent of direction.
    pub nulls_first: bool,
}

impl PlanNode {
    /// Copy a table name and local byte ranges into a split scan. No files are opened.
    pub fn scan_parquet_splits(
        table: &str,
        splits: &[ScanSplit<'_>],
        schema: &Schema,
    ) -> Result<Self, Error> {
        #[cfg(not(unix))]
        if splits.iter().any(|s| s.path.to_str().is_none()) {
            return Err(Error {
                status: c_api::SIRIUS_INVALID_ARGUMENT,
                message: "path is not UTF-8".into(),
            });
        }
        let ranges = descriptors(splits.iter().map(|split| {
            // Unix uses native bytes; elsewhere only UTF-8 paths reach here.
            let path = split.path.as_os_str().as_encoded_bytes();
            c_api::sirius_scan_split {
                path: path.as_ptr().cast(),
                path_size: path.len(),
                offset: split.offset,
                length: split.length,
            }
        }))?;
        // SAFETY: table, range descriptors, paths and schema outlive the call.
        factory(|out, err| unsafe {
            c_api::sirius_plan_scan_parquet_splits(
                table.as_ptr().cast(),
                table.len(),
                ranges.as_ptr(),
                ranges.len(),
                schema.0.as_ptr(),
                out,
                err,
            )
        })
        .map(Self)
    }

    /// Retain the expressions and copy the names of the output columns.
    pub fn project<'a>(
        &self,
        columns: impl ExactSizeIterator<Item = NamedExpression<'a>>,
    ) -> Result<Self, Error> {
        let columns = descriptors(columns.map(|col| c_api::sirius_named_expression {
            expression: col.expression.0.as_ptr(),
            name: col.name.as_ptr().cast(),
            name_size: col.name.len(),
        }))?;
        // SAFETY: the descriptors, names and borrowed handles are live through the call.
        factory(|out, err| unsafe {
            c_api::sirius_plan_project(self.0.as_ptr(), columns.as_ptr(), columns.len(), out, err)
        })
        .map(Self)
    }

    /// Group by the supplied keys and compute measures using a native phase identifier.
    pub fn aggregate<'a>(
        &self,
        phase: u32,
        keys: &[usize],
        measures: impl ExactSizeIterator<Item = Measure<'a>>,
    ) -> Result<Self, Error> {
        let measures = descriptors(measures.map(|m| c_api::sirius_measure {
            function: m.function,
            column: m.column,
            name: m.name.as_ptr().cast(),
            name_size: m.name.len(),
        }))?;
        // SAFETY: the keys, measures and names are borrowed through the call.
        factory(|out, err| unsafe {
            c_api::sirius_plan_aggregate(
                self.0.as_ptr(),
                phase,
                keys.as_ptr(),
                keys.len(),
                measures.as_ptr(),
                measures.len(),
                out,
                err,
            )
        })
        .map(Self)
    }

    /// Construct an inner hash join with `build` as the right input.
    pub fn inner_hash_join(
        &self,
        build: &Self,
        probe_keys: &[usize],
        build_keys: &[usize],
    ) -> Result<Self, Error> {
        if probe_keys.len() != build_keys.len() {
            return Err(Error {
                status: c_api::SIRIUS_INVALID_ARGUMENT,
                message: "hash join needs the same number of probe and build keys".into(),
            });
        }
        // SAFETY: both handles are live and both slices cover the shared key count.
        factory(|out, err| unsafe {
            c_api::sirius_plan_hash_join(
                self.0.as_ptr(),
                build.0.as_ptr(),
                c_api::SIRIUS_JOIN_INNER,
                c_api::SIRIUS_JOIN_BUILD_RIGHT,
                probe_keys.as_ptr(),
                build_keys.as_ptr(),
                probe_keys.len(),
                out,
                err,
            )
        })
        .map(Self)
    }

    /// Retain the second input of a join, if present.
    pub fn right_input(&self) -> Option<Self> {
        // SAFETY: self owns the borrowed node until it has been retained.
        unsafe {
            NonNull::new(c_api::sirius_plan_node_right_input(self.0.as_ptr())).map(|p| {
                c_api::sirius_plan_node_retain(p.as_ptr());
                Self(p)
            })
        }
    }

    /// Sort by the supplied keys, using Top-N if a limit is provided.
    pub fn sort(&self, keys: &[SortKey], limit: Option<u64>) -> Result<Self, Error> {
        let keys = descriptors(keys.iter().map(|key| c_api::sirius_sort_key {
            column: key.column,
            descending: key.descending.into(),
            nulls_first: key.nulls_first.into(),
        }))?;
        // SAFETY: self and all key descriptors remain live through either call.
        factory(|out, err| unsafe {
            match limit {
                Some(n) => c_api::sirius_plan_top_n(
                    self.0.as_ptr(),
                    n,
                    keys.as_ptr(),
                    keys.len(),
                    out,
                    err,
                ),
                None => {
                    c_api::sirius_plan_sort(self.0.as_ptr(), keys.as_ptr(), keys.len(), out, err)
                }
            }
        })
        .map(Self)
    }

    /// Create a named terminal output retaining this input.
    pub fn output(&self, name: &str) -> Result<Self, Error> {
        // SAFETY: the input and name are borrowed through the call.
        factory(|out, err| unsafe {
            c_api::sirius_plan_output(self.0.as_ptr(), name.as_ptr().cast(), name.len(), out, err)
        })
        .map(Self)
    }
}
