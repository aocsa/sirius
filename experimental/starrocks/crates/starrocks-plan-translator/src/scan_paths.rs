//! Per-scan-node parquet file paths collected from a fragment's broker and HDFS scan ranges.

use std::collections::BTreeMap;

use starrocks_thrift::descriptors::THdfsFileFormat;
use starrocks_thrift::exprs::TExprNodeType;
use starrocks_thrift::internal_service::{TExecPlanFragmentParams, TScanRangeParams};
use starrocks_thrift::plan_nodes::{
    TBrokerRangeDesc, TBrokerScanRangeParams, TFileFormatType, TFileScanType, THdfsScanRange,
};
use starrocks_thrift::types::TFileType;

use crate::descriptor_table::DescriptorTable;
use crate::error::{Result, TranslateError};

/// Parquet files (whole or byte-range slices) for each scan node in a fragment, keyed by plan
/// node id.
///
/// Built from the fragment's broker scan ranges (`FILE_SCAN` nodes) and HDFS scan ranges
/// (`HDFS_SCAN` nodes over Iceberg tables) so both emit Substrait `local_files` reads DuckDB
/// resolves as `parquet_scan(<paths>)`. Nodes without ranges have no entry.
///
/// Collection fails closed: only the slice that maps faithfully onto a `parquet_scan` over
/// local files is accepted — a `FILES()` query (not a load), reading local parquet files whose
/// columns are direct passthroughs to the scan tuple, or the data files of an Iceberg table
/// that carry no deletes and no column the BE fills from the range (see `check_hdfs_range`).
/// Those columns bind by name, as the BE binds a file without field ids; a file that has field
/// ids and predates a rename or a drop-and-add of a column is not detected here. Byte ranges
/// assigned to this instance are
/// normalized per file: overlaps are refused (StarRocks reads shared rows once per range, the
/// engine once per file), adjacent ranges
/// coalesce, an exact tiling of the whole file collapses to a whole-file read, and anything
/// else is emitted as explicit `[start, start+length)` splits — the engine reads exactly the
/// row groups whose start offset falls inside each split, so the instances of a distributed
/// scan together read every row exactly once. Anything outside that slice (loads, remote
/// schemes, casts or other column transforms, path-derived or flexibly-mapped columns,
/// incremental `has_more` delivery) is rejected with [`TranslateError::UnsupportedScanRange`]
/// rather than silently producing wrong results.
#[derive(Debug, Default)]
pub(crate) struct ScanFilePaths {
    // `BTreeMap`s so a fragment with several offending nodes always reports the same one; a
    // `HashMap` here makes the error text vary run to run.
    by_node: BTreeMap<i32, Vec<String>>,
    byte_ranges: BTreeMap<i32, BTreeMap<String, Vec<ByteRange>>>,
    resolved: BTreeMap<i32, Vec<ScanFile>>,
}

/// One file — or one byte-range slice of a file — a scan node reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScanFile {
    pub path: String,
    /// `Some((start, length))` for a byte-range split; `None` reads the whole file. `(0, 0)`
    /// is never emitted as a range — it is the whole-file encoding on the wire.
    pub range: Option<(u64, u64)>,
}

#[derive(Clone, Copy, Debug)]
struct ByteRange {
    start: i64,
    size: i64,
    file_size: Option<i64>,
}

impl ScanFilePaths {
    /// Collects complete parquet paths from `params`' broker scan ranges.
    ///
    /// Ranges arrive either per node (`per_node_scan_ranges`) or, for pipeline
    /// fragments, per driver sequence (`node_to_per_driver_seq_scan_ranges`);
    /// both are collected.
    pub(crate) fn from_fragment(
        params: &TExecPlanFragmentParams,
        desc: &DescriptorTable,
    ) -> Result<Self> {
        let mut paths = Self::default();
        let Some(exec_params) = params.params.as_ref() else {
            return Ok(paths);
        };
        for (node_id, ranges) in &exec_params.per_node_scan_ranges {
            paths.add_ranges(*node_id, ranges, desc)?;
        }
        if let Some(per_driver) = exec_params.node_to_per_driver_seq_scan_ranges.as_ref() {
            for (node_id, per_seq) in per_driver {
                // A node must appear in exactly one of the two scan-range maps.
                // StarRocks keeps them disjoint (LocalFragmentAssignmentStrategy),
                // but that contract is invisible here, so enforce it locally: a node
                // in both would have its whole-file paths collected — and read —
                // twice, silently duplicating rows.
                if exec_params.per_node_scan_ranges.contains_key(node_id) {
                    return Err(Self::unsupported(
                        *node_id,
                        "scan node appears in both per-node and per-driver scan-range maps",
                    ));
                }
                for ranges in per_seq.values() {
                    paths.add_ranges(*node_id, ranges, desc)?;
                }
            }
        }
        paths.resolve_ranges()?;
        Ok(paths)
    }

    /// Returns the parquet files (whole or ranged) collected for `node_id`, empty when the
    /// node has no broker scan ranges (it then falls back to a named-table read).
    pub(crate) fn for_node(&self, node_id: i32) -> &[ScanFile] {
        self.resolved
            .get(&node_id)
            .map(Vec::as_slice)
            .unwrap_or_default()
    }

    /// Validates and appends parquet paths and byte ranges in `ranges` to `node_id`.
    fn add_ranges(
        &mut self,
        node_id: i32,
        ranges: &[TScanRangeParams],
        desc: &DescriptorTable,
    ) -> Result<()> {
        for range in ranges {
            // Incremental delivery: more ranges follow through deliver_scan_ranges, which this
            // CN does not implement — accepting the prefix would silently read a subset.
            if range.has_more == Some(true) {
                return Err(Self::unsupported(
                    node_id,
                    "incremental scan-range delivery (has_more) is not supported",
                ));
            }
            // An explicitly empty placeholder range carries no file.
            if range.empty == Some(true) {
                continue;
            }
            if let Some(hdfs) = range.scan_range.hdfs_scan_range.as_ref() {
                self.add_hdfs_range(node_id, hdfs, desc)?;
                continue;
            }
            let Some(broker) = range.scan_range.broker_scan_range.as_ref() else {
                continue;
            };
            Self::check_params(node_id, &broker.params, desc)?;
            for range_desc in &broker.ranges {
                Self::check_range(node_id, range_desc)?;
                let node_paths = self.by_node.entry(node_id).or_default();
                if !node_paths.contains(&range_desc.path) {
                    node_paths.push(range_desc.path.clone());
                }
                self.byte_ranges
                    .entry(node_id)
                    .or_default()
                    .entry(range_desc.path.clone())
                    .or_default()
                    .push(ByteRange {
                        start: range_desc.start_offset,
                        size: range_desc.size,
                        file_size: range_desc.file_size,
                    });
            }
        }
        Ok(())
    }

    /// Validates one HDFS scan range and appends its file and byte range to `node_id`.
    fn add_hdfs_range(
        &mut self,
        node_id: i32,
        range: &THdfsScanRange,
        desc: &DescriptorTable,
    ) -> Result<()> {
        // Other table formats place and name their columns by rules this read does not model
        // (Hive partition values, Delta column mapping, Hudi log files).
        let Some(location) = range
            .table_id
            .and_then(|table_id| desc.iceberg_table_location(table_id))
        else {
            return Err(Self::unsupported(
                node_id,
                "only HDFS scan ranges of an Iceberg table are supported",
            ));
        };
        Self::check_hdfs_range(node_id, range)?;
        let non_empty = |path: &Option<String>| path.clone().filter(|path| !path.is_empty());
        let path = match (non_empty(&range.full_path), non_empty(&range.relative_path)) {
            (Some(full_path), _) => full_path,
            // The FE names a data file under the table's location by the rest of its path, and
            // the BE puts the two together again.
            (None, Some(relative_path)) if !location.is_empty() => format!(
                "{}/{}",
                location.trim_end_matches('/'),
                relative_path.trim_start_matches('/')
            ),
            _ => {
                return Err(Self::unsupported(
                    node_id,
                    "an HDFS scan range without a file path is not supported",
                ));
            }
        };
        let path = path.as_str();
        Self::check_local_path(node_id, path)?;
        let (Some(start), Some(size)) = (range.offset, range.length) else {
            return Err(Self::unsupported(
                node_id,
                "an HDFS scan range without an offset and a length is not supported",
            ));
        };
        // Refused here: `resolve_ranges` reads a size of -1 as "to end of file", which is the
        // broker range's encoding, not this one's.
        if size < 0 {
            return Err(Self::unsupported(node_id, "scan range has a negative size"));
        }
        let node_paths = self.by_node.entry(node_id).or_default();
        if !node_paths.iter().any(|known| known == path) {
            node_paths.push(path.to_string());
        }
        self.byte_ranges
            .entry(node_id)
            .or_default()
            .entry(path.to_string())
            .or_default()
            .push(ByteRange {
                start,
                size,
                file_size: range.file_length,
            });
        Ok(())
    }

    /// Normalizes each file's byte ranges into the [`ScanFile`]s this instance reads.
    ///
    /// Overlaps are refused: StarRocks would read the shared rows once per range, while the
    /// engine takes the union of a file's ranges and reads them once, so results would differ
    /// silently. Adjacent ranges coalesce; an exact
    /// tiling of the whole file collapses to a whole-file read (so single-instance plans stay
    /// byte-identical to before splits existed); everything else becomes explicit ranges. The
    /// rest of the file belongs to other instances of the same distributed scan.
    ///
    /// A file whose ranges are all empty is refused per file, so it cannot vanish from a node
    /// that also owns real bytes of another file.
    fn resolve_ranges(&mut self) -> Result<()> {
        for (&node_id, node_paths) in &self.by_node {
            let files = self.byte_ranges.get(&node_id);
            let mut scan_files = Vec::new();
            for path in node_paths {
                let ranges = files
                    .and_then(|files| files.get(path))
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                // Every range must carry the parquet file size, and the question is asked over
                // all of them before "do the sizes agree": otherwise a missing size on any range
                // but the first is reported as a disagreement. `add_ranges` records a byte range
                // for every path it names, so `ranges` is never empty; if it ever is, fail closed
                // the same way rather than dropping the file.
                let Some(file_size) = ranges
                    .first()
                    .and_then(|range| range.file_size)
                    .filter(|_| ranges.iter().all(|range| range.file_size.is_some()))
                else {
                    return Err(Self::unsupported(
                        node_id,
                        "scan range is missing the parquet file size",
                    ));
                };
                if ranges
                    .iter()
                    .any(|range| range.file_size != Some(file_size))
                {
                    return Err(Self::unsupported(
                        node_id,
                        "scan ranges disagree on the parquet file size",
                    ));
                }
                // Its own branch, not folded into the disagreement above: an empty file is a
                // coherent thing the frontend can describe, and reporting it as a disagreement
                // sends the reader looking for a second, differing range.
                if file_size <= 0 {
                    return Err(Self::unsupported(
                        node_id,
                        "parquet scan range reports an empty or negative file size",
                    ));
                }
                let file_size = file_size as u64;

                let mut intervals = Vec::with_capacity(ranges.len());
                for range in ranges {
                    if range.start < 0 {
                        return Err(Self::unsupported(
                            node_id,
                            "scan range has a negative start offset",
                        ));
                    }
                    let start = range.start as u64;
                    let end = match range.size {
                        -1 => file_size, // "to end of file"
                        size if size >= 0 => start.saturating_add(size as u64),
                        _ => {
                            return Err(Self::unsupported(
                                node_id,
                                "scan range has a negative size",
                            ));
                        }
                    };
                    if end > file_size {
                        return Err(Self::unsupported(
                            node_id,
                            "byte range extends past the end of the parquet file",
                        ));
                    }
                    // Empty ranges (size 0, or -1 starting at EOF) own nothing.
                    if start >= end {
                        continue;
                    }
                    intervals.push((start, end));
                }
                intervals.sort_unstable();

                let mut coalesced: Vec<(u64, u64)> = Vec::new();
                for (start, end) in intervals {
                    if let Some(last) = coalesced.last_mut() {
                        if start < last.1 {
                            return Err(Self::unsupported(
                                node_id,
                                "overlapping byte ranges have no single meaning: StarRocks \
                                 reads shared rows once per range, the engine once",
                            ));
                        }
                        if start == last.1 {
                            last.1 = end;
                            continue;
                        }
                    }
                    coalesced.push((start, end));
                }

                // A file whose every range is empty owns nothing. Refused here, per file, so it
                // cannot silently vanish from a node that also owns real bytes of another file.
                if coalesced.is_empty() {
                    return Err(Self::unsupported(
                        node_id,
                        "all byte ranges of a parquet file are empty",
                    ));
                }
                if coalesced == [(0, file_size)] {
                    scan_files.push(ScanFile {
                        path: path.clone(),
                        range: None,
                    });
                } else {
                    for (start, end) in coalesced {
                        scan_files.push(ScanFile {
                            path: path.clone(),
                            range: Some((start, end - start)),
                        });
                    }
                }
            }
            self.resolved.insert(node_id, scan_files);
        }
        Ok(())
    }

    /// Rejects scan-range params outside the supported `FILES()`-query slice.
    fn check_params(
        node_id: i32,
        params: &TBrokerScanRangeParams,
        desc: &DescriptorTable,
    ) -> Result<()> {
        // Only FILES() *query* scans are plain reads; LOAD and FILES_INSERT carry
        // load semantics (strict mode, transforms) this translation does not model.
        if params.file_scan_type != Some(TFileScanType::FILES_QUERY) {
            return Err(Self::unsupported(
                node_id,
                "only FILES() query scans are supported",
            ));
        }
        // A FILES() query sets `use_broker` explicitly: `Some(false)` is direct
        // access (what Sirius's reader does), `Some(true)` routes through a broker
        // process, and an absent value also selects the broker filesystem. Require
        // explicit direct access.
        if params.use_broker != Some(false) {
            return Err(Self::unsupported(
                node_id,
                "only direct (non-broker) file access is supported",
            ));
        }
        // Flexible column mapping is name-based with null filling for missing
        // columns — semantics a positional/by-name `parquet_scan` cannot reproduce.
        if params.flexible_column_mapping == Some(true) {
            return Err(Self::unsupported(
                node_id,
                "flexible column mapping is not supported",
            ));
        }
        // Each destination slot must be a direct passthrough of the file column of
        // the *same name*. The emitted read carries no per-column expression, and
        // the reader binds parquet columns to the destination names, so:
        //   - a cast, default, or other transform (anything but a bare slot
        //     reference) would be silently dropped, and
        //   - a bare reference to a differently-named source column would read the
        //     wrong column under that name.
        // Reject both rather than produce wrong values.
        if let Some(exprs) = params.expr_of_dest_slot.as_ref() {
            for (dest_slot_id, expr) in exprs {
                let slot_ref = match expr.nodes.as_slice() {
                    [node] if node.node_type == TExprNodeType::SLOT_REF => node.slot_ref.as_ref(),
                    _ => None,
                };
                let Some(slot_ref) = slot_ref else {
                    return Err(Self::unsupported(
                        node_id,
                        "scan column with a cast or transform is not supported",
                    ));
                };
                let dest_name = desc
                    .slot(params.dest_tuple_id, *dest_slot_id)?
                    .output_name();
                let src_name = desc
                    .slot(slot_ref.tuple_id, slot_ref.slot_id)?
                    .output_name();
                if dest_name != src_name {
                    return Err(Self::unsupported(
                        node_id,
                        "renamed or reordered column mapping is not supported",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Rejects a broker range outside the supported local-parquet slice.
    fn check_range(node_id: i32, desc: &TBrokerRangeDesc) -> Result<()> {
        if desc.format_type != TFileFormatType::FORMAT_PARQUET {
            return Err(Self::unsupported(
                node_id,
                "only parquet broker scan ranges are supported",
            ));
        }
        // A FILES() query carries a broker file descriptor (even for local paths);
        // a stream (or other) descriptor is a load shape, not a readable file scan.
        if desc.file_type != TFileType::FILE_BROKER {
            return Err(Self::unsupported(
                node_id,
                "only broker-descriptor file scan ranges are supported",
            ));
        }
        // StarRocks appends path-derived columns after the physical parquet
        // columns; `parquet_scan` over the path alone would not produce them, so
        // the descriptor slot order would no longer match.
        if desc
            .columns_from_path
            .as_ref()
            .is_some_and(|columns| !columns.is_empty())
        {
            return Err(Self::unsupported(
                node_id,
                "path-derived columns (columns_from_path) are not supported",
            ));
        }
        // Parquet compression is per-page inside the file; an outer compression_type on the
        // range describes a compressed *container* the reader would have to unwrap first.
        // The FE leaves it unset (or NO_COMPRESSION) for plain parquet files.
        if desc.compression_type.is_some_and(|compression| {
            compression != starrocks_thrift::types::TCompressionType::NO_COMPRESSION
                && compression != starrocks_thrift::types::TCompressionType::UNKNOWN_COMPRESSION
        }) {
            return Err(Self::unsupported(
                node_id,
                "an outer compression_type on a parquet scan range is not supported",
            ));
        }
        Self::check_local_path(node_id, &desc.path)
    }

    /// Rejects an HDFS scan range outside the supported slice: a byte range of a parquet data
    /// file of an Iceberg table, read by column name with nothing added or removed.
    fn check_hdfs_range(node_id: i32, range: &THdfsScanRange) -> Result<()> {
        if range.file_format != Some(THdfsFileFormat::PARQUET) {
            return Err(Self::unsupported(
                node_id,
                "only parquet HDFS scan ranges are supported",
            ));
        }
        // Position deletes, equality deletes and deletion vectors remove rows the data file
        // still holds; reading the file alone would return them.
        if range
            .delete_files
            .as_ref()
            .is_some_and(|files| !files.is_empty())
            || range
                .delete_column_slot_ids
                .as_ref()
                .is_some_and(|slots| !slots.is_empty())
            || range.deletion_vector_descriptor.is_some()
        {
            return Err(Self::unsupported(
                node_id,
                "Iceberg delete files are not supported",
            ));
        }
        // The BE fills these columns from the range, not from the file; `parquet_scan` would
        // not find them under their names.
        if range
            .identity_partition_slot_ids
            .as_ref()
            .is_some_and(|slots| !slots.is_empty())
        {
            return Err(Self::unsupported(
                node_id,
                "identity partition columns filled from the scan range are not supported",
            ));
        }
        if range
            .extended_columns
            .as_ref()
            .is_some_and(|columns| !columns.is_empty())
        {
            return Err(Self::unsupported(
                node_id,
                "extended columns filled from the scan range are not supported",
            ));
        }
        // A split read through a JNI reader, or one that is a serialized metadata-table split,
        // is not a plain read of the named file.
        if range.use_iceberg_jni_metadata_reader == Some(true) || range.serialized_split.is_some() {
            return Err(Self::unsupported(
                node_id,
                "Iceberg metadata-table scan ranges are not supported",
            ));
        }
        Ok(())
    }

    /// Rejects non-local URI schemes and glob metacharacters in a scan path.
    fn check_local_path(node_id: i32, path: &str) -> Result<()> {
        // `parquet_scan` treats `*`, `?` and `[` as globs; an already-expanded
        // literal path containing them would re-expand and read the wrong files.
        if path.contains(['*', '?', '[']) {
            return Err(Self::unsupported(
                node_id,
                "glob metacharacters in scan paths are not supported",
            ));
        }
        // Only local files reach Sirius's reader without access configuration. Allow
        // a bare path and the local `file:` forms; reject every other scheme
        // (s3://, hdfs://, hdfs:/, oss://, ...) and any non-local `file://`
        // authority, whose credentials/endpoints are not propagated.
        //
        // A scheme is `<scheme>:` immediately followed by `/` (so a bare path or a
        // filename containing `:` is not mistaken for one).
        if let Some(colon) = path.find(':') {
            let scheme = &path[..colon];
            let after = &path[colon + 1..];
            let is_scheme = after.starts_with('/')
                && scheme
                    .bytes()
                    .next()
                    .is_some_and(|b| b.is_ascii_alphabetic())
                && scheme
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'));
            if is_scheme {
                if !scheme.eq_ignore_ascii_case("file") {
                    return Err(Self::unsupported(
                        node_id,
                        "only local file paths are supported",
                    ));
                }
                // `file://<authority>/...`: only an empty authority or `localhost`
                // is local. `file:/...` (no `//`) has no authority and is local.
                if let Some(after_slashes) = after.strip_prefix("//") {
                    let authority = after_slashes.split('/').next().unwrap_or_default();
                    if !(authority.is_empty() || authority.eq_ignore_ascii_case("localhost")) {
                        return Err(Self::unsupported(
                            node_id,
                            "only local file paths are supported",
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// Builds an [`TranslateError::UnsupportedScanRange`] for `node_id`.
    fn unsupported(node_id: i32, reason: &'static str) -> TranslateError {
        TranslateError::UnsupportedScanRange { node_id, reason }
    }
}
