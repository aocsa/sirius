Run the translator tests from `experimental/starrocks`:

```sh
pixi run -e cn cargo test -p starrocks-plan-translator
```

The optional execution test runs the translated plan in DuckDB. It checks distinct
BIGINT sum/count values through sort materialization, a projection, and repeated
and computed final outputs. It tests Substrait execution on CPU; it does not require
a Sirius build or audit GPU operators.

Install DuckDB in a Python environment and install its Substrait extension once:

```sh
python3 -c 'import duckdb; duckdb.connect().execute("INSTALL substrait FROM community")'
PYTHON=/path/to/python3 pixi run -e cn cargo test -p starrocks-plan-translator \
  execute_same_type_aggregate_sort_and_project_outputs -- --ignored
```

`recorded_fragments.rs` translates fragments the FE actually sent. Its fixtures are thrift
binary files re-encoded from the CN's `SIRIUS_CN_DUMP_FRAGMENTS` Debug dumps. To add one,
convert the dump with the cn env's thrift compiler on the path:

```sh
pixi run -e cn python3 crates/starrocks-plan-translator/tests/fixtures/debug_to_thrift.py \
  fragment-0112.txt crates/starrocks-plan-translator/tests/fixtures/<dir>/<name>.bin
```

The fixtures under `fixtures/tpch-sf10000-iceberg` are fragments of TPC-H q05 that a StarRocks
4.1.8 FE planned over Iceberg tables (a hadoop catalog whose tables hold the Parquet files
through `add_files`) for 4 CNs, with `enable_connector_incremental_scan_ranges = false`. A
translate-only CN decoded them with these 4.1.3 Thrift definitions and wrote them back in the
binary protocol. Their scan nodes are `HDFS_SCAN_NODE`s and their scan ranges `THdfsScanRange`s.
