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
binary files. A CN started with `SIRIUS_CN_DUMP_FRAGMENTS=<dir>` writes every fragment it
receives there twice, as `fragment-<pid>-<seq>.bin` (thrift binary, a fixture as it is) and as
`fragment-<pid>-<seq>.txt` (Debug format, to read). To turn an older dump that has only the
`.txt` into a fixture, convert it with the cn env's thrift compiler on the path:

```sh
pixi run -e cn python3 crates/starrocks-plan-translator/tests/fixtures/debug_to_thrift.py \
  fragment-0112.txt crates/starrocks-plan-translator/tests/fixtures/<dir>/<name>.bin
```

`stage_view` joins the recorded instances of a query into its plan of stages and prints it; it
fails if the instances disagree about an exchange. It reads `.bin` files, or directories of
them, such as the dump directories of every CN of a cluster:

```sh
pixi run -e cn cargo run -p starrocks-plan-translator --example stage_view -- \
  crates/starrocks-plan-translator/tests/fixtures/weather-4cn
```
