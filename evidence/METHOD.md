# Q9 comparison method

## Builds

- A is the [v5 commit](https://github.com/aocsa/sirius/commit/4e5033af191433facde1945ea5c63d90c3c8afee) `4e5033af191433facde1945ea5c63d90c3c8afee` (tree `01e9d370d5bc73e58b78b2fb0d9a4fee60e2588f`). This was the published v5 head at the start of testing. The branch advanced to `7d32b5a46` while the test was running. We held both builds at the original base.
- B is A plus the narrowing update from [Sirius #2978](https://github.com/sirius-db/sirius/pull/2978) at `a7a3536b6fecd5710a5a13697287afaf18a37bc4`. The local candidate was `88c11b67f931e1d9e0c8014e07730ffaeb89c400` (tree `99d69345a7344603aa4b8e9c04f4f30bd03a9fac`). The local commit is an identifier for this test. Reproduce its tree using the public inputs below.
- Both pin cuCascade `ee66883f1f2a4f96440c48897997f11dda85234e` and DuckDB `8d78114e90a53823803660bf821f6073ac87da8c`. Both explicitly disable GDS for spills. Both keep the existing v5 late lookup optimization and have narrowing enabled. The standalone PR removes the late lookup code, which v5 also obtains independently. Applying that deletion here would change two optimizations at once.
- Only the narrowing implementation, its header, two test files and two documentation entries differ. This isolates the selectivity and reference indexing changes. It does not measure the original benefit of enabling narrowing.

To reconstruct the candidate in a clean, disposable Sirius clone, fetch the two pinned commits, then apply only the narrowing commit. The zero-context documentation patch keeps v5's adjacent late lookup descriptions. Check the result against the tree hash above.

```bash
git fetch https://github.com/aocsa/sirius.git 4e5033af191433facde1945ea5c63d90c3c8afee
git fetch https://github.com/sirius-db/sirius.git a7a3536b6fecd5710a5a13697287afaf18a37bc4
git checkout --detach 4e5033af191433facde1945ea5c63d90c3c8afee
pr=a7a3536b6fecd5710a5a13697287afaf18a37bc4
git diff "$pr^" "$pr" -- src/transparent/push_narrowing_expressions.cpp src/transparent/push_narrowing_expressions.hpp test/cpp/planner/test_push_narrowing_expressions.cpp test/cpp/integration/test_gpu_execution_narrowing_expression_pushdown.cpp | git apply --index
git diff -U0 "$pr^" "$pr" -- docs/super-sirius/configuration.md | git apply --index --unidiff-zero
git write-tree
```

## Repeat the run

1. Use a single GB200 node with four workers, one per GPU. Build Sirius and the gateway in a private RAM-disk tree. Use the same compiler, dependency versions and release settings for both arms.
2. Use TPC-H SF100000 with floating-point money columns, Parquet input and a shared GPFS source and spill volume. Use the attached YAML with `@SPILL@` replaced by an isolated directory. Enable Parquet footer statistics. Set the gateway minimum to four workers, enable downstream-first priority and set the statement timeout to 900 seconds.
3. Check the node with 31 direct reads of 2 GiB each in parallel across lineitem files. Require at least 20 GB/s. Check each node on allocation, immediately before each sample and again after the comparison. This tests reads, while spill writes have a different access pattern.
4. For each sample, start a fresh gateway session. Before timing, run `SELECT count(*) FROM read_parquet('<lineitem>/*.parquet')` and create the table views. The expected count is 599,999,969,200. Run only Q9 once. Measure client wall time for the query, result fetch and Parquet export. Use the same query and data layout for every sample.
5. Run the Q9-only comparison in order A1, B1, B2, A2. This balances the mean against a linear time trend. Rebuild the library and gateway at each change of commit and verify the checked-out revision before each run. If every worker holds a scan for at least 90 s in a trial, or the query times out at 900 s, retain the data for diagnosis and repeat the comparison on another healthy node. This occurred on node 16 during B1.
6. Compare the sorted result rows to the SF100000 reference with the project's numeric comparator (relative tolerance 1e-6). Each result has 175 rows. Record errors independently of answer correctness. Check for `[error]` and `cuFile arena` lines, scan stalls and timeouts.

Use [the Sirius Q9 query](https://github.com/sirius-db/sirius/blob/a7a3536b6fecd5710a5a13697287afaf18a37bc4/test/performance/tpch_queries/orig/q9.sql) with the benchmark's `%green%` part-name pattern in place of `%yellow%`. To reproduce the hash, collapse each whitespace sequence into a single space and remove surrounding whitespace and the final semicolon. The timed SQL has SHA-256 `21ab9b8e1e28254f456ed90b5cdb034da49afb303db9911ca908d444d4dcb20e`. The reference answer file has SHA-256 `1da2f86a76c82c7bb581caa0311956f7c3b88dc0bf3c4cd0bfae71697b27ed21`.

## Reading the tables

- `runs.csv` contains all timed trials in execution order. B versus A is 100 times the ratio of their arithmetic means minus 100. A negative value means B took less time. Calculate this separately within each node. Only the repeat on node 13 contributes to the timing verdict. The small sample size limits conclusions to this run. The separate reference column uses 219.86 s, the historical best v5 time for Q9. The per-query ceiling is 237.4488 s (+8%).
- `answers.csv` records row counts, match status and the largest relative difference reported by the comparator.
- `read-checks.csv` records node health samples. Rates are decimal GB/s.
- `worker-metrics.csv` reports per-worker QueryEnd counters. Source bytes measure uncompressed volume sent to a tier. Stored bytes are the storage counter after any compression and overhead. Disk service seconds add up per-transfer times that can overlap. Host monitor seconds sum the reported elapsed times of nonempty host downgrade requests. The time of the first logged nonempty host request is relative to the first recorded planning event with a 250 ms margin. An empty entry means no such request was observed. Neither sum is a direct measure of query time lost to storage. OOM retries count logged GPU task reschedules.
- `planning.json` compares dynamic filter and deferred scan records and includes the common prefix of available pipeline labels. The operator trace can end before the full plan is recorded. The evidence cannot establish full plan equality. The coordinator worker can log the rewrite twice.
- `task-intervals.csv` summarizes recorded computation intervals by trace. Trace numbers are arbitrary within each sample and do not map to worker IDs. Some operator labels are unavailable. The stall check looks for a 90-second scan hold on every worker or a 900-second timeout. It cannot detect every source of filesystem contention.
- `long-intervals.json` records a separate check of task computation intervals lasting at least ten seconds, including intervals still open at the end of each trace. Each trial lists four traces in the same order as `task-intervals.csv`. The summaries group intervals by pipeline, with counts, ranges of start and end times in UTC, and the longest duration. An empty list means no long interval.

No input data, absolute file paths, raw logs or credentials are included. Run `python3 check.py` in this directory to validate the tables and recalculate the comparison.
