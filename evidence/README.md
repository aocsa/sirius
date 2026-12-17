# Sirius #2978 · Q9 at SF100000

**The isolated Q9 check passed.** On one four-GPU GB200 node, the [#2978 narrowing update](https://github.com/sirius-db/sirius/pull/2978) added 0.54 seconds to the mean (+0.25%). Both updated runs fell inside the baseline range and below the 237.45 s limit. With two samples per build, the result supports a pass against the benchmark limit, without establishing a small speedup or slowdown.

## Node 13 · December 17, 2026 UTC

| Build | First run (s) | Second run (s) | Mean (s) | Mean vs. 219.86 s reference |
|---|---:|---:|---:|---:|
| A · v5 at `4e5033af1` | 214.543 | 210.598 | 212.571 | −3.32% |
| B · A plus the narrowing change at `a7a3536b6` | 212.964 | 213.252 | 213.108 | −3.07% |

We ran A1, B1, B2, A2 in fresh sessions. Both builds used `allow_gds: false`, cuCascade `ee66883f1` and v5’s existing late lookup rewrite. The baseline was pinned before v5 advanced to `7d32b5a46`. This comparison covers only the change to the narrowing rule on the pinned base. The full TPC-H total and other scales were outside this check.

- All four reference comparisons matched all 175 rows. The largest relative difference was 7.7 × 10⁻¹⁵ with a tolerance of 10⁻⁶.
- The six read checks ranged from 37.51 to 43.12 GB/s. There were no timeouts, recorded task computation intervals of ten seconds or more, `[error]` lines or `cuFile arena` lines. GPU tasks retried after memory pressure on both builds.
- The four workers together sent 14.53 and 19.47 GB of source data to disk on A, and 12.98 and 0 GB on B. These samples show no consistent increase in spill volume.
- All workers logged both narrowing and late lookup. The dynamic filter and deferred scan records matched across trials, as did the first 22 available pipeline labels. Some traces end early, so the full plans cannot be compared from these logs alone.

## Why we repeated the comparison

A read test alone did not catch the problem on node 16. The direct read checks on either side of B1 reached 37.63 and 41.27 GB/s. During B1 all four workers held `GPU_SCAN(10)` for 94.3–95.1 s. The longest intervals ended around 22:01:19 UTC. B1 took 311.383 s. The identical build then took 204.818 s on B2, a 106.565 s difference. B1 also sent 85.43 GB of source data to disk, compared with zero on B2. There were no logged spill I/O errors on either run.

That meets the benchmark's storage-stall rule. We retained the entire node 16 series for diagnosis and excluded it from the timing verdict. The trace shows where the workers waited. It cannot identify the underlying storage fault or establish why an earlier check on a different staging build was slower. Node 17 failed CUDA initialization before a query started and contributed no measurements.

## Verify the evidence

See [the method and pinned inputs](METHOD.md), [all eight measured runs](runs.csv), [answers](answers.csv), [read checks](read-checks.csv) and [long task intervals](long-intervals.json). Run the following commands from the extracted directory to check file integrity and recompute the comparison using only Python’s standard library.

```sh
sha256sum -c SHA256SUMS
python3 check.py
```
