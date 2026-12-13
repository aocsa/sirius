# Phase 2: prioritize Parquet read amplification

**Decision:** First test a more selective range-merge and prefetch policy for the io_uring backend. Leave the join topology and filtering policy fixed in that experiment. Q12 is limited primarily by storage service on this node's NVMe and NFS, not by peer payload. The filter does useful work and reduces memory pressure, but it operates after most of the bytes are already read. This is not a recommendation to disable it.

## Ranking and evidence

1. **Storage and over-read — high confidence on this workload.** The same four-rank SF100 query took 0.574 s on tmpfs, 7.069 s on NVMe and 16.448 s on NFS with filters off (medians). The three tiers returned the same rows and moved the same 2.332 GB between ranks. Changing storage alone moved latency nearly 29×. Independent count sinks on the same projected splits took 0.372 / 0.100 s (lineitem / orders) on RAM, 5.912 / 1.155 s on NVMe and 13.793 / 2.633 s on NFS. These separate controls include a small count and gather; they are not components to add to the original wall time.
2. **Startup — high confidence for cold end-to-end latency.** NVMe SF100 filter-off planning took 0.624 s and fresh worker startup 5.535 s; total elapsed including teardown was 14.419 s. The execution timer starts only at the release of initialized workers. Persistent workers are outside this experiment.
3. **Join, exchange and synchronization — real costs, mostly overlapped on disk.** Waiting for the global filter cut 150 million orders to 3,063,522 probe rows. Hash join host intervals fell from 88 to 8 ms and peer sends from 2.332 to 0.159 GB, yet active read time was 6.963 vs 6.960 s. On the last-finishing rank just 8.8 vs 2.4 ms of exchange intervals were outside backend read activity. Do not attribute exchange input waits (3.55 vs 4.13 s) to transfers: producers can still be reading. No queue-capacity stall was recorded. On RAM, more exchange work was exposed; the paired effect varied in sign.

### SF100 storage measurements

30 measured trials, five off/build pairs per tier, alternating policy order and rotating tiers. Below, times are medians with observed min–max in parentheses. The paired difference is the median of within-pair build minus off times, not the difference of medians. Rates are decimal GB/s, off then build. The first pair of rates divides completed backend bytes by the union of active read intervals; the second divides by execution wall time.

- **NVMe:** 7.069 (7.064–7.078) vs 7.077 (7.065–7.088) s. Paired +8.6 ms, range −12.6 to +21.1. Active 1.774 / 1.774; wall 1.747 / 1.745 GB/s.
- **RAM:** 0.574 (0.567–0.605) vs 0.553 (0.529–0.607) s. Paired −39.8 ms, range −57.5 to +39.6. Active 52.49 / 51.21; wall 21.49 / 22.33 GB/s. These are memory service rates.
- **NFS:** 16.448 (16.402–17.110) vs 16.623 (16.129–17.280) s. Paired +68.8 ms, range −476.9 to +427.6. Active 0.755 / 0.748; wall 0.751 / 0.743 GB/s. No tier showed an improvement in every pair.

The source tables contained 29.74 GB. At SF100 with filtering off, workers requested 4.850 GB and completed 12.348 GB on NVMe, **2.55×** as much. Across files and ranks, 4.843 GB of unique requested offsets were covered, 7.451 GB of unique offsets fell outside those requests and only 0.054 GB were repeated reads. Backend callbacks counted successful completions once; request, cache, prefetch and backend counters are not additive. About 10.37 GB of the completed reads were lineitem. The storage backend widens and coalesces adjacent ranges; the evidence identifies over-read, not the fraction attributable to each policy.

**Next experiment:** sweep smaller merge gaps and a maximum extra-byte ratio in a private build, one change at a time, against the same controls. Compare actual completed and distinct bytes, request count, wait intervals, peak memory and paired latency. Fewer bytes alone are not a win if smaller reads reduce throughput. Reject any change that fails row, split, publication or transport checks.

### Critical path and scale confirmation

SF100 NVMe, off → build, inclusive interval unions on a common host clock: scan 6.960 → 6.940 s, lineitem filter 127 → 128 ms, streaming join build 8.6 → 3.1 ms, probe 85.7 → 6.2 ms, aggregation 77 → 26 ms, staging through ready 82 → 80 ms, transport post through completion 142 → 101 ms. Rank completion skew was 26 → 23 ms. Last filter publication occurred at 6.485 s. Publication time is not proven blocking time. The slowest rank's reader waits outside measured compute and exchange were 6.50 → 6.24 s; they can overlap other scan work. These durations **must not be summed**. `audit.jsonl` includes a disjoint interval decomposition on the last-finishing rank, not a reconstructed causal DAG.

On **SF1000 local NVMe**, one confirmatory pair measured 53.788 → 53.522 s. Peer sends fell 23.324 → 1.591 GB and the applied filter reduced 1.5 billion probe rows to 30,639,366. The backend still completed 94.42 → 93.66 GB over 53.23 → 52.80 active seconds at 1.774 GB/s. On the last rank only 39.2 → 6.9 ms of exchange were outside reads. The combined hash join measured 619 → 25 ms. The native standard join path does not expose a reliable separate build/probe split here. This pair confirms the mechanism, not a precise speedup.

The general cuDF reader includes I/O and decode. In separate SF10 Nsight Systems profiles, kernel-or-copy activity covered roughly 24–30 ms per GPU within 874–875 ms elapsed. Name-matched decode, page sizing and decompression covered about 16–19 ms per GPU; these are estimates, not complete decode attribution. The initial quick-exit capture lacked kernels and was discarded; `trace-on` and `trace-off` used explicit post-barrier flushing. Final SF10 calibration versus the original measurement harness was −0.13% off and +1.85% build, one observation each.

## Q5: two byte definitions

At SF1000 the matched 40% and 80% GPU pools each paired 13,058 non-self batches. In the 40% run, 1,535 batches landed in host memory. For 1,509 of them the receive counter included aligned packing gaps omitted from the sending GPU buffer sizes. The extra bytes were 89,880 on edge 1 and 490,008 on edge 5. All **579,888 bytes** were explained. Packed, posted and copied lengths agreed at 169,339,334,900 bytes. No missing, duplicate, unresolved, row or transfer discrepancies occurred. Host downgrades totaled 85.52 GB of logical conversions; no disk downgrade was observed.

The 80% control had no host landings, downgrades or count discrepancy. This establishes a representation-dependent counter mismatch in the reproduction, not data loss. The previous 596,876-byte incident had no batch ledger; its exact cause cannot be proven retroactively. Keep the 40% run excluded under the original strict gate. For future accounting report logical buffer lengths, aligned transfer lengths and allocator usage separately.

## NIXL: unrecognized metadata connections

The earlier 48 trials had 26 warnings; the main Phase 2 instrumented cohort had 27 in 11 of 53 runs. All decoded to `GET / HT`. All 636 directed handshakes completed. The 57 fetch retries and 18 invalidations were not temporally associated with warnings. No recorded exchange errors, failed known peers or tracked lifecycle/slow-call events within ±100 ms of any warning. Warnings occurred between readiness and completion, not teardown. An HTTP-like prefix does not identify a sender. Classify these as unrecognized metadata connections, not confirmed worker disconnects. Keep separate counters for listener diagnostics and peer failures.

## Measurement and acceptance

Four RTX PRO 6000 GPUs on presto-285-gcn-06, one fresh fused process per GPU, host-staged exchange. DuckDB 2.0.1 DOUBLE variant. The main cohort had 55 trials: 6 pilot, 45 storage (6 screens, 6 projected controls, 3 warm-ups, 30 paired), 2 confirmations and 2 Q5 audits. All returned expected results; 54 passed the strict byte gate. Two baseline trials lack lifecycle probes. Auxiliary profiles and final calibration are separate.

The NVMe and NFS client-cold screens had zero resident pages before planning. The planner touched metadata before execution. Repeated trials used uncontrolled client caches after warm-up; about 0.18% of pages were resident at release versus 100% on RAM. Direct reads dominated. Host-wide NVMe block and NFS server-read counters corroborated the paired measurements; no pair crossed the 5% background/disagreement screen. They are not process-specific, and NFS server cache state is unknown. No global caches were flushed. This is shared storage traffic, not inter-node shuffle bandwidth.

Evidence: `/tmp/dist/tpch-phase2/summary.json`, `audit.jsonl`, `storage/`, `confirm/`, `q5/pool{40,80}/ledger.json`, `trace-{on,off}.sqlite`, `final-check/`. The first storage shell reported an EOF after printing all 45 passes because its launcher was edited while running. All 45 artifacts were independently revalidated, including fingerprints, answers, four-rank completion and matching traffic. Both temporary replicas were removed after verification.
