# Project goals

| Goal | Metric | Target | Baseline |
|---|---|---|---|
| Correctness | Result mismatches vs plain DuckDB (TPC-H 22 queries + SQL tests) | 0 | to measure |
| Performance | Per-query TPC-H regression vs last nightly | ≤ 5% (proposed) | nightly channel |
| Stability | `pixi run make test` on a zeno node | 100% pass | to measure |
| Responsiveness | Median age of open bug issues | ≤ 14 days (proposed) | to measure |
