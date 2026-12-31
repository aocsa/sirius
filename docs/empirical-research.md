# Empirical research

When an issue has more than one plausible fix, build two versions.
Run each on a zeno node: correctness vs DuckDB, unit tests, and the affected TPC-H queries.
Pick the winner by those results, not by opinion.
Record both versions, the numbers, and why the loser lost in the PR description.
If a check couldn't run, write "not checked", never "passed".
