# Design principles

1. Correct before fast: a GPU result must match plain DuckDB exactly; when in doubt, fall back to CPU.
2. Fall back, never fail: anything the GPU can't run goes to DuckDB's CPU path transparently.
3. No speed claim without numbers: performance changes cite TPC-H results from a zeno GPU node.
4. Small and traceable: one issue, one focused PR, following CONTRIBUTING.md.
5. Build on Super Sirius: read the architecture doc for a subsystem before changing it.
