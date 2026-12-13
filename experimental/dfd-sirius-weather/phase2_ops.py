"""Build private Sirius operator probes; no source or Ninja target is modified."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import csv
from pathlib import Path
import shlex
import subprocess


# Reuse the existing row-count walk, and stop the timer only after Sirius's own
# stream sync. No extra batch leases, device synchronization or device events.
HOOKS = {
    "pipeline/gpu_pipeline_task.cpp": [
        ("void log_operator_data(", "phase2_ops::tick log_operator_data("),
        ('std::string batch_rows = "";', 'phase2_ops::tick rows = 0;\n  std::string batch_rows = "";'),
        ("batch_rows += std::to_string(view.num_rows())",
         "if (phase2_ops::enabled) rows += view.num_rows();\n        batch_rows += std::to_string(view.num_rows())"),
        ("extra_info);\n    return;", "extra_info);\n    return -1;"),
        ("extra_info);\n}", "extra_info);\n  return rows;\n}"),
        ("log_operator_data(op, operator_input_data,", "auto trace_in = log_operator_data(op, operator_input_data,"),
        ("auto start = std::chrono::high_resolution_clock::now();", """
  auto trace_start = phase2_ops::now();
  if (trace_start) phase2_ops::probe_begin = 0;
  auto start = std::chrono::high_resolution_clock::now();"""),
        ("auto end      = std::chrono::high_resolution_clock::now();", """
  auto trace_end = phase2_ops::now();
  auto end      = std::chrono::high_resolution_clock::now();"""),
        ('log_operator_data(op, *operator_output_data, pipeline, task_id, "produced", extra_info);', """
  auto trace_out = log_operator_data(op, *operator_output_data, pipeline, task_id, "produced", extra_info);
  if (trace_start) {
    phase2_ops::record(op.get_name(), trace_start, trace_end, trace_in, trace_out,
                       op.get_operator_id(), task_id);
    phase2_ops::record("join_probe", phase2_ops::probe_begin, trace_end,
                       phase2_ops::probe_rows, trace_out, op.get_operator_id(), task_id);
  }"""),
    ],
    "op/sirius_physical_hash_join.cpp": [
        ("auto const& build_batch_ro = input_batches[1];\n      auto build_keys_result =", """
      auto trace_build = phase2_ops::now();
      auto const& build_batch_ro = input_batches[1];
      auto build_keys_result ="""),
        ("// batches to proceed.", """// batches to proceed.
        if (trace_build) phase2_ops::record("join_build", trace_build, phase2_ops::now(),
                                           build_keys.num_rows(), -1, get_operator_id());"""),
        ("// Hash table is built, we can process probe batches.", """
      if (phase2_ops::enabled) phase2_ops::probe_begin = phase2_ops::now();
      // Hash table is built, we can process probe batches."""),
        ("left_full = get_cudf_table_view(input_batches[0]);\n\n      if (join_type", """
      left_full = get_cudf_table_view(input_batches[0]);
      if (phase2_ops::enabled) phase2_ops::probe_rows = left_full.num_rows();
      if (join_type"""),
        ("} else {  // STANDARD HASH JOIN", """} else {  // STANDARD HASH JOIN
    if (phase2_ops::enabled) phase2_ops::point("join_standard", get_operator_id());"""),
    ],
    "op/sirius_physical_exchange_sink.cpp": [
        ("_service->send(_stream, to, batches[i], /*wait_for_room=*/true, number);", """
      auto trace_send = phase2_ops::now();
      _service->send(_stream, to, batches[i], /*wait_for_room=*/true, number);
      phase2_ops::record(to == self ? "send_local" : "send_peer", trace_send,
                         phase2_ops::now(), -1, -1, _stream, to);
    """, 2),
    ],
    "op/sirius_physical_exchange_source.cpp": [
        ("bool waiting_for_gate = false;", """bool waiting_for_gate = false;
  phase2_ops::tick empty_since = 0;
  exchange::stream_id trace_stream{};
  void stop_wait() {
    if (empty_since) {
      phase2_ops::record("exchange_input_wait", empty_since, phase2_ops::now(), -1, -1, trace_stream);
      empty_since = 0;
    }
  }"""),
        ("_service->attach(_stream,", "_state->trace_stream = _stream;\n  _service->attach(_stream,"),
        ("if (!s->expects(from) ||", "if (!s->ordered) s->stop_wait();\n      if (!s->expects(from) ||"),
        ("done = s->all_ended();", "done = s->all_ended();\n      if (done) s->stop_wait();"),
        ("finished = _state->all_ended();", """finished = _state->all_ended();
    if (open && !finished && !_state->empty_since) _state->empty_since = phase2_ops::now();"""),
    ],
    "plan/waiting_scan.cpp": [
        ("_pending.fetch_sub(1);", """if (_pending.fetch_sub(1) == 1)
      phase2_ops::point("filter_open", reinterpret_cast<std::uintptr_t>(this));"""),
        ("// Walk on to a build side,", "phase2_ops::blocked(this);\n  // Walk on to a build side,"),
        ("if (_pending.load() != 0) { return nullptr; }",
         "if (_pending.load() != 0) { phase2_ops::blocked(this); return nullptr; }"),
    ],
    "op/dynamic_filter/sirius_dynamic_filter.cpp": [
        ("_channel->filter_count.fetch_add(1, std::memory_order_release);", """
  _channel->filter_count.fetch_add(1, std::memory_order_release);
  phase2_ops::point("filter_published", col_idx);"""),
    ],
    "op/dynamic_filter/dynamic_filter_publisher.cpp": [
        ("merge.merge(membership, stream);", """
  auto trace_merge = phase2_ops::now();
  merge.merge(membership, stream);
  phase2_ops::record("filter_merge", trace_merge, phase2_ops::now());"""),
    ],
    "op/scan/dynamic_filter_merge.cpp": [
        ("struct application_result_state {", """struct application_result_state {
  phase2_ops::tick trace_start = 0, trace_end = 0;"""),
        ('nvtx_scoped_range nvtx_range{"dynfilter::apply_output"};', """
  result->trace_start = phase2_ops::now();
  nvtx_scoped_range nvtx_range{"dynfilter::apply_output"};"""),
        ("complete_observations(*result);", "result->trace_end = phase2_ops::now();\n  complete_observations(*result);"),
        ("if (!result.completed) { return; }", """if (!result.completed) { return; }
  if (phase2_ops::enabled && any_contributed(result))
    phase2_ops::record("filter_applied", result.trace_start, result.trace_end,
                       result.residual_rows, result.final_rows);"""),
        ("_gate.record_decode_keep_ratio(rows_before, rows_after, generation, complete);", """
  phase2_ops::point("filter_decode_sample", generation, rows_before, rows_after);
  _gate.record_decode_keep_ratio(rows_before, rows_after, generation, complete);"""),
    ],
}


def build(commands, build, dest):
    lines = commands.splitlines()
    header = Path(__file__).resolve().with_suffix(".hpp")

    def compile_one(path):
        line, = (line for line in lines if line.endswith("/src/" + path))
        cmd = shlex.split(line)
        source = Path(cmd[-1])
        text = source.read_text()
        for anchor, replacement, *count in HOOKS[path]:
            if text.count(anchor) != (count[0] if count else 1):
                raise RuntimeError(f"Unrecognized phase 2 site in {path}: {anchor}")
            text = text.replace(anchor, replacement)
        copy = dest.resolve() / ("ops_" + source.name)
        copy.write_text(f'#include "{header}"\n' + text)
        obj = str(copy.with_suffix(".o"))
        original = cmd[cmd.index("-o") + 1]
        cmd = [arg.replace(original, obj) for arg in cmd]
        cmd[-1] = str(copy)
        subprocess.run(cmd, cwd=build, check=True)
        return obj

    with ThreadPoolExecutor(max_workers=4) as pool:
        return list(pool.map(compile_one, HOOKS))


def _rank_events(path):
    blocked, opened = {}, {}
    with path.open(newline="") as f:
        reader = csv.reader(f, delimiter="\t")
        if next(reader, None) != "name start_ns end_ns rows_in rows_out id task".split():
            raise ValueError(f"Missing or invalid trace header: {path}")
        for name, begin, end, rows_in, rows_out, key, _ in reader:
            begin, end = int(begin), int(end)
            if begin <= 0 or end < begin:
                raise ValueError(f"Invalid interval: {path}:{reader.line_num}")
            if name == "filter_blocked":
                blocked[key] = min(begin, blocked.get(key, begin))
                continue
            if name == "filter_open":
                opened[key] = end
            yield name, (begin, end, int(rows_in), int(rows_out))
    # A waiting_scan can open without ever being demanded. Conversely, a
    # scheduler probe may race the last decrement; never infer negative time.
    for key, begin in blocked.items():
        if key not in opened:
            raise ValueError(f"Unmatched filter block: {path}")
        yield "filter_wait", (begin, max(begin, opened[key]), -1, -1)


def _union_ns(events):
    total = end = 0
    for start, stop, *_ in sorted(events):
        if stop > end:
            total += stop - max(start, end)
            end = stop
    return total


def _stats(events):
    def rows(index):
        return (sum(e[index] for e in events)
                if all(e[index] >= 0 for e in events) else None)

    return {
        "count": len(events),
        "union_ms": _union_ns(events) / 1e6,
        "first_ns": min(e[0] for e in events),
        "last_ns": max(e[1] for e in events),
        "rows_in": rows(2),
        "rows_out": rows(3),
    }


def _summarize(groups):
    result = {name: _stats(events) for name, events in groups.items()}
    # Uppercase names are the native operator.execute intervals. Nested probes
    # (e.g. join_build) and exchange sends outside execute are deliberately separate.
    ops = [e for name, events in groups.items() if name.isupper() for e in events]
    covered = _union_ns(ops)
    if ops:
        result["all_operators"] = {"count": len(ops), "union_ms": covered / 1e6}
    aggregates = [e for name, events in groups.items()
                  if name.endswith(("AGGREGATE", "GROUP_BY")) for e in events]
    if aggregates:
        result["aggregate"] = {"count": len(aggregates), "union_ms": _union_ns(aggregates) / 1e6}
    for name in ("filter_wait", "exchange_input_wait", "send_peer"):
        if name in groups:
            result[name]["outside_operators_ms"] = (_union_ns(ops + groups[name]) - covered) / 1e6
    return result


def summarize(dest):
    """Rank-local and same-host cross-rank wall-time unions; absent sites are omitted."""
    all_events = defaultdict(list)
    ranks = {}
    for path in sorted(Path(dest).glob("rank-*.ops.tsv")):
        rank = str(int(path.name.split(".")[0].removeprefix("rank-")))
        groups = defaultdict(list)
        for name, event in _rank_events(path):
            groups[name].append(event)
            all_events[name].append(event)
        ranks[rank] = _summarize(groups)
    return {
        "ranks": ranks, "union": _summarize(all_events),
        "limitations": [
            "Host steady clock through native operator stream sync, not GPU busy time. Categories overlap.",
            "join_build/probe split only for streaming BUILD_PROBE, not opaque standard cuDF joins.",
            "EXCHANGE_SINK covers partition/routing, not wire packing. send_peer includes enqueue and possible backpressure, not transfer completion.",
            "Wait spans are demand to input/end or build gate opening, not thread stalls. Outside operators can overlap I/O or other work.",
            "filter_applied counts committed mask applications. Decode samples are separate, not exhaustive. Rows count operator visits, not unique input.",
        ],
    }
