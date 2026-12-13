"""Private Phase 2 Parquet probes. Only backend completion rows contribute bytes."""
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import csv
import shlex
import subprocess


def _hooks():
    # (anchor, replacement[, expected occurrences]). A changed native site
    # must break the build, not quietly produce a zero counter.
    def after(anchor, code, count=1):
        return anchor, anchor + "\n" + code, count

    def before(anchor, code):
        return anchor, code + "\n" + anchor

    def span(call, path, route):
        return (call, f"""auto const p2_start = phase2_io::start();
    {call}
    if (p2_start) phase2_io::record({path}, "span", "{route}", 0, 0, 0, p2_start);""")

    yield "src/op/scan/parquet_scan_core.cpp", [
        span("""auto result =
      cudf::io::read_parquet(std::move(sources), std::move(metadatas), opts, stream, mr_ref);""",
             "bindings.front()->file_path", "read_parquet"),
        span("""table = std::move(
        cudf::io::read_parquet(std::move(cudf_sources), std::move(metadatas), opts, stream, mr_ref)
          .tbl);""", "split.rg_slices[read.slices.front()].file_path", "read_parquet"),
        after("auto const& slice = split.rg_slices[read.slices[i]];",
              'if (!slice.datasource) phase2_io::record(slice.file_path, "backend", "cudf");'),
        after("bindings.push_back(&slice);",
              'if (!slice.datasource) phase2_io::record(slice.file_path, "backend", "cudf");'),
    ]
    yield "src/op/scan/parquet_materialize.cpp", [
        before("auto result =\n      reader.materialize_all_columns(",
               "auto const p2_decode = phase2_io::start();"),
        before("auto result = reader.materialize_all_columns(",
               "auto const p2_decode = phase2_io::start();"),
        ("return std::move(result.tbl);",
         """if (p2_decode) phase2_io::record(path_of(sources.front()), "span", "bulk_decode",
                                           0, 0, 0, p2_decode);
    return std::move(result.tbl);""", 2),
        span("""auto [table, _] =
    cudf::io::read_parquet(std::move(cudf_sources), std::move(metadatas), opts, stream, mr);""",
             "path_of(sources.front())", "read_parquet"),
        ("return materialize_bulk(sources, options, ranges, stream, mr);",
         """auto const p2_begin = phase2_io::start();
    auto p2_table = materialize_bulk(sources, options, ranges, stream, mr);
    if (p2_begin) phase2_io::record(path_of(sources.front()), "span", "bulk", 0, 0, 0, p2_begin);
    return p2_table;"""),
    ]
    yield "src/op/scan/table_scan/parquet_physical_profile.cpp", [
        before("auto const observed_identity = source.get_io_object().identity_cache_key();",
               """auto const p2_begin = phase2_io::start();
  bool p2_hit = false;
  if (p2_begin && !cache_hit) cache_hit = &p2_hit;"""),
        before("return {result, result->built_for_identity};",
               """if (p2_begin) phase2_io::record(source.get_io_object().object_path(), "footer",
                      *cache_hit ? "hit" : "miss", 0, 0, 0, p2_begin);"""),
        before("return cudf::io::parquet::fetch_footer_to_host(source);",
               "phase2_io::footer_scope p2_footer;"),
    ]
    yield "cucascade/src/io/uring/uring_reactor.cpp", [
        after("request->enqueued_at = std::chrono::steady_clock::now();",
              """if (phase2_io::enabled() && !request->empty() && request->front().kind == io_op_kind::read) {
    auto tag = request->priority == io_priority::low ? "prefetch" : phase2_io::purpose();
    phase2_io::group(request->coordinator.get(), tag);
    phase2_io::record(request->obj->object_path(), "enqueue", tag, 0, bytes);
  }"""),
        after("bool used_fixed{false};", "  phase2_io::ns p2_begin{0};"),
        before("auto submit_slots = [&](std::vector<int> const& indexes) {",
               """auto p2_submit = [&](std::vector<int> const& ids) {
      if (auto begin = phase2_io::start())
        for (int id : ids) slots[static_cast<std::size_t>(id)].p2_begin = begin;
    };"""),
        before("ring.submit(indexes.size(), inflight);", "p2_submit(indexes);"),
        before("auto const count = prepared.size();", "p2_submit(prepared);"),
        after("if (slot.op == nullptr || slot.state != slot_state::reading) continue;",
              """if (slot.p2_begin && !slot.op->is_flush() && !slot.op->is_write()) {
          auto const end = phase2_io::now();
          auto const& req = slot.op->request;
          phase2_io::record(req.obj->object_path(),
            slot.op->use_odirect ? "uring_direct" : "uring_buffered",
            phase2_io::group(req.coordinator.get()), req.io_rng.offset + slot.bytes_read,
            req.io_rng.size - slot.bytes_read, result, slot.p2_begin, end);
        }"""),
        before("auto const result = ::pread(file.buffered_handle(),",
               "auto const p2_begin = phase2_io::start();"),
        after("                                static_cast<off_t>(offset + completed));\n    if (result < 0) {",
              """auto const p2_errno = errno;
      if (p2_begin) phase2_io::record(file.object_path(), "pread", phase2_io::purpose(),
        offset + completed, bytes - completed, -p2_errno, p2_begin);
      errno = p2_errno;"""),
        before("if (result == 0) break;",
               """if (p2_begin) phase2_io::record(file.object_path(), "pread", phase2_io::purpose(),
      offset + completed, bytes - completed, result, p2_begin);"""),
    ]
    yield "cucascade/src/io/cufile/cufile_reactor.cpp", [
        ("n = _transport->read(work.file->cufile_handle(), buffer, stop - from, from, buffer_offset);",
         """auto const p2_begin = phase2_io::start();
      n = _transport->read(work.file->cufile_handle(), buffer, stop - from, from, buffer_offset);
      if (p2_begin) phase2_io::record(work.file->object_path(), "cufile", "demand",
                                     from, stop - from, n, p2_begin);"""),
    ]

    # Scalar host/device buffer overloads delegate to these pointer overloads.
    # The bridge wraps a promise; timing the outer deferred future as well
    # (e.g. join_exact on bulk) would count the same wait twice.
    ds = [
        after("if (_io_ctx && _io_object) { _io_ctx->metadata_store().open_observed(*_io_object); }",
              """if (phase2_io::enabled() && _io_ctx && _io_object) {
    auto const t = _io_ctx->type();
    phase2_io::record(_io_object->object_path(), "backend",
      t == io_context_type::uring ? "uring" : t == io_context_type::cufile ? "cufile" :
      t == io_context_type::restful ? "restful" : "s3rdma");
  }"""),
        ("explicit joining_future(std::future<T> read) noexcept : _read(std::move(read)) {}",
         """joining_future(std::future<T> read, phase2_io::join timer) noexcept
    : _read(std::move(read)), _timer(std::move(timer)) {}"""),
        ("T operator()() { return _read.get(); }", "T operator()() { return _timer.get(_read); }"),
        after("std::future<T> _read;", "  phase2_io::join _timer;"),
        ("bridge_semi_to_std(Producer&& producer)", "bridge_semi_to_std(const io_object& obj, Producer&& producer)"),
        before("auto sf = std::forward<Producer>(producer)();", "phase2_io::join p2_timer(obj);"),
        ("joining_future<size_t>{std::move(fut)}", "joining_future<size_t>{std::move(fut), std::move(p2_timer)}"),
        ("return bridge_semi_to_std([&] {", "return bridge_semi_to_std(*_io_object, [&] {", 4),
        after("size_t datasource::host_read(size_t offset, size_t size, uint8_t* dst)\n{",
              '  if (phase2_io::enabled()) phase2_io::record(_io_object->object_path(), "request", phase2_io::purpose(), offset, size);'),
        ("return std::move(_io_ctx->host_read_async_io(*_io_object, offset, size, dst)).get();",
         """auto future = _io_ctx->host_read_async_io(*_io_object, offset, size, dst);
  auto const p2_start = phase2_io::enabled() && !future.is_ready() ? phase2_io::now() : 0;
  auto n = std::move(future).get();
  if (p2_start) phase2_io::record(_io_object->object_path(), "wait", phase2_io::purpose(), 0, 0, 0, p2_start);
  return n;"""),
        before("auto* cache = _io_ctx->cache();\n  if (cache == nullptr || !_io_ctx->can_use_fs_cache())",
               """if (phase2_io::enabled()) for (auto const& r : ranges)
    phase2_io::record(_io_object->object_path(), "hint", "prefetch",
                      static_cast<std::size_t>(r.offset()), static_cast<std::size_t>(r.size()));"""),
    ]
    for anchor, vector in [
        ("std::future<size_t> datasource::host_read_async(size_t offset, size_t size, uint8_t* dst)\n{", False),
        ("::cuda::stream_ref stream{stream_arg};", False),
        ("io_priority priority)\n{\n  return bridge_semi_to_std", True),
    ]:
        code = 'if (phase2_io::enabled()) '
        if vector:
            code += 'for (auto const& r : ranges) '
        code += 'phase2_io::record(_io_object->object_path(), "request", phase2_io::purpose(), '
        code += 'r.offset(), r.size());' if vector else 'offset, size);'
        if vector:
            ds.insert(0, (anchor, anchor.replace("return bridge", code + "\n  return bridge"), 2))
        else:
            ds.append(after(anchor, code))
    yield "cucascade/src/cudf/datasource.cpp", ds

    cache = [
        after("auto const waited     = std::chrono::steady_clock::now() - wait_start;",
              """if (phase2_io::enabled()) {
        using namespace std::chrono;
        auto const begin = duration_cast<nanoseconds>(wait_start.time_since_epoch()).count();
        phase2_io::record(obj.object_path(), "wait", "prefetch", 0, 0, 0, begin,
                          begin + duration_cast<nanoseconds>(waited).count());
      }"""),
        ("return std::move(future).get();",
         """auto const p2_start = phase2_io::enabled() && !future.is_ready() ? phase2_io::now() : 0;
  auto n = std::move(future).get();
  if (p2_start) phase2_io::record(obj.object_path(), "wait", phase2_io::purpose(), 0, 0, 0, p2_start);
  return n;"""),
        before("auto io_future = _io_ctx->host_device_readv_async_io(*req.obj, std::move(prepared));",
               """if (phase2_io::enabled()) {
    phase2_io::record(req.obj->object_path(), "prefetch", "batches");
    for (auto const& s : prepared)
      phase2_io::record(req.obj->object_path(), "prefetch", "issued", s.offset(), s.size());
  }"""),
        before("(*done_owner)({ok, resident});",
               """if (phase2_io::enabled()) phase2_io::record(req.obj->object_path(), "prefetch",
          !ok ? "failed" : resident ? "resident" : "partial");"""),
    ]
    for prefix in ("n_", ""):
        for counter, outcome in [("hits", "hit"), ("loads", "fill"), ("misses", "miss")]:
            cache.append(after(f"++{prefix}{counter};",
                               f'if (phase2_io::enabled()) phase2_io::record(obj.object_path(), "cache", "{outcome}", needed.offset, needed.size);'))
    yield "cucascade/src/io/cache/fs_cache.cpp", cache


def build(commands, build, dest):
    """Compile copies with the checkout's exact flags, never writing its objects."""
    dest = Path(dest).resolve()
    header = Path(__file__).resolve().with_suffix(".hpp")
    jobs = []
    for path, edits in _hooks():
        cmd, = (shlex.split(line) for line in commands.splitlines() if line.endswith("/" + path))
        source = Path(cmd[-1])
        text = source.read_text()
        for anchor, replacement, *counts in edits:
            if text.count(anchor) != (counts or [1])[0]:
                raise RuntimeError(f"Unrecognized I/O site in {path}: {anchor!r} ({text.count(anchor)})")
            text = text.replace(anchor, replacement)
        copy = dest / ("phase2_" + source.name)
        copy.write_text(f'#include "{header}"\n' + text)
        obj = str(copy.with_suffix(".o"))
        old = cmd[cmd.index("-o") + 1]
        cmd = [arg.replace(old, obj) for arg in cmd[:-1]]
        jobs.append((cmd + ["-iquote", str(source.parent), str(copy)], obj))
    with ThreadPoolExecutor(max_workers=7) as pool:
        pending = [pool.submit(subprocess.run, cmd, cwd=build, check=True) for cmd, _ in jobs]
        for task in pending:
            task.result()
    return [obj for _, obj in jobs]


def _union(intervals):
    merged = []
    for start, end in sorted(intervals):
        if not merged or start > merged[-1][1]:
            merged.append([start, end])
        elif end > merged[-1][1]:
            merged[-1][1] = end
    return merged


def _duration(intervals):
    return sum(end - start for start, end in _union(intervals))


def _outside(spans, holes):
    """Subtract holes on the same thread before unioning across threads."""
    holes = iter(_union(holes))
    hole = next(holes, None)
    for start, end in _union(spans):
        while hole and hole[0] < end:
            if hole[0] > start:
                yield start, hole[0]
            start = max(start, hole[1])
            if start >= end:
                break
            hole = next(holes, None)
        if start < end:
            yield start, end


class _Stats:
    def __init__(self):
        self.count = Counter()
        self.backends = set()
        self.methods = Counter()
        self.intervals = defaultdict(list)
        self.scans = defaultdict(list)
        self.waits = defaultdict(list)

    def add(self, thread, start, end, kind, tag, size, result):
        c = self.count
        span = start, end
        if kind == "backend":
            self.backends.add(tag)
        elif kind in {"uring_direct", "uring_buffered", "pread", "cufile"}:
            # Each CQE / syscall contributes its returned bytes exactly once.
            # Retries and EOF can have a nonzero requested size but no data.
            c["backend_attempts"] += 1
            c["backend_requested_bytes"] += size
            c["backend_errors"] += int(result < 0)
            c["short_reads"] += int(0 <= result < size)
            if result > 0:
                self.methods[kind] += result
                c["observed_completed_bytes"] += result
                c[f"{tag}_completed_bytes"] += result
                self.intervals["active_read"].append(span)
        elif kind == "request":
            c["requested_ranges"] += 1
            c["requested_bytes"] += size
            c[f"{tag}_requested_bytes"] += size
        elif kind == "enqueue":
            c["uring_enqueued_bytes"] += size
        elif kind == "hint":
            c["prefetch_hint_bytes"] += size
        elif kind == "prefetch":
            c[f"prefetch_{tag}"] += 1
            if tag == "issued":
                c["prefetch_requested_bytes"] += size
        elif kind == "cache":
            c[f"cache_{tag}_pieces"] += 1
            c[f"cache_{tag}_bytes"] += size
        elif kind in {"span", "footer"}:
            name = tag if kind == "span" else "footer"
            c[f"{name}_calls"] += 1
            if kind == "footer":
                c[f"footer_{tag}"] += 1
            self.intervals[name].append(span)
            self.scans[thread].append(span)
        elif kind == "wait":
            self.waits[thread].append(span)
            self.intervals["demand_wait"].append(span)
            self.intervals[f"join_{tag}"].append(span)
        else:
            raise ValueError(f"unknown I/O event {kind}")

    def result(self, query_seconds, missing=False):
        c = self.count
        unknown = []
        if missing:
            unknown.append("missing rank trace")
        if not self.backends:
            unknown.append("no instrumented Parquet datasource")
        for name in sorted(self.backends - {"uring", "cufile"}):
            unknown.append(f"no backend completion probe for {name}")
        if c["uring_enqueued_bytes"] and not c["backend_attempts"]:
            unknown.append("no observed read completion")
        completed = None if unknown else c["observed_completed_bytes"]
        active = _union(self.intervals["active_read"])
        duration = sum(end - start for start, end in active)
        waits = self.intervals["demand_wait"]
        other_scan = [span for t, scans in self.scans.items()
                      for span in _outside(scans, self.waits[t])]
        exposed = _duration(_outside(waits, other_scan))
        counts = {name: c[name] for name in (
            "requested_bytes", "requested_ranges", "metadata_requested_bytes", "demand_requested_bytes",
            "prefetch_hint_bytes", "prefetch_requested_bytes", "backend_requested_bytes",
            "backend_attempts", "observed_completed_bytes", "backend_errors", "short_reads",
            "footer_hit", "footer_miss", "read_parquet_calls", "bulk_decode_calls",
            "cache_hit_bytes", "cache_fill_bytes", "cache_miss_bytes")}
        counts.update(c)
        for tag in ("metadata", "demand", "prefetch"):
            counts[f"{tag}_completed_bytes"] = None if unknown else c[f"{tag}_completed_bytes"]
        return {
            **counts,
            "backends": sorted(self.backends),
            "completed_bytes": completed,
            "observed_bytes_by_method": dict(self.methods),
            "prefetch_batches_outstanding": (c["prefetch_batches"] - c["prefetch_resident"]
                                              - c["prefetch_partial"] - c["prefetch_failed"]),
            "active_read_ns": duration if not unknown else None,
            "active_read_intervals": len(active),
            "bytes_per_active_second": completed * 1e9 / duration if duration and not unknown else None,
            "bytes_per_query_second": completed / query_seconds if query_seconds and not unknown else None,
            "demand_wait_ns": _duration(waits) if not unknown else None,
            "prefetch_wait_ns": _duration(self.intervals["join_prefetch"]) if not unknown else None,
            "metadata_wait_ns": _duration(self.intervals["join_metadata"]) if not unknown else None,
            "exposed_wait_ns": exposed if not unknown else None,
            **{name + "_ns": _duration(self.intervals[name])
               for name in ("read_parquet", "bulk", "bulk_decode", "footer")},
            "unknowns": unknown,
        }


def summarize(dest, query_seconds=None):
    """One host's rank traces, with every elapsed metric unioned at its own scope."""
    dest = Path(dest)
    totals = _Stats()
    by_rank = defaultdict(_Stats)
    by_table = defaultdict(_Stats)
    by_pair = defaultdict(_Stats)
    for file in sorted(dest.glob("rank-*.io.tsv")):
        rank = file.name[5:-7]
        stats = by_rank[rank]
        with file.open(newline="") as stream:
            rows = csv.reader(stream, delimiter="\t", quoting=csv.QUOTE_NONE)
            if next(rows, []) != "thread start_ns end_ns kind detail offset bytes result path".split():
                raise ValueError(f"invalid I/O trace header: {file}")
            for tid, start, end, kind, tag, offset, size, result, path in rows:
                start, end, size, result = map(int, (start, end, size, result))
                if end < start or size < 0:
                    raise ValueError(f"invalid I/O event: {file}:{rows.line_num}")
                # TPC-H files are <replica>/<table>/part-*.parquet.
                table = path.rsplit("/", 2)[-2] if "/" in path else "unknown"
                for scope in (totals, stats, by_table[table], by_pair[rank, table]):
                    scope.add((rank, tid), start, end, kind, tag, size, result)
    expected = {file.stem[5:] for file in dest.glob("rank-*.log")}
    missing = sorted(expected - by_rank.keys())
    ranks = {}
    for rank, stats in by_rank.items():
        ranks[rank] = stats.result(query_seconds)
        ranks[rank]["per_table"] = {t: s.result(query_seconds)
                                    for (r, t), s in by_pair.items() if r == rank}
    return {
        "totals": totals.result(query_seconds, bool(missing)),
        "per_table": {t: s.result(query_seconds, bool(missing)) for t, s in by_table.items()},
        "per_rank": ranks,
        "missing_ranks": missing,
        "clock": "steady_clock ns (Linux CLOCK_MONOTONIC)",
        "scope": "Parquet datasource reads through worker finish; not physical disk or NIC bytes.",
        "active_read": "Union of successful submission-to-CQE reap and synchronous backend calls.",
        "exposed_wait": ("Union of consumer joins and prefetch waits outside nonwaiting host "
                         "reader spans at the same scope; not GPU idle or query critical path."),
        "decode": "read_parquet includes I/O and decode; only bulk isolates decode. Host time only.",
    }
