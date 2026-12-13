"""Opt-in exchange diagnostics; these observations do not replace the strict traffic gate."""
import csv
from pathlib import Path
import shlex
import subprocess as sp


def inject(path, text):
    """Instrument private source copies only, after the normal traffic hooks."""
    if Path(path).name == "exchange_service.cpp":
        hooks = {
            "running->send(stream, to, std::move(batch), wait_for_room, number);": """
  std::uint64_t ledger_local_id = 0;
  if (phase2_ledger::enabled) {
    phase2_ledger::resolved.reset();
    if (batch) ledger_local_id = batch->get_batch_id();
  }
  @""",
            "++t.sent_batches;": """@
    if (phase2_ledger::enabled)
      phase2_ledger::account({true, stream, _worker, to, phase2_ledger::resolved},
                             bytes, ledger_local_id);
    """,
            "++t.received_batches;": """@
                                if (phase2_ledger::enabled)
                                  phase2_ledger::account({false, stream, from, _worker, batch},
                                                         bytes, data->get_batch_id());
                                """,
        }
    elif Path(path).name == "transport.cpp":
        hooks = {
            "bool copy_done{false};": """@
    phase2_ops::tick p2_copy{}, p2_ready{};""",
            "frame_run send_frames;": """@
    phase2_ops::tick p2_posted{};""",
            "batch->copy_range(": "auto const p2_copy = phase2_ops::now();\n        @",
            "p.next_k += n;": "staged.back().p2_copy = p2_copy;\n        @",
            "f.copy_done = true;": """@
        f.p2_ready = phase2_ops::now();
        phase2_ops::record("pack_until_ready", f.p2_copy, f.p2_ready);""",
            "writes.push_back(": "auto const p2_post = phase2_ops::now();\n        @",
            "case fabric::write_status::done:": """@
          phase2_ops::record("transport_write", it->p2_posted, phase2_ops::now());""",
            "auto out         = outgoing_batch::make": "auto const p2_plan = phase2_ops::now();\n  @",
            "auto const bytes = out->stream_bytes();": """@
  phase2_ops::record("pack_plan", p2_plan, phase2_ops::now());""",
            "_room.wait(lock, [&] {": """const auto p2_blocked = wait_for_room && e.queued_bytes &&
      e.queued_bytes + bytes > e.opts.max_queued_bytes ? phase2_ops::now() : 0;
  @""",
            "auto& positions = e.sent[to][stream];": """phase2_ops::record("queue_full", p2_blocked, phase2_ops::now());
  @""",
            "e.queued_bytes += bytes;": """@
  if (phase2_ledger::enabled) {
    phase2_ledger::resolved = slot.batch;
    phase2_ledger::layout({true, stream, worker(), to, slot.batch}, held->header(), false);
  }""",
            "f.send_frame += n;": """writes.back().p2_posted = p2_post;
        phase2_ops::record("ready_to_post", f.p2_ready, p2_post);
        f.p2_ready = phase2_ops::now();
        if (phase2_ledger::enabled)
          phase2_ledger::transfer({true, f.message.stream, fab.worker(), f.peer, f.message.batch},
                                  bytes);
        @""",
            "at, recv_ring.frame(m.recv_frame), m.bytes, ::cuda::stream_ref{recv_stream.value()});": """@
      if (phase2_ledger::enabled)
        phase2_ledger::transfer({false, m.stream, std::get<0>(key), fab.worker(), m.batch},
                                m.bytes);""",
            "landings.erase(it);": """if (phase2_ledger::enabled)
        phase2_ledger::layout({false, stream, from, fab.worker(), batch}, *l.header,
                              l.in->tier() == cucascade::memory::Tier::HOST);
      @""",
        }
    else:
        return text
    for anchor, replacement in hooks.items():
        if text.count(anchor) != 1:
            raise RuntimeError(f"Unrecognized ledger site in {path}: {anchor}")
        text = text.replace(anchor, replacement.replace("@", anchor))
    return (f'#include "{Path(__file__).resolve().with_suffix(".hpp")}"\n'
            f'#include "{Path(__file__).resolve().with_name("phase2_ops.hpp")}"\n' + text)


def build(commands, build, dest):
    path = "src/exchange/transport.cpp"
    cmd, = (shlex.split(line) for line in commands.splitlines() if line.endswith("/" + path))
    copy = dest.resolve() / "transport.cpp"
    copy.write_text(inject(path, Path(cmd[-1]).read_text()))
    obj = str(copy.with_suffix(".o"))
    original = cmd[cmd.index("-o") + 1]
    cmd = [arg.replace(original, obj) for arg in cmd]
    cmd[-1] = str(copy)
    sp.run(cmd, cwd=build, check=True)
    return [obj]


_KEY = ("query", "stream", "sender", "receiver", "batch")
_TOTALS = """
sent_batches received_batches sent_bytes received_bytes delta_bytes
pairs missing duplicates unresolved byte_mismatches row_mismatches
layout_mismatches transfer_mismatches host_landings gpu_landings
logical_bytes packed_bytes posted_bytes copied_bytes gpu_sent_bytes
gpu_received_bytes host_received_bytes host_padding_bytes unexplained_bytes
unexplained_abs_bytes unexplained_pairs
""".split()


def _totals():
    return dict.fromkeys(_TOTALS, 0) | {"attribution": {}}


def _compare(send, recv, stats):
    """Classify only after both independent transfer totals match the packed length."""
    stats["pairs"] += 1
    stats["logical_bytes"] += send["logical"]
    stats["packed_bytes"] += send["packed"]
    delta = recv["bytes"] - send["bytes"]
    stats["byte_mismatches"] += delta != 0
    row_error = send["rows"] != recv["rows"] or not send["rows"]
    layout_error = (send["headers"] != 1 or recv["headers"] != 1 or
                    not send["alignment_ok"] or not recv["alignment_ok"] or
                    send["logical"] != recv["logical"] or send["logical"] > send["packed"] or
                    send["packed"] != recv["packed"])
    transfer_error = (not send["writes"] or send["writes"] != recv["writes"] or
                      not (send["packed"] == send["transfer"] == recv["transfer"] == recv["packed"]))
    stats["row_mismatches"] += row_error
    stats["layout_mismatches"] += layout_error
    stats["transfer_mismatches"] += transfer_error
    if row_error or layout_error or transfer_error:
        return "inconsistent_transport"
    if send["tier"] != "gpu" or recv["tier"] not in ("gpu", "host"):
        return "unknown_representation"
    if recv["tier"] == "host":
        # seal() passes stream_bytes as host_table_allocation::data_size.
        # Attribute only the exact gaps, never an unexplained allocation residual.
        if send["bytes"] == send["logical"] and recv["bytes"] == send["packed"]:
            stats["host_padding_bytes"] += delta
            return "host_alignment_padding" if delta else "host_equal"
        return "host_unexplained"
    return "gpu_equal" if not delta else "gpu_unexplained"


def summarize(dest):
    """Pair across worker files. Signed deltas are receive minus send, in bytes."""
    dest = Path(dest)
    ranks, batches, edges, examples = set(), {}, {}, []
    for path in sorted(dest.glob("rank-*.ledger.tsv")):
        rank = int(path.name.split(".")[0].removeprefix("rank-"))
        with path.open(newline="") as f:
            reader = csv.DictReader(f, delimiter="\t")
            if not reader.fieldnames or not {"writes", "alignment_ok"}.issubset(reader.fieldnames):
                raise ValueError(f"Invalid ledger header: {path}")
            ranks.add(rank)
            for raw in reader:
                side = raw.pop("side")
                tier = raw.pop("tier")
                if raw["batch"] == "unresolved":
                    raw["batch"] = "-1"
                row = {k: int(v) for k, v in raw.items()}
                row["tier"] = tier
                edge = str(row["edge"])
                key = tuple(row[k] for k in _KEY)
                sender = side == "send"
                if (side not in ("send", "receive") or rank != row["sender" if sender else "receiver"]
                        or row["sender"] == row["receiver"] or (not sender and row["batch"] < 0)):
                    raise ValueError(f"Invalid ledger endpoint: {path}:{reader.line_num}")
                if edge not in edges:
                    edges[edge] = _totals()
                stats = edges[edge]
                prefix = "sent" if sender else "received"
                stats[prefix + "_batches"] += row["counted"]
                stats[prefix + "_bytes"] += row["bytes"]
                stats["posted_bytes" if sender else "copied_bytes"] += row["transfer"]
                if tier in ("gpu", "host") and not sender:
                    stats[tier + "_landings"] += row["headers"]
                    stats[tier + "_received_bytes"] += row["bytes"]
                if sender and tier == "gpu":
                    stats["gpu_sent_bytes"] += row["bytes"]
                pair = batches.setdefault(key, {})
                if pair and next(iter(pair.values()))["edge"] != row["edge"]:
                    raise ValueError(f"Inconsistent ledger edge: {path}:{reader.line_num}")
                if side in pair:
                    pair[side]["counted"] += row["counted"]
                    pair[side]["headers"] += row["headers"]
                    pair[side]["bytes"] += row["bytes"]
                else:
                    pair[side] = row

    for key, pair in batches.items():
        send, recv = pair.get("send"), pair.get("receive")
        stats = edges[str((send or recv)["edge"])]
        delta = (recv or {}).get("bytes", 0) - (send or {}).get("bytes", 0)
        if key[-1] == -1:
            stats["unresolved"] += send["counted"]
            reason = "unresolved"
        elif any(r["counted"] > 1 or r["headers"] > 1 for r in pair.values()):
            stats["duplicates"] += 1
            reason = "duplicate"
        elif not send or not recv or not send["counted"] or not recv["counted"]:
            stats["missing"] += 1
            reason = "missing_send" if not send or not send["counted"] else "missing_receive"
        else:
            reason = _compare(send, recv, stats)
        attr = stats["attribution"].setdefault(reason, dict(batches=0, delta_bytes=0))
        attr["batches"] += 1
        attr["delta_bytes"] += delta
        stats["delta_bytes"] += delta
        if reason not in ("gpu_equal", "host_equal", "host_alignment_padding"):
            stats["unexplained_pairs"] += 1
            stats["unexplained_bytes"] += delta
            stats["unexplained_abs_bytes"] += abs(delta)
        if reason not in ("gpu_equal", "host_equal") and attr["batches"] <= 2:
            examples.append(dict(reason=reason, delta_bytes=delta, send=send, receive=recv))

    result = _totals()
    for stats in edges.values():
        for field in _TOTALS:
            result[field] += stats[field]
        for reason, counts in stats["attribution"].items():
            attr = result["attribution"].setdefault(reason, dict(batches=0, delta_bytes=0))
            for name, value in counts.items():
                attr[name] += value
    expected = {int(p.stem.removeprefix("rank-")) for p in dest.glob("rank-*.log")}
    for key in batches:
        expected.update(key[2:4])
    return dict(**result, per_edge=edges, examples=examples, ranks=sorted(ranks),
                missing_ranks=sorted(expected - ranks))
