"""Summarize one completed four-worker join. -1 means unavailable, never zero."""
import json
import math
from pathlib import Path
import re


_TIMINGS = ("planning_ms", "execution_ms", "startup_ms", "end_to_end_ms")
_PHASE = ("add_us", "complete_us", "wait_us", "result_us", "total_us", "rss_kib")
_TRAFFIC = ("sent_bytes", "received_bytes", "sent_batches", "received_batches")
_SPILL = ("spill_host_bytes", "spill_disk_bytes", "spill_bytes", "spill_physical_bytes")
_FILTERS = tuple("df_" + name for name in """
    producers_enabled keys_considered membership_filters_built zone_map_filters_built
    publication_attempts publications_finished publications_failed
    publications_skipped_source_not_resident publications_skipped_build_not_whole
    publications_skipped_targets_drained filters_pushed applications_skipped_other_device
    accumulations_started accumulation_publications_finished cached_placements cached_payload_bytes
""".split())
_PEAKS = ("gpu_peak_bytes", "host_peak_bytes", "gpu_initial_peak_bytes",
          "host_initial_peak_bytes", "rss_kib")


def _require(record, fields, where):
    missing = set(fields) - record.keys()
    if missing:
        raise ValueError(f"{where}: missing {', '.join(sorted(missing))}")


def _validate_metrics(metrics, where):
    _require(metrics, _SPILL + _FILTERS, where)
    if metrics["spill_bytes"] != metrics["spill_host_bytes"] + metrics["spill_disk_bytes"]:
        raise ValueError(f"{where}: inconsistent spill_bytes")
    for tier in ("gpu", "host"):
        _require(metrics, (f"{tier}_pools", f"{tier}_peak_bytes", f"{tier}_initial_peak_bytes"), where)
        if metrics[f"{tier}_initial_peak_bytes"] != -1:
            _require(metrics, [f"{tier}_initial_allocated_bytes"], where)
        peak = metrics[f"{tier}_peak_bytes"]
        if peak == -1:  # metrics.hpp can only enumerate a subset of these pools.
            continue
        _require(metrics, [f"{tier}_allocated_bytes"], where)
        pools = [v for k, v in metrics.items() if re.fullmatch(rf"{tier}_pool_\d+_peak_bytes", k)]
        if not pools or len(pools) != metrics[f"{tier}_pools"] or max(pools) != peak:
            raise ValueError(f"{where}: inconsistent {tier} pool peaks")


def _read_rank(path, rank):
    phase = metrics = None
    edges = {}
    done = False
    with path.open(errors="replace") as log:
        for number, line in enumerate(log, 1):
            parts = line.split()
            if not parts or parts[0] not in ("METRIC", "PHASE", "BRIDGE_DONE"):
                continue
            where = f"{path}:{number}"
            if parts[0] == "BRIDGE_DONE":
                if done or len(parts) != 1:
                    raise ValueError(f"{where}: invalid or duplicate BRIDGE_DONE")
                done = True
                continue
            record = {}
            for token in parts[1:]:
                key, _, value = token.partition("=")
                if not key or key in record or not re.fullmatch(r"[0-9]+|-1", value):
                    raise ValueError(f"{where}: invalid or duplicate field {token!r}")
                if value == "-1" and key not in _PEAKS and key != "spill_physical_bytes":
                    raise ValueError(f"{where}: unexpected negative counter {key}")
                record[key] = int(value)
            if record.pop("rank", None) != rank:
                raise ValueError(f"{where}: missing or incorrect rank")
            if parts[0] == "PHASE":
                if phase is not None:
                    raise ValueError(f"{where}: duplicate PHASE")
                _require(record, _PHASE, where)
                phase = record
            elif "edge" in record:
                edge = str(record.pop("edge"))
                if edge in edges:
                    raise ValueError(f"{where}: duplicate METRIC edge={edge}")
                _require(record, _TRAFFIC, where)
                edges[edge] = record
            else:
                if metrics is not None:
                    raise ValueError(f"{where}: duplicate rank METRIC")
                _validate_metrics(record, where)
                metrics = record
    if not done or phase is None or metrics is None or not edges:
        raise ValueError(f"{path}: expected BRIDGE_DONE, PHASE, rank METRIC and edge METRIC")
    return dict(rank=rank, **metrics, **phase, edges=edges)


def summarize(dest: Path) -> dict:
    """Skew is the range of total_us. Any unknown rank makes its aggregate unknown."""
    path = dest / "timings.json"
    timings = json.loads(path.read_text())
    if not isinstance(timings, dict):
        raise ValueError(f"{path}: expected an object")
    _require(timings, _TIMINGS, path)
    result = {}
    for key in _TIMINGS:
        value = timings[key]
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            raise ValueError(f"{path}: invalid {key}")
        result[key] = value

    ranks = [_read_rank(dest / f"rank-{i}.log", i) for i in range(4)]
    for key in _PEAKS + _SPILL + _FILTERS:
        values = [r[key] for r in ranks]
        aggregate = max if key in _PEAKS else sum
        result[key] = -1 if -1 in values else aggregate(values)

    # Only participating ranks open an edge. Keep idle edges and reconcile each
    # one separately so opposite discrepancies cannot cancel across edges.
    edges = {}
    for rank in ranks:
        for edge, traffic in rank["edges"].items():
            totals = edges.setdefault(edge, dict.fromkeys(_TRAFFIC, 0))
            for key in _TRAFFIC:
                totals[key] += traffic[key]
    for totals in edges.values():
        totals["consistent"] = (totals["sent_bytes"] == totals["received_bytes"] and
                                totals["sent_batches"] == totals["received_batches"])

    elapsed = [r["total_us"] for r in ranks]
    result.update(
        skew_ms=(max(elapsed) - min(elapsed)) / 1000,
        filters_pushed=result["df_filters_pushed"],
        peer_bytes=sum(e["sent_bytes"] for e in edges.values()),
        peer_received_bytes=sum(e["received_bytes"] for e in edges.values()),
        peer_batches=sum(e["sent_batches"] for e in edges.values()),
        peer_received_batches=sum(e["received_batches"] for e in edges.values()),
        peer_consistent=all(e["consistent"] for e in edges.values()),
        per_edge=edges, per_rank=ranks,
    )
    result["unknown_fields"] = [key for key, value in result.items() if value == -1]
    return result
