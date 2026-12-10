#!/usr/bin/env python3
"""Write the stage files of one query from a description that states each fragment once.

usage: stages_from_description.py <description.json> <data root> <out dir>

<out dir> receives `query.json` and one `stage-NN.json` per fragment and worker, as the
stage-file reader of test/cpp/plan reads them (test/cpp/starrocks/stages_from_fragments.py makes
the same files from a frontend's plan). The stage files and the result of an earlier run are
removed from it first.

The description:

  { "query": 13,
    "notes": ["free text, not read"],
    "fragments": [
      { "name": "orders", "workers": [0, 1, 2, 3],
        "root": NODE,
        "terminal": { "kind": "exchange_sink", "exchange": 2, "mode": "hash", "keys": [0],
                      "target_set": "join" } },
      ...
      { "name": "root", "workers": [0], "root": NODE,
        "terminal": { "kind": "output", "name": "result" } } ] }

A fragment is one worker set of the stage files, of its name: "workers" is the process (`cn`)
of each of its workers, and every worker runs the same tree. Fragments are listed senders
before receivers. A stage file states no name of its stage: the plan API derives it from the
terminal, `S<exchange>` for a sink and `S:<name>` for an output. A sink's "mode" is "hash" (with
"keys"), "gather" or "broadcast", and its "target_set" the fragment that reads its exchange. A
join's "type" is "inner", "left", "right", "left_semi", "right_semi", "right_anti",
"null_aware_left_anti" or "count", and a date's type is "date32". NODE, its expressions and the
terminal are the stage file's, word for word, less what differs per worker or follows from the
rest, which the script writes:

- a scan's "splits": the `*.parquet` files of <data root>/<table>, in the order of their names
  with the numbers in them compared as numbers, are dealt to the fragment's workers in turn,
  each file whole. A table with fewer files than the fragment has workers is cut instead: each
  worker gets one byte range of every file, and a scan reads the row groups that start in its
  range. A scan that states "splits" itself gives one list per worker instead.
- an exchange source's "sender_set", the fragment that sends on its exchange, and what that
  fragment's sink states of the exchange: its "mode", its "keys" (a hash only) and its
  "target_set".
- "wait": "build" on each runtime filter of a scan: the scan gives no row before the join that
  builds the filter has its build input complete.

A scan may state "disjoint_files_on": an integer column. The script then reads the footer of
every file of the table and stops unless no value of that column can be in two files (the
files' ranges of it, from the column statistics, do not touch). With whole files dealt, that
puts every row of one value on one worker, which a `single` aggregate on the column over the
scan needs, so it refuses a table that is cut. It needs the duckdb module (`pixi run python3`).

A scan may state "predicate": an expression over its columns, which the scan applies itself
in place of a filter above it. The plan API takes comparisons of a column with a literal and
IN lists, joined by "and", and refuses the rest.

A partial aggregate may state "having": the query's HAVING, a predicate over the aggregate's own
output, the keys and then the states. The aggregate drops the groups that it knows whole and that
fail it; the fragment that merges the states still filters them. One of its keys is then the
"disjoint_files_on" column of the scan it reads, through filters and columns that a project
passes on: no group is in two files.

More than one exchange source may read one exchange, in one fragment or in several: each
states `"shared": true` and reads every row the exchange brings its worker, and the rows are
sent one time. The sink's "target_set" names one of the reading fragments.

The script stops with a message on a field, node or expression it does not know, and on:

- a fragment without workers or with one process twice, or two fragments of one name;
- an exchange that two fragments send on, that its target fragment does not read, or that is
  read and never sent on; a gather to a fragment of more than one worker; a reader listed
  before its sender;
- an exchange that more than one exchange source reads where not every one states "shared", a
  source that states it and is the only one, a reader of it whose workers are not the target
  fragment's (a hash sends a row to one of those), and a runtime filter of the query that
  crosses it: the scan would drop the rows for every reader;
- no output or more than one, or an output on more than one worker;
- a column position outside its input: of an expression, a join, aggregate, sort or hash key, a
  measure or a runtime filter, and an exchange source whose columns are not as many as its
  sender's;
- a runtime filter that a scan applies and no inner or left semi join above it, through probe
  inputs, builds, or the reverse. The two are in one fragment, unless both state
  `"scope": "query"`: the scan's fragment may then send, through one or more exchanges, into
  the probe input of the join's fragment, and every fragment on that way has the join's workers;
- a join of type "count" without a "count", the name of its count, or a "count" on any other;
- a "having" on an aggregate that is not partial, or none of whose keys is the
  "disjoint_files_on" column of the scan it reads;
- a join's "filter_merge" without a runtime filter, or one whose numbers, "exchange" and one
  more for each further key position its filters name, are an exchange of the description,
  another merge's or the runner's 1000;
- a join that builds a filter of the query without a "filter_merge" on more than one worker,
  from a build input that is, under filters and projections, a hash exchange: each worker's
  filter would hold its share of the keys only;
- a table without files, or with a file of fewer bytes than the fragment has workers.

Types are left to the plan API: the `[stage_check]` test of test/cpp/plan builds every stage
file of a folder without running it.
"""

import copy
import glob
import json
import os
import re
import sys

# The fields of each node: required, then optional.
NODES = {
    "scan": (
        {"table", "columns"},
        {"runtime_filters", "splits", "disjoint_files_on", "predicate"},
    ),
    "exchange_source": ({"exchange", "columns"}, {"shared"}),
    "join": (
        {"type", "probe", "build", "probe_keys", "build_keys"},
        {"runtime_filters", "filter_merge", "count"},
    ),
    "nested_loop_join": ({"probe", "build"}, set()),
    "filter": ({"input", "predicate"}, set()),
    "project": ({"input", "columns"}, set()),
    "aggregate": ({"input", "phase", "keys", "measures"}, {"having"}),
    "sort": ({"input", "keys"}, set()),
    "top_n": ({"input", "keys", "limit"}, set()),
}
# The fields of each expression that are expressions, then its other fields.
EXPRESSIONS = {
    "col": ((), {"index"}),
    "lit": ((), {"type", "value"}),
    "null": ((), {"type"}),
    "case": (("when", "then", "else"), set()),
    "like": (("input",), {"pattern"}),
    "is_null": (("input",), set()),
    "is_not_null": (("input",), set()),
    "not": (("input",), set()),
    "year": (("input",), set()),
    "cast": (("input",), {"type"}),
    "substring": (("input",), {"start", "length"}),
    "and": (("l", "r"), set()),
    "or": (("l", "r"), set()),
    "cmp": (("l", "r"), {"op"}),
    "arith": (("l", "r"), {"op"}),
}
# Whether a join's output has its probe's columns, and its build's. A "count" join's is its
# build keys and then the count, which its "count" names.
JOINS = {
    "inner": (True, True),
    "left": (True, True),
    "left_semi": (True, False),
    "null_aware_left_anti": (True, False),
    "right_semi": (False, True),
    "right_anti": (False, True),
    "right": (True, True),
    "count": (False, False),
}
INPUTS = ("input", "probe", "build")
RUNNER_EXCHANGE = 1000  # the runner's own stream of each query


def die(message):
    sys.exit("stages_from_description: error: " + message)


def fields(value, where, required, optional=frozenset()):
    """Stop unless `value` is an object of the `required` fields and none but the `optional`."""
    if not isinstance(value, dict):
        die(f"{where}: not an object")
    for name in sorted(required - value.keys()):
        die(f"{where}: missing field '{name}'")
    for name in sorted(value.keys() - required - optional):
        die(f"{where}: unknown field '{name}'")


def kind(value, where, field, known):
    """The object `value`'s `field`, which names one of `known`."""
    if not isinstance(value, dict) or value.get(field) not in known:
        die(f"{where}: '{field}' is not one of {', '.join(known)}")
    return value[field]


def position(value, width, where):
    if not isinstance(value, int) or not 0 <= value < width:
        die(f"{where}: column {value!r} is not one of the input's {width}")


def scope(filter_end, where):
    """Whether the runtime filter end is of the query, not of its fragment."""
    if filter_end.get("scope", "stage") not in ("stage", "query"):
        die(f"{where}: 'scope' is not one of stage, query")
    return filter_end.get("scope") == "query"


def scan_column(n, index):
    """The scan, and its column, that column `index` of `n` is, through filters and the columns
    that a project passes on; None where it is no such column."""
    while n["op"] in ("filter", "project"):
        if n["op"] == "project":
            e = n["columns"][index]["expr"]
            if e["e"] != "col":
                return None
            index = e["index"]
        n = n["input"]
    return (n, index) if n["op"] == "scan" else None


def expression(e, width, where):
    where = f"{where}: {kind(e, where, 'e', EXPRESSIONS)}"
    operands, others = EXPRESSIONS[e["e"]]
    fields(e, where, {"e", *operands} | others)
    if e["e"] == "col":
        position(e["index"], width, where)
    for operand in operands:
        expression(e[operand], width, where)


class Fragment:
    def __init__(self, description, data_root, sent):
        """`sent` is the fragment that sends on each exchange, of those listed before."""
        fields(description, "a fragment", {"name", "workers", "root", "terminal"})
        self.sent = sent
        self.name = description["name"]
        self.workers = description["workers"]
        self.root = description["root"]
        self.terminal = description["terminal"]
        self.data_root = data_root
        if (
            not isinstance(self.workers, list)
            or not self.workers
            or any(not isinstance(cn, int) or cn < 0 for cn in self.workers)
            or len(set(self.workers)) != len(self.workers)
        ):
            die(
                f"fragment {self.name}: 'workers' is not a list of processes, each once"
            )
        # The exchange of each source of the tree, its number of columns, and whether it
        # states the exchange shared.
        self.sources = []
        # The splits of each scan of the tree, one list per worker.
        self.splits = {}
        # The exchange numbers of each join's filter merge: the first, and how many.
        self.merges = []
        self.width, filters = self.node(self.root, f"fragment {self.name}")
        end = f"fragment {self.name}: terminal"
        is_output = (
            kind(self.terminal, end, "kind", ("output", "exchange_sink")) == "output"
        )
        # A filter of the query can be built by a join of a fragment this one sends to.
        self.open_filters = {id for of_query, id in filters if of_query}
        if len(filters) > len(self.open_filters) or (is_output and filters):
            die(
                f"fragment {self.name}: no join builds runtime filter "
                f"{min(filters)[1]}, which a scan applies"
            )
        if is_output:
            fields(self.terminal, end, {"kind", "name"})
            return
        hashed = (
            kind(self.terminal, end, "mode", ("hash", "gather", "broadcast")) == "hash"
        )
        fields(
            self.terminal,
            end,
            {"kind", "exchange", "mode", "target_set"}
            | ({"keys"} if hashed else set()),
        )
        exchange = self.terminal["exchange"]
        if (
            not isinstance(exchange, int)
            or not 0 <= exchange < 1 << 20
            or exchange == RUNNER_EXCHANGE
        ):
            die(
                f"{end}: exchange {exchange!r} is not a number below 2^20 other than "
                f"{RUNNER_EXCHANGE}"
            )
        if hashed and not self.terminal["keys"]:
            die(f"{end}: a hash without keys")
        for key in self.terminal["keys"] if hashed else []:
            position(key, self.width, end)

    def node(self, n, where):
        """The number of columns of `n`'s output, and the runtime filters that the scans under
        it apply and no join under it builds: whether each is of the query, and its id.
        """
        op = kind(n, where, "op", NODES)
        where = f"{where}: {op}"
        fields(n, where, {"op"} | NODES[op][0], NODES[op][1])
        if op == "scan":
            where = f"{where} {n['table']}"
            width = len(n["columns"])
            if "predicate" in n:
                expression(n["predicate"], width, where)
            filters = set()
            for applied in n.get("runtime_filters", []):
                fields(applied, f"{where}: runtime filter", {"id", "column"}, {"scope"})
                position(applied["column"], width, f"{where}: runtime filter")
                filters.add((scope(applied, f"{where}: runtime filter"), applied["id"]))
            self.splits[id(n)] = self.scan_splits(n, where)
            return width, filters
        if op == "exchange_source":
            shared = n.get("shared", False)
            if not isinstance(shared, bool):
                die(f"{where} {n['exchange']}: 'shared' is not true or false")
            self.sources.append((n["exchange"], len(n["columns"]), shared))
            sender = self.sent.get(n["exchange"])
            if sender is None or not sender.open_filters:
                return len(n["columns"]), set()
            if shared:
                die(
                    f"{where} {n['exchange']}: runtime filter {min(sender.open_filters)} "
                    f"crosses it from fragment {sender.name}, and the exchange is shared"
                )
            if sender.workers != self.workers:
                die(
                    f"{where} {n['exchange']}: runtime filter {min(sender.open_filters)} "
                    f"crosses it from fragment {sender.name}, whose workers are not this "
                    "fragment's"
                )
            return len(n["columns"]), {(True, id) for id in sender.open_filters}
        if op in ("join", "nested_loop_join"):
            probe, probe_filters = self.node(n["probe"], where)
            build, build_filters = self.node(n["build"], where)
            if op == "nested_loop_join":
                return probe + build, probe_filters | build_filters
            where = f"{where} {kind(n, where, 'type', JOINS)}"
            if not n["probe_keys"] or len(n["probe_keys"]) != len(n["build_keys"]):
                die(f"{where}: the two key lists are not of one length, at least 1")
            for key in n["probe_keys"]:
                position(key, probe, f"{where}: probe key")
            for key in n["build_keys"]:
                position(key, build, f"{where}: build key")
            of_query = False
            for built in n.get("runtime_filters", []):
                fields(built, f"{where}: runtime filter", {"id", "key"}, {"scope"})
                position(built["key"], len(n["probe_keys"]), f"{where}: runtime filter")
                if n["type"] not in ("inner", "left_semi"):
                    die(f"{where}: this join builds no runtime filter")
                end = (scope(built, f"{where}: runtime filter"), built["id"])
                if end not in probe_filters:
                    die(
                        f"{where}: no scan under the probe input applies runtime filter "
                        f"{built['id']}"
                        + (" of the query" if end[0] else " in this fragment")
                    )
                probe_filters.discard(end)
                of_query = of_query or end[0]
            if "filter_merge" in n:
                self.merge(n, where)
            elif of_query and len(self.workers) > 1:
                source = n["build"]
                while source["op"] in ("filter", "project"):
                    source = source["input"]
                sender = self.sent.get(source.get("exchange"))
                if sender is not None and sender.terminal["mode"] == "hash":
                    die(
                        f"{where}: builds a runtime filter of the query from hash exchange "
                        f"{source['exchange']} without a 'filter_merge'"
                    )
            if (n["type"] == "count") != ("count" in n):
                die(
                    f"{where}: 'count' names the count of a count join, and of no other"
                )
            if n["type"] == "count":
                return len(n["build_keys"]) + 1, probe_filters | build_filters
            keeps_probe, keeps_build = JOINS[n["type"]]
            return (
                probe * keeps_probe + build * keeps_build,
                probe_filters | build_filters,
            )
        width, filters = self.node(n["input"], where)
        if op == "filter":
            expression(n["predicate"], width, where)
        elif op == "project":
            for column in n["columns"]:
                fields(column, f"{where}: column", {"name", "expr"})
                expression(column["expr"], width, f"{where}: {column['name']}")
            width = len(n["columns"])
        elif op == "aggregate":
            kind(n, where, "phase", ("partial", "final", "single"))
            for key in n["keys"]:
                position(key, width, f"{where}: key")
            states = 0
            for measure in n["measures"]:
                fields(measure, f"{where}: measure", {"fn", "column", "name"})
                position(measure["column"], width, f"{where}: {measure['name']}")
                # A partial average is two states, its sum and its count.
                states += 2 if measure["fn"] == "avg" and n["phase"] == "partial" else 1
            width = len(n["keys"]) + states
            if "having" in n:
                expression(n["having"], width, f"{where}: having")
                sources = [scan_column(n["input"], key) for key in n["keys"]]
                if n["phase"] != "partial" or not any(
                    source
                    and source[0].get("disjoint_files_on")
                    == source[0]["columns"][source[1]]["name"]
                    for source in sources
                ):
                    die(
                        f"{where}: 'having' is for a partial aggregate, one of whose keys is "
                        "the 'disjoint_files_on' column of the scan it reads"
                    )
        else:
            for key in n["keys"]:
                fields(key, f"{where}: key", {"column", "desc", "nulls_first"})
                position(key["column"], width, f"{where}: key")
        return width, filters

    def merge(self, join, where):
        where = f"{where}: filter merge"
        merge = join["filter_merge"]
        fields(merge, where, {"exchange", "build_rows"})
        keys = len({built["key"] for built in join.get("runtime_filters", [])})
        if not keys:
            die(f"{where}: the join builds no runtime filter")
        if not isinstance(merge["build_rows"], int) or merge["build_rows"] < 1:
            die(f"{where}: 'build_rows' is not a number of rows, at least 1")
        first = merge["exchange"]
        if not isinstance(first, int) or not 0 <= first or first + keys > 1 << 20:
            die(
                f"{where}: exchange {first!r} and its {keys} number(s) are not below 2^20"
            )
        self.merges.append((first, keys, where))

    def scan_splits(self, scan, where):
        if "splits" in scan:
            if "disjoint_files_on" in scan:
                die(f"{where}: 'disjoint_files_on' is for files that the script deals")
            if len(scan["splits"]) != len(self.workers) or not all(scan["splits"]):
                die(f"{where}: 'splits' is not one list of splits per worker")
            return scan["splits"]
        folder = os.path.join(self.data_root, scan["table"])
        files = sorted(
            glob.glob(os.path.join(folder, "*.parquet")),
            key=lambda path: [
                int(part) if part.isdigit() else part
                for part in re.split(r"(\d+)", os.path.basename(path))
            ],
        )
        if not files:
            die(f"{where}: {folder} has no Parquet file")
        count = len(self.workers)
        if len(files) < count:
            if "disjoint_files_on" in scan:
                die(
                    f"{where}: 'disjoint_files_on' needs whole files, and {folder} has "
                    f"{len(files)} for {count} workers"
                )
            sizes = {path: os.path.getsize(path) for path in files}
            if min(sizes.values()) < count:
                die(f"{where}: a file of {folder} has fewer than {count} bytes")
            return [
                [
                    {
                        "path": path,
                        "offset": size * worker // count,
                        "length": size * (worker + 1) // count - size * worker // count,
                    }
                    for path, size in sizes.items()
                ]
                for worker in range(count)
            ]
        if "disjoint_files_on" in scan:
            check_disjoint(files, scan["disjoint_files_on"], where)
        return [
            [
                {"path": path, "offset": 0, "length": os.path.getsize(path)}
                for path in files[worker :: len(self.workers)]
            ]
            for worker in range(len(self.workers))
        ]

    def stage(self, worker, senders):
        """The stage file of one worker: the tree with this worker's splits, the wait of each
        scan's runtime filters, and on each exchange source the fragment that sends on its
        exchange (`senders`, by exchange) and what that fragment's sink states of it."""

        def of_worker(n):
            out = {
                key: of_worker(value) if key in INPUTS else copy.deepcopy(value)
                for key, value in n.items()
                if key not in ("splits", "disjoint_files_on")
            }
            if n["op"] == "scan":
                out["splits"] = self.splits[id(n)][worker]
                for applied in out.get("runtime_filters", []):
                    applied["wait"] = "build"
            elif n["op"] == "exchange_source":
                sender = senders[n["exchange"]]
                out["sender_set"] = sender.name
                # "keys" is a hash sink's only.
                for stated in ("mode", "keys", "target_set"):
                    if stated in sender.terminal:
                        out[stated] = copy.deepcopy(sender.terminal[stated])
            return out

        return {
            "set": self.name,
            "worker": worker,
            "workers": len(self.workers),
            "cn": self.workers[worker],
            "terminal": self.terminal,
            "root": of_worker(self.root),
        }


def check_disjoint(files, column, where):
    try:
        import duckdb
    except ImportError:
        die(f"{where}: 'disjoint_files_on' needs the duckdb module (pixi run python3)")
    ranges = duckdb.execute(
        "select file_name, min(stats_min_value::bigint), max(stats_max_value::bigint), "
        "count(*) filter (where stats_min_value is null or stats_max_value is null) "
        "from parquet_metadata(?) where path_in_schema = ? group by 1 order by 2, 3",
        [files, column],
    ).fetchall()
    if len(ranges) != len(files):
        die(f"{where}: {len(files) - len(ranges)} file(s) have no column '{column}'")
    for name, _, _, missing in ranges:
        if missing:
            die(f"{where}: {name} has row groups without statistics of '{column}'")
    for (name, _, last, _), (next_name, first, _, _) in zip(ranges, ranges[1:]):
        if last >= first:
            die(
                f"{where}: a value of '{column}' can be in two files: {name} ends at "
                f"{last} and {next_name} starts at {first}"
            )


def main(argv):
    if len(argv) != 4:
        sys.exit(__doc__)
    description_path, data_root, out_dir = argv[1:]
    with open(description_path) as f:
        description = json.load(f)
    fields(description, "the description", {"query", "fragments"}, {"notes"})
    query = description["query"]
    if not isinstance(query, int) or not 0 <= query < 1 << 44:
        die(f"'query' is not a number below 2^44: {query!r}")
    fragments = []
    # The fragment that sends on each exchange, of those read so far: a filter of the query
    # crosses an exchange from a fragment listed before its reader.
    sent = {}
    for d in description["fragments"]:
        fragments.append(Fragment(d, os.path.abspath(data_root), sent))
        if fragments[-1].terminal["kind"] == "exchange_sink":
            sent.setdefault(fragments[-1].terminal["exchange"], fragments[-1])
    order = {}
    for at, fragment in enumerate(fragments):
        if fragment.name in order:
            die(f"two fragments are named {fragment.name}")
        order[fragment.name] = at

    outputs = [f for f in fragments if f.terminal["kind"] == "output"]
    if len(outputs) != 1 or len(outputs[0].workers) != 1:
        die(f"not one output on one worker: {[f.name for f in outputs]}")
    # The sources of each exchange: the fragment, its number of columns, whether it is shared.
    readers = {}
    for fragment in fragments:
        for exchange, width, shared in fragment.sources:
            readers.setdefault(exchange, []).append((fragment, width, shared))
    # The fragment that sends on each exchange.
    senders = {}
    for at, fragment in enumerate(fragments):
        if fragment.terminal["kind"] == "output":
            continue
        exchange, target = (
            fragment.terminal["exchange"],
            fragment.terminal["target_set"],
        )
        where = f"fragment {fragment.name}: exchange {exchange}"
        if exchange in senders:
            die(f"{where}: fragment {senders[exchange].name} sends on it too")
        senders[exchange] = fragment
        if target not in order:
            die(f"{where}: no fragment is named {target}")
        receiver = fragments[order[target]]
        if fragment.terminal["mode"] == "gather" and len(receiver.workers) != 1:
            die(f"{where}: a gather to the {len(receiver.workers)} workers of {target}")
        reads = readers.get(exchange, [])
        if all(reader is not receiver for reader, _, _ in reads):
            die(f"{where}: {target} does not read it")
        marked = sum(shared for _, _, shared in reads)
        if len(reads) > 1 and marked != len(reads):
            die(
                f"{where}: {len(reads)} exchange sources read it, and not every one "
                "states 'shared'"
            )
        if len(reads) == 1 and marked:
            die(f"{where}: its one exchange source states 'shared'")
        for reader, width, _ in reads:
            if order[reader.name] <= at:
                die(f"{where}: its reader {reader.name} is not listed after it")
            # A hash sends each row to one worker of the target, and a reader that does not
            # run there never sees it.
            if reader.workers != receiver.workers:
                die(
                    f"{where}: its reader {reader.name} has not the workers of {target}, "
                    "which it is sent to"
                )
            if width != fragment.width:
                die(
                    f"{where}: {reader.name} reads {width} column(s) of the "
                    f"{fragment.width} sent"
                )
    for fragment in fragments:
        for exchange, _, _ in fragment.sources:
            if exchange not in senders:
                die(
                    f"fragment {fragment.name}: no fragment sends on exchange {exchange}"
                )

    # The numbers a filter merge takes are no exchange's and no other merge's.
    taken = {exchange: f"exchange {exchange}" for exchange in senders}
    taken[RUNNER_EXCHANGE] = "the runner's own stream"
    for fragment in fragments:
        for first, keys, where in fragment.merges:
            for number in range(first, first + keys):
                if number in taken:
                    die(f"{where}: its number {number} is {taken[number]}")
                taken[number] = f"the filter merge of {where}"

    os.makedirs(out_dir, exist_ok=True)
    for stale in glob.glob(os.path.join(out_dir, "stage-*.json")) + [
        os.path.join(out_dir, "result.tsv")
    ]:
        if os.path.exists(stale):
            os.remove(stale)
    index = {
        "query": query,
        "worker_sets": {f.name: f.workers for f in fragments},
        "stages": [],
    }
    for fragment in fragments:
        for worker in range(len(fragment.workers)):
            file_name = f"stage-{len(index['stages']):02d}.json"
            stage = fragment.stage(worker, senders)
            with open(os.path.join(out_dir, file_name), "w") as f:
                json.dump(stage, f, indent=1)
                f.write("\n")
            index["stages"].append(
                {
                    "file": file_name,
                    "cn": stage["cn"],
                    "set": stage["set"],
                    "worker": stage["worker"],
                }
            )
    with open(os.path.join(out_dir, "query.json"), "w") as f:
        json.dump(index, f, indent=1)
        f.write("\n")
    print(
        f"{len(index['stages'])} stage files of {len(fragments)} fragments in {out_dir}"
    )


if __name__ == "__main__":
    main(sys.argv)
