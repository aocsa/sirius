// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0

// Reads the stage files of one query: `query.json`, which states the query's number, the
// process of each worker of each worker set and the stage files in dependency order, and one
// JSON file per stage and worker, which states the stage's plan.
// stages_from_description.py writes them from a plan stated by hand, and
// test/cpp/starrocks/stages_from_fragments.py from the fragments a StarRocks frontend planned.
//
// A stage file:
//
//   { "set": "join", "worker": 2, "root": NODE,
//     "terminal": { "kind": "exchange_sink", "exchange": 3, "mode": "hash", "keys": [0],
//                   "target_set": "final" } }       or { "kind": "output", "name": "result" }
//
// A stage has no name: one that ends in the sink of exchange k is S<k>. An exchange source
// states the exchange as its sink does:
//
//   { "op": "exchange_source", "exchange": 3, "columns": [...], "sender_set": "join",
//     "mode": "hash", "keys": [0], "target_set": "final", "shared": true }
//
// "keys" is stated for a hash only, and "shared" where more than one source reads the exchange.
// A runtime filter of a scan states "wait": "build" or "never", as without one.
//
// The plan API has no worker sets: a stage is a plan, and an exchange is an edge whose two ends
// state one port. The reader states the port from the sets of the stage file:
//
// - the partition count is the size of the target set, and 1 for a gather;
// - the sender count is the size of the set that sends;
// - a source reads the partition that its process has in the target set;
// - the ranks of an edge (plan::execution_bindings::edge_ranks) are the ranks of its target set;
// - the states that cross an edge are those of the partial aggregate that the sending stage
//   ends in, alone or under top-N nodes, read from a stage file of the sender set;
// - a final measure that the files state "count_star" over the states of a count of values is
//   that count.
//
// A join's "runtime_filters" are runtime filter sinks on its build input, and a scan's are
// runtime filter sources over it. A filter id is one of the stage file, or with
// `"scope": "query"` one of the query; the plan API has one kind, so the reader numbers them.

#pragma once

#include "exchange/fabric.hpp"
#include "yyjson.hpp"

#include <sirius/plan/plan.hpp>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace sirius::plan::stage_files {

using namespace duckdb_yyjson;  // NOLINT

[[noreturn]] inline void fail(const std::string& what)
{
  throw std::runtime_error("stage file: " + what);
}

/// The value of a plan API call, or its error as an exception.
template <typename Result>
auto ok(Result&& result)
{
  if (!result.has_value()) { fail(result.error().message); }
  return std::move(*result);
}

inline yyjson_val* member(yyjson_val* object, const char* key)
{
  auto* value = yyjson_obj_get(object, key);
  if (value == nullptr) { fail(std::string("missing field '") + key + "'"); }
  return value;
}

inline std::string text(yyjson_val* object, const char* key)
{
  auto* value = member(object, key);
  if (!yyjson_is_str(value)) { fail(std::string("field '") + key + "' is not a string"); }
  return {yyjson_get_str(value), yyjson_get_len(value)};
}

inline std::uint64_t number(yyjson_val* object, const char* key)
{
  auto* value = member(object, key);
  if (!yyjson_is_int(value)) { fail(std::string("field '") + key + "' is not an integer"); }
  return yyjson_get_uint(value);
}

inline std::vector<yyjson_val*> list(yyjson_val* object, const char* key)
{
  auto* array = member(object, key);
  if (!yyjson_is_arr(array)) { fail(std::string("field '") + key + "' is not a list"); }
  std::vector<yyjson_val*> elements;
  std::size_t index;
  std::size_t count;
  yyjson_val* element;
  yyjson_arr_foreach(array, index, count, element) { elements.push_back(element); }
  return elements;
}

inline std::vector<std::size_t> positions(yyjson_val* object, const char* key)
{
  std::vector<std::size_t> values;
  for (auto* element : list(object, key)) {
    values.push_back(yyjson_get_uint(element));
  }
  return values;
}

struct document {
  yyjson_doc* doc;
  explicit document(const std::filesystem::path& path)
    : doc(yyjson_read_file(path.c_str(), 0, nullptr, nullptr))
  {
    if (doc == nullptr) { fail("cannot read " + path.string()); }
  }
  ~document() { yyjson_doc_free(doc); }
  document(const document&)            = delete;
  document& operator=(const document&) = delete;
  [[nodiscard]] yyjson_val* root() const { return yyjson_doc_get_root(doc); }
};

inline sirius::DataType type_of(const std::string& name)
{
  if (name == "int64") { return sirius::DataType::int64; }
  if (name == "int32") { return sirius::DataType::int32; }
  if (name == "float64") { return sirius::DataType::float64; }
  if (name == "date32") { return sirius::DataType::date32; }
  if (name == "string") { return sirius::DataType::string; }
  if (name == "bool") { return sirius::DataType::boolean; }
  fail("unknown type '" + name + "'");
}

inline sirius::Schema schema_of(yyjson_val* node)
{
  std::vector<sirius::Field> fields;
  for (auto* column : list(node, "columns")) {
    fields.push_back({text(column, "name"),
                      type_of(text(column, "type")),
                      yyjson_get_bool(member(column, "nullable"))});
  }
  return ok(sirius::Schema::create(fields));
}

inline sirius::Expression expression(yyjson_val* e, const sirius::PlanNode& input)
{
  using sirius::Comparison;
  using sirius::Expression;
  auto const kind = text(e, "e");
  if (kind == "col") { return ok(input.column(number(e, "index"))); }
  if (kind == "lit") {
    auto const type = text(e, "type");
    auto* value     = member(e, "value");
    if (type == "int64") { return ok(Expression::literal_int64(yyjson_get_sint(value))); }
    if (type == "int32") {
      return ok(Expression::literal_int32(static_cast<std::int32_t>(yyjson_get_sint(value))));
    }
    if (type == "float64") { return ok(Expression::literal_float64(yyjson_get_num(value))); }
    if (type == "date32") {
      return ok(Expression::literal_date32(static_cast<std::int32_t>(yyjson_get_sint(value))));
    }
    if (type == "string") {
      return ok(Expression::literal_string({yyjson_get_str(value), yyjson_get_len(value)}));
    }
    if (type == "bool") { return ok(Expression::literal_boolean(yyjson_get_bool(value))); }
    fail("unknown literal type '" + type + "'");
  }
  if (kind == "null") { return ok(Expression::literal_null(type_of(text(e, "type")))); }
  if (kind == "case") {
    return ok(expression(member(e, "when"), input)
                .case_(expression(member(e, "then"), input), expression(member(e, "else"), input)));
  }
  if (kind == "like") {
    const Expression arguments[] = {expression(member(e, "input"), input),
                                    ok(Expression::literal_string(text(e, "pattern")))};
    return ok(Expression::call("like", arguments));
  }
  if (kind == "is_not_null") { return ok(expression(member(e, "input"), input).is_not_null()); }
  if (kind == "is_null") { return ok(expression(member(e, "input"), input).is_null()); }
  if (kind == "not") { return ok(expression(member(e, "input"), input).not_()); }
  if (kind == "year") {
    const Expression arguments[] = {expression(member(e, "input"), input)};
    return ok(Expression::call("year", arguments));
  }
  if (kind == "cast") {
    return ok(expression(member(e, "input"), input).cast(type_of(text(e, "type"))));
  }
  if (kind == "substring") {
    const Expression arguments[] = {
      expression(member(e, "input"), input),
      ok(Expression::literal_int32(static_cast<std::int32_t>(number(e, "start")))),
      ok(Expression::literal_int32(static_cast<std::int32_t>(number(e, "length"))))};
    return ok(Expression::call("substring", arguments));
  }
  auto const left  = expression(member(e, "l"), input);
  auto const right = expression(member(e, "r"), input);
  if (kind == "and") { return ok(left.and_(right)); }
  if (kind == "or") { return ok(left.or_(right)); }
  auto const op = text(e, "op");
  if (kind == "cmp") {
    static const std::map<std::string, Comparison> comparisons{{"eq", Comparison::equal},
                                                               {"ne", Comparison::not_equal},
                                                               {"lt", Comparison::less},
                                                               {"le", Comparison::less_equal},
                                                               {"gt", Comparison::greater},
                                                               {"ge", Comparison::greater_equal}};
    return ok(left.compare(comparisons.at(op), right));
  }
  if (kind == "arith") {
    if (op == "add") { return ok(left.add(right)); }
    if (op == "sub") { return ok(left.sub(right)); }
    if (op == "mul") { return ok(left.mul(right)); }
    if (op == "div") { return ok(left.div(right)); }
  }
  fail("unknown expression '" + kind + "'");
}

inline sirius::AggregateFunction function_of(const std::string& fn)
{
  using sirius::AggregateFunction;
  if (fn == "sum") { return AggregateFunction::sum; }
  if (fn == "avg") { return AggregateFunction::avg; }
  if (fn == "min") { return AggregateFunction::min; }
  if (fn == "max") { return AggregateFunction::max; }
  if (fn == "count") { return AggregateFunction::count; }
  if (fn == "count_star") { return AggregateFunction::count_star; }
  fail("unknown aggregate '" + fn + "'");
}

/// What `query.json` states, and what the reader has met in the stage files of the query.
struct query_stages {
  std::filesystem::path dir;
  std::uint64_t query{};
  /// The rank of each worker of each worker set.
  std::map<std::string, std::vector<sirius::exchange::worker_t>> sets;
  /// The stage files of the first worker of each set. The workers of a set run one stage.
  std::multimap<std::string, std::string> files;
  /// By exchange, the ranks of its target set: plan::execution_bindings::edge_ranks for the
  /// sinks read so far.
  std::map<std::uint32_t, std::vector<sirius::exchange::worker_t>> edge_ranks;
  /// By exchange, the states that cross it.
  std::map<std::uint32_t, std::vector<sirius::AggregateState>> states;
  /// The plan API's id of a runtime filter, by the stage file that states it, or "" for a
  /// filter of the query, and its id there.
  std::map<std::pair<std::string, std::uint64_t>, std::uint32_t> filter_ids;

  explicit query_stages(std::filesystem::path folder) : dir(std::move(folder))
  {
    document file(dir / "query.json");
    query = number(file.root(), "query");
    std::size_t index;
    std::size_t count;
    yyjson_val* name;
    yyjson_val* members;
    yyjson_obj_foreach(member(file.root(), "worker_sets"), index, count, name, members)
    {
      auto& ranks = sets[{yyjson_get_str(name), yyjson_get_len(name)}];
      std::size_t at;
      std::size_t size;
      yyjson_val* rank;
      yyjson_arr_foreach(members, at, size, rank)
      {
        ranks.push_back(static_cast<sirius::exchange::worker_t>(yyjson_get_uint(rank)));
      }
    }
    for (auto* stage : list(file.root(), "stages")) {
      if (number(stage, "worker") == 0) { files.emplace(text(stage, "set"), text(stage, "file")); }
    }
  }

  /// The execution id of the query, the same on every process that reads the folder.
  [[nodiscard]] std::string execution_id() const
  {
    return "stage files, query " + std::to_string(query);
  }

  [[nodiscard]] const std::vector<sirius::exchange::worker_t>& set(const std::string& name) const
  {
    auto const found = sets.find(name);
    if (found == sets.end()) { fail("unknown worker set '" + name + "'"); }
    return found->second;
  }
};

/// The stage whose file is being read: its file, its worker set and its worker's position there.
struct stage_of {
  std::string file;
  std::string set;
  std::size_t worker;
};

/// The plan API's id of the runtime filter that @p filter, of a scan or a join, states. A
/// filter's "scope" is "stage", as without one, or "query".
inline std::uint32_t filter_id(yyjson_val* filter, const stage_of& stage, query_stages& stages)
{
  std::string owner = stage.file;
  if (yyjson_obj_get(filter, "scope") != nullptr) {
    auto const stated = text(filter, "scope");
    if (stated == "query") {
      owner.clear();
    } else if (stated != "stage") {
      fail("unknown runtime filter scope '" + stated + "'");
    }
  }
  auto const next = static_cast<std::uint32_t>(stages.filter_ids.size());
  return stages.filter_ids.try_emplace({owner, number(filter, "id")}, next).first->second;
}

/// The port that @p n states, an exchange sink's terminal or an exchange source, without its
/// states: its "mode", the "keys" of a hash and its "target_set", sent on by @p sender_set.
inline sirius::Port port_of(yyjson_val* n,
                            const std::string& sender_set,
                            const query_stages& stages)
{
  sirius::Port port;
  port.edge_id       = static_cast<std::uint32_t>(number(n, "exchange"));
  port.sender_count  = static_cast<std::uint32_t>(stages.set(sender_set).size());
  auto const targets = stages.set(text(n, "target_set")).size();
  auto const mode    = text(n, "mode");
  if (mode == "gather") {
    if (targets != 1) { fail("a gather exchange has one target"); }
    return port;
  }
  port.partition_count = static_cast<std::uint32_t>(targets);
  if (mode == "broadcast") {
    port.scheme = sirius::PartitionScheme::broadcast;
  } else if (mode == "hash") {
    port.scheme = sirius::PartitionScheme::hash;
    port.hash   = sirius::HashFunction::murmur3;
    port.keys   = positions(n, "keys");
  } else {
    fail("unknown exchange mode '" + mode + "'");
  }
  return port;
}

inline sirius::PlanNode node(yyjson_val* n, const stage_of& stage, query_stages& stages);

/// The states of a partial aggregate @p n over @p input: the function of each measure and the
/// type of the column it reads.
inline std::vector<sirius::AggregateState> states_of(yyjson_val* n, const sirius::PlanNode& input)
{
  std::vector<sirius::AggregateState> states;
  for (auto* measure : list(n, "measures")) {
    auto const function = function_of(text(measure, "fn"));
    states.push_back({function, std::nullopt});
    if (function != sirius::AggregateFunction::count_star) {
      states.back().input = ok(input.schema().field(number(measure, "column"))).type;
    }
  }
  return states;
}

/// The states that cross @p exchange, which the stage of @p sender_set sends on: those of the
/// partial aggregate that the stage ends in, alone or under top-N nodes, and none for a stage
/// that ends in another node.
inline const std::vector<sirius::AggregateState>& states_on(std::uint32_t exchange,
                                                            const std::string& sender_set,
                                                            query_stages& stages)
{
  if (auto const known = stages.states.find(exchange); known != stages.states.end()) {
    return known->second;
  }
  auto const [first, last] = stages.files.equal_range(sender_set);
  for (auto file = first; file != last; ++file) {
    document sender(stages.dir / file->second);
    auto* terminal = member(sender.root(), "terminal");
    if (text(terminal, "kind") != "exchange_sink" || number(terminal, "exchange") != exchange) {
      continue;
    }
    auto* root = member(sender.root(), "root");
    // A top-N keeps the states of the aggregate under it.
    while (text(root, "op") == "top_n") {
      root = member(root, "input");
    }
    std::vector<sirius::AggregateState> states;
    if (text(root, "op") == "aggregate" && text(root, "phase") == "partial") {
      states = states_of(root, node(member(root, "input"), {file->second, sender_set, 0}, stages));
    }
    return stages.states.emplace(exchange, std::move(states)).first->second;
  }
  fail("no stage of set '" + sender_set + "' sends on exchange " + std::to_string(exchange));
}

inline sirius::PlanNode node(yyjson_val* n, const stage_of& stage, query_stages& stages)
{
  using namespace sirius;
  auto const op = text(n, "op");
  if (op == "scan") {
    std::vector<ScanSplit> splits;
    for (auto* split : list(n, "splits")) {
      splits.push_back({text(split, "path"), number(split, "offset"), number(split, "length")});
    }
    auto scan = ok(PlanNode::scan_parquet_splits(text(n, "table"), splits, schema_of(n)));
    if (auto* predicate = yyjson_obj_get(n, "predicate")) {
      scan = ok(scan.scan_predicate(expression(predicate, scan)));
    }
    if (yyjson_obj_get(n, "runtime_filters") == nullptr) { return scan; }
    // The first filter of the list is the topmost source, which is the order the scan takes
    // them in.
    auto const filters = list(n, "runtime_filters");
    for (auto filter = filters.rbegin(); filter != filters.rend(); ++filter) {
      auto wait = FilterWait::never;
      if (yyjson_obj_get(*filter, "wait") != nullptr) {
        auto const stated = text(*filter, "wait");
        if (stated == "build") {
          wait = FilterWait::build;
        } else if (stated != "never") {
          fail("unknown runtime filter wait '" + stated + "'");
        }
      }
      scan = ok(scan.runtime_filter_source(
        filter_id(*filter, stage, stages), number(*filter, "column"), wait));
    }
    return scan;
  }
  if (op == "exchange_source") {
    auto const sender_set = text(n, "sender_set");
    auto port             = port_of(n, sender_set, stages);
    port.states           = states_on(port.edge_id, sender_set, stages);
    // The partition of this process in the target set.
    auto const& targets = stages.set(text(n, "target_set"));
    auto const rank     = stages.set(stage.set).at(stage.worker);
    auto const position = std::ranges::find(targets, rank);
    if (position == targets.end()) {
      fail("exchange " + std::to_string(port.edge_id) + " does not send to the stage's worker");
    }
    auto const source = ok(PlanNode::exchange_source(
      schema_of(n), port, static_cast<std::uint32_t>(position - targets.begin())));
    auto* shared      = yyjson_obj_get(n, "shared");
    return shared != nullptr && yyjson_get_bool(shared) ? ok(source.shared()) : source;
  }
  if (op == "join") {
    // The probe input is the join's left input and the build input its right.
    auto const probe      = node(member(n, "probe"), stage, stages);
    auto build            = node(member(n, "build"), stage, stages);
    auto const probe_keys = positions(n, "probe_keys");
    auto const build_keys = positions(n, "build_keys");
    if (text(n, "type") == "count") {
      return ok(probe.hash_join_count(
        build, JoinBuildSide::right, probe_keys, build_keys, text(n, "count")));
    }
    static const std::map<std::string, JoinType> types{
      {"inner", JoinType::inner},
      {"left_semi", JoinType::left_semi},
      {"left", JoinType::left},
      {"right_semi", JoinType::right_semi},
      {"right_anti", JoinType::right_anti},
      {"null_aware_left_anti", JoinType::null_aware_left_anti},
      {"right", JoinType::right}};
    auto const type = types.find(text(n, "type"));
    if (type == types.end()) { fail("unknown join type '" + text(n, "type") + "'"); }
    // A filter the join builds is a sink on its build input, at the build key the filter names.
    // The first filter of the list is the topmost sink, which is the order the join takes them
    // in. A "filter_merge" is the merge of every one of them, across the workers of the stage.
    std::optional<FilterMerge> merge;
    if (auto* merged = yyjson_obj_get(n, "filter_merge")) {
      merge = FilterMerge{static_cast<std::uint32_t>(number(merged, "exchange")),
                          static_cast<std::uint32_t>(stages.set(stage.set).size()),
                          number(merged, "build_rows")};
    }
    if (yyjson_obj_get(n, "runtime_filters") != nullptr) {
      auto const filters = list(n, "runtime_filters");
      for (auto filter = filters.rbegin(); filter != filters.rend(); ++filter) {
        build = ok(build.runtime_filter_sink(filter_id(*filter, stage, stages),
                                             build_keys.at(number(*filter, "key"))));
        if (merge) { build = ok(build.runtime_filter_sink_merge(*merge)); }
      }
    } else if (merge) {
      fail("a 'filter_merge' on a join without a runtime filter");
    }
    return ok(probe.hash_join(build, type->second, JoinBuildSide::right, probe_keys, build_keys));
  }
  if (op == "nested_loop_join") {
    return ok(node(member(n, "probe"), stage, stages)
                .nested_loop_join(node(member(n, "build"), stage, stages), JoinBuildSide::right));
  }
  auto const input = node(member(n, "input"), stage, stages);
  if (op == "filter") { return ok(input.filter(expression(member(n, "predicate"), input))); }
  if (op == "project") {
    std::vector<NamedExpression> columns;
    for (auto* column : list(n, "columns")) {
      columns.push_back({text(column, "name"), expression(member(column, "expr"), input)});
    }
    return ok(input.project(columns));
  }
  if (op == "aggregate") {
    std::vector<Measure> measures;
    for (auto* measure : list(n, "measures")) {
      measures.push_back(
        {function_of(text(measure, "fn")), number(measure, "column"), text(measure, "name")});
    }
    static const std::map<std::string, AggregatePhase> phases{{"partial", AggregatePhase::partial},
                                                              {"final", AggregatePhase::final},
                                                              {"single", AggregatePhase::single}};
    auto const phase = phases.at(text(n, "phase"));
    // The files state a count that merges as "count_star", whichever count its states are of.
    // The plan API names the function of the state.
    if (auto* source = member(n, "input");
        phase == AggregatePhase::final && text(source, "op") == "exchange_source") {
      auto const& states = stages.states.at(static_cast<std::uint32_t>(number(source, "exchange")));
      for (std::size_t i = 0; i < measures.size() && i < states.size(); ++i) {
        if (measures[i].function == AggregateFunction::count_star &&
            states[i].function == AggregateFunction::count) {
          measures[i].function = AggregateFunction::count;
        }
      }
    }
    auto const keys = positions(n, "keys");
    auto const rows = ok(input.aggregate(phase, keys, measures));
    // A partial aggregate's "having" reads the aggregate's own columns.
    if (auto* having = yyjson_obj_get(n, "having")) {
      return ok(rows.having(expression(having, rows)));
    }
    return rows;
  }
  if (op == "sort" || op == "top_n") {
    std::vector<SortKey> keys;
    for (auto* key : list(n, "keys")) {
      keys.push_back({number(key, "column"),
                      yyjson_get_bool(member(key, "desc")),
                      yyjson_get_bool(member(key, "nulls_first"))});
    }
    return ok(op == "sort" ? input.sort(keys) : input.top_n(number(n, "limit"), keys));
  }
  fail("unknown node '" + op + "'");
}

/// The stage file @p file as a plan. A stage that ends in an exchange sink adds the ranks of
/// its edge to `stages.edge_ranks`.
inline sirius::Plan stage_plan(const std::string& file, query_stages& stages)
{
  using namespace sirius;
  document stage_file(stages.dir / file);
  auto* stated = stage_file.root();
  stage_of const stage{file, text(stated, "set"), number(stated, "worker")};
  if (stage.worker >= stages.set(stage.set).size()) {
    fail(file + ": its set has no worker " + std::to_string(stage.worker));
  }
  auto const body = node(member(stated, "root"), stage, stages);
  auto* terminal  = member(stated, "terminal");
  auto const kind = text(terminal, "kind");
  if (kind == "output") { return ok(Plan::from_root(ok(body.output(text(terminal, "name"))))); }
  if (kind != "exchange_sink") { fail("unknown terminal '" + kind + "'"); }
  // The sink takes the states of its input, as the sources of the exchange read them from it.
  auto const port                 = port_of(terminal, stage.set, stages);
  stages.edge_ranks[port.edge_id] = stages.set(text(terminal, "target_set"));
  return ok(Plan::from_root(ok(body.exchange_sink(port))));
}

}  // namespace sirius::plan::stage_files
