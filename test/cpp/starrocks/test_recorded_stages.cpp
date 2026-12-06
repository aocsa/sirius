// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0

// Runs the stages of one query that a StarRocks frontend planned, one worker per process and GPU
// over NIXL. stages_from_fragments.py turns the frontend's recorded fragments into stage files;
// each process builds the plans of its own compute node's stages with the plan API, lowers them
// to one fragment (lower_worker_plans) and runs it. Where its stages do not all feed one
// another it runs one fragment per chain of them. The process that has the query's output
// writes the rows to result.tsv in the stage folder.
//
//   SIRIUS_STAGE_DIR=<folder with query.json> TEST='[recorded_stages_nixl]' <launcher> 4

#include "exchange/exchange_runtime.hpp"
#include "exchange/exchange_service.hpp"
#include "exchange/fragment_edges.hpp"
#include "exchange/transport.hpp"
#include "exec/streaming_fragment.hpp"
#include "plan/lower_instance_plan.hpp"
#include "sirius_context.hpp"
#include "yyjson.hpp"

#include <catch.hpp>
#include <duckdb.hpp>
#include <duckdb/main/query_result.hpp>
#include <sirius/plan/plan.hpp>
#include <utils/sirius_test_env.hpp>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

using sirius::exchange::worker_t;
using sirius::exec::streaming_fragment;

namespace {

using namespace duckdb_yyjson;  // NOLINT

[[noreturn]] void fail(const std::string& what) { throw std::runtime_error("stage file: " + what); }

/// The value of a plan API call, or its error as an exception.
template <typename Result>
auto ok(Result&& result)
{
  if (!result.has_value()) { fail(result.error().message); }
  return std::move(*result);
}

yyjson_val* member(yyjson_val* object, const char* key)
{
  auto* value = yyjson_obj_get(object, key);
  if (value == nullptr) { fail(std::string("missing field '") + key + "'"); }
  return value;
}

std::string text(yyjson_val* object, const char* key)
{
  auto* value = member(object, key);
  if (!yyjson_is_str(value)) { fail(std::string("field '") + key + "' is not a string"); }
  return {yyjson_get_str(value), yyjson_get_len(value)};
}

std::uint64_t number(yyjson_val* object, const char* key)
{
  auto* value = member(object, key);
  if (!yyjson_is_int(value)) { fail(std::string("field '") + key + "' is not an integer"); }
  return yyjson_get_uint(value);
}

std::vector<yyjson_val*> list(yyjson_val* object, const char* key)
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

std::vector<std::size_t> positions(yyjson_val* object, const char* key)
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

sirius::DataType type_of(const std::string& name)
{
  if (name == "int64") { return sirius::DataType::int64; }
  if (name == "int32") { return sirius::DataType::int32; }
  if (name == "float64") { return sirius::DataType::float64; }
  if (name == "date") { return sirius::DataType::date; }
  if (name == "string") { return sirius::DataType::string; }
  if (name == "bool") { return sirius::DataType::boolean; }
  fail("unknown type '" + name + "'");
}

sirius::Schema schema_of(yyjson_val* node)
{
  std::vector<sirius::Field> fields;
  for (auto* column : list(node, "columns")) {
    fields.push_back({text(column, "name"),
                      type_of(text(column, "type")),
                      yyjson_get_bool(member(column, "nullable"))});
  }
  return ok(sirius::Schema::create(fields));
}

sirius::Expression expression(yyjson_val* e, const sirius::PlanNode& input)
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
    if (type == "date") {
      return ok(Expression::literal_date(static_cast<std::int32_t>(yyjson_get_sint(value))));
    }
    if (type == "string") {
      return ok(Expression::literal_string({yyjson_get_str(value), yyjson_get_len(value)}));
    }
    if (type == "bool") { return ok(Expression::literal_boolean(yyjson_get_bool(value))); }
    fail("unknown literal type '" + type + "'");
  }
  if (kind == "case") {
    return ok(
      expression(member(e, "when"), input)
        .choose(expression(member(e, "then"), input), expression(member(e, "else"), input)));
  }
  if (kind == "like") { return ok(expression(member(e, "input"), input).like(text(e, "pattern"))); }
  if (kind == "is_not_null") { return ok(expression(member(e, "input"), input).is_not_null()); }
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
    if (op == "sub") { return ok(left.subtract(right)); }
    if (op == "mul") { return ok(left.multiply(right)); }
    if (op == "div") { return ok(left.divide(right)); }
  }
  fail("unknown expression '" + kind + "'");
}

using worker_sets = std::map<std::string, sirius::WorkerSet>;

sirius::PlanNode node(yyjson_val* n, const worker_sets& sets)
{
  using namespace sirius;
  auto const op = text(n, "op");
  if (op == "scan") {
    std::vector<ScanSplit> splits;
    for (auto* split : list(n, "splits")) {
      splits.push_back({text(split, "path"), number(split, "offset"), number(split, "length")});
    }
    return ok(PlanNode::scan_parquet_splits(text(n, "table"), splits, schema_of(n)));
  }
  if (op == "exchange_source") {
    return ok(PlanNode::exchange_source(static_cast<std::uint32_t>(number(n, "exchange")),
                                        schema_of(n),
                                        sets.at(text(n, "sender_set")),
                                        text(n, "sender_stage")));
  }
  if (op == "join") {
    auto const probe      = node(member(n, "probe"), sets);
    auto const build      = node(member(n, "build"), sets);
    auto const probe_keys = positions(n, "probe_keys");
    auto const build_keys = positions(n, "build_keys");
    static const std::map<std::string, JoinType> types{{"inner", JoinType::inner},
                                                       {"left_semi", JoinType::left_semi}};
    auto const type = types.find(text(n, "type"));
    if (type == types.end()) { fail("unknown join type '" + text(n, "type") + "'"); }
    return ok(probe.hash_join(build, probe_keys, build_keys, type->second));
  }
  auto const input = node(member(n, "input"), sets);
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
      auto const fn = text(measure, "fn");
      auto function = fn == "sum"   ? AggregateFunction::sum
                      : fn == "avg" ? AggregateFunction::avg
                      : fn == "count_star"
                        ? AggregateFunction::count_star
                        : (fail("unknown aggregate '" + fn + "'"), AggregateFunction::sum);
      measures.push_back({function, number(measure, "column"), text(measure, "name")});
    }
    static const std::map<std::string, AggregatePhase> phases{{"partial", AggregatePhase::partial},
                                                              {"final", AggregatePhase::final},
                                                              {"single", AggregatePhase::single}};
    auto const phase = phases.at(text(n, "phase"));
    auto const keys  = positions(n, "keys");
    return ok(input.aggregate(phase, keys, measures));
  }
  if (op == "sort" || op == "top_n") {
    std::vector<SortKey> keys;
    for (auto* key : list(n, "keys")) {
      keys.push_back({number(key, "column"),
                      yyjson_get_bool(member(key, "desc")),
                      yyjson_get_bool(member(key, "nulls_first"))});
    }
    return ok(op == "sort" ? input.sort(keys) : input.top_n(keys, number(n, "limit")));
  }
  fail("unknown node '" + op + "'");
}

/// The exchange ids that @p node and what is under it read.
void sources_of(yyjson_val* node, std::set<std::uint64_t>& ids)
{
  if (text(node, "op") == "exchange_source") { ids.insert(number(node, "exchange")); }
  for (auto const* child : {"input", "probe", "build"}) {
    if (auto* under = yyjson_obj_get(node, child)) { sources_of(under, ids); }
  }
}

/// The exchange a stage sends on, if it ends in one, and the exchanges it reads.
struct stage_exchanges {
  std::optional<std::uint64_t> sink;
  std::set<std::uint64_t> sources;
};

stage_exchanges exchanges_of(const std::filesystem::path& path)
{
  document file(path);
  stage_exchanges found;
  auto* terminal = member(file.root(), "terminal");
  if (text(terminal, "kind") == "exchange_sink") { found.sink = number(terminal, "exchange"); }
  sources_of(member(file.root(), "root"), found.sources);
  return found;
}

/// One stage file as an instance plan.
sirius::Plan stage_plan(const std::filesystem::path& path, const worker_sets& sets)
{
  using namespace sirius;
  document file(path);
  auto* stage         = file.root();
  auto const body     = node(member(stage, "root"), sets);
  auto* terminal      = member(stage, "terminal");
  auto const kind     = text(terminal, "kind");
  auto const instance = sets.at(text(stage, "set")).at(number(stage, "worker"));
  if (kind == "output") {
    return ok(Plan::create_instance(
      text(stage, "stage"), instance, ok(body.output(text(terminal, "name")))));
  }
  auto const& targets = sets.at(text(terminal, "target_set"));
  auto const mode     = text(terminal, "mode");
  auto const routing  = mode == "gather"      ? Exchange::gather(targets)
                        : mode == "broadcast" ? Exchange::broadcast(targets)
                                              : Exchange::hash(positions(terminal, "keys"), targets);
  return ok(Plan::create_instance(
    text(stage, "stage"),
    instance,
    ok(body.exchange_sink(static_cast<std::uint32_t>(number(terminal, "exchange")),
                          routing,
                          text(terminal, "receiver_stage")))));
}

duckdb::Connection engine_connection()
{
  REQUIRE(sirius::test::g_integration_env != nullptr);
  if (!sirius::test::g_integration_env->is_active()) { sirius::test::g_integration_env->resume(); }
  return sirius::test::g_integration_env->make_connection();
}

/// Counts the workers that ended a stream no fragment uses: how the processes tell each other
/// that their fragment has returned, before any of them leaves the exchange.
struct finished_workers final : sirius::exchange::inbound {
  std::mutex mutex;
  std::condition_variable changed;
  std::set<worker_t> ended;
  std::exception_ptr error;

  void on_batch(worker_t, std::uint64_t, std::shared_ptr<cucascade::data_batch>) override {}
  void on_end(worker_t from) override
  {
    std::lock_guard lock{mutex};
    ended.insert(from);
    changed.notify_all();
  }
  void on_error(std::exception_ptr failure) override
  {
    std::lock_guard lock{mutex};
    error = failure;
    changed.notify_all();
  }
};

std::string cell(const duckdb::Value& value)
{
  if (value.IsNull()) { return "NULL"; }
  if (value.type().id() == duckdb::LogicalTypeId::DOUBLE) {
    char buffer[40];
    std::snprintf(buffer, sizeof buffer, "%.17g", value.GetValue<double>());
    return buffer;
  }
  return value.ToString();
}

}  // namespace

TEST_CASE("one worker per process runs the recorded stages of a query over NIXL",
          "[.][recorded_stages_nixl]")
{
  auto const* worker_text = std::getenv("SIRIUS_EXCHANGE_WORKER");
  auto const* peers_text  = std::getenv("SIRIUS_EXCHANGE_PEERS");
  auto const* dir_text    = std::getenv("SIRIUS_STAGE_DIR");
  REQUIRE(worker_text != nullptr);
  REQUIRE(peers_text != nullptr);
  REQUIRE(dir_text != nullptr);
  auto const worker = static_cast<worker_t>(std::stoul(worker_text));
  std::filesystem::path const dir{dir_text};
  std::vector<std::string> peers;
  std::stringstream peer_list{peers_text};
  for (std::string peer; std::getline(peer_list, peer, ',');) {
    peers.push_back(peer);
  }

  // The query: its number, where each worker of each stage runs, and this worker's stage files.
  document query_file(dir / "query.json");
  auto* query_json = query_file.root();
  auto const query = number(query_json, "query");
  worker_sets sets;
  sirius::plan::instance_bindings bindings;
  {
    auto* set_list = member(query_json, "worker_sets");
    std::size_t index;
    std::size_t count;
    yyjson_val* name;
    yyjson_val* members;
    yyjson_obj_foreach(set_list, index, count, name, members)
    {
      std::string const set_name{yyjson_get_str(name), yyjson_get_len(name)};
      auto& ranks = bindings.worker_ranks[set_name];
      std::size_t at;
      std::size_t size;
      yyjson_val* cn;
      yyjson_arr_foreach(members, at, size, cn)
      {
        ranks.push_back(static_cast<worker_t>(yyjson_get_uint(cn)));
      }
      sets.emplace(set_name, ok(sirius::WorkerSet::create(set_name, ranks.size())));
    }
  }
  std::vector<sirius::Plan> plans;
  std::vector<stage_exchanges> exchanges;
  for (auto* stage : list(query_json, "stages")) {
    if (number(stage, "cn") != worker) { continue; }
    plans.push_back(stage_plan(dir / text(stage, "file"), sets));
    exchanges.push_back(exchanges_of(dir / text(stage, "file")));
  }
  REQUIRE_FALSE(plans.empty());
  // A chain is the stages of this worker that feed one another; it becomes one fragment. Most
  // workers have one chain. A worker has two where a stage between two of its own runs only on
  // another worker. chain_of[i] is the first stage of the chain of stage i.
  std::vector<std::size_t> chain_of(plans.size());
  std::iota(chain_of.begin(), chain_of.end(), std::size_t{0});
  for (std::size_t from = 0; from < plans.size(); ++from) {
    for (std::size_t to = 0; to < plans.size(); ++to) {
      if (exchanges[from].sink && exchanges[to].sources.contains(*exchanges[from].sink)) {
        auto const joined = std::min(chain_of[from], chain_of[to]);
        auto const other  = std::max(chain_of[from], chain_of[to]);
        std::replace(chain_of.begin(), chain_of.end(), other, joined);
      }
    }
  }
  std::map<std::size_t, std::vector<const sirius_plan*>> chains;
  std::optional<std::size_t> output_chain;
  for (std::size_t i = 0; i < plans.size(); ++i) {
    chains[chain_of[i]].push_back(plans[i].c_plan());
    if (plans[i].root().kind() == sirius::PlanNodeKind::output) { output_chain = chain_of[i]; }
  }

  auto con        = engine_connection();
  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  auto& gpu = *sirius_ctx->get_memory_manager().get_memory_space(cucascade::memory::Tier::GPU, 0);
  // Blocks until every worker is reached.
  auto service = sirius::exchange::make_nixl_exchange(worker, peers, gpu, nullptr);

  auto const finished_stream = sirius::exchange::make_stream_id(query, 1000);
  auto finished              = std::make_shared<finished_workers>();
  service->attach(finished_stream, finished);

  bindings.service = service;
  bindings.query   = query;
  auto const limit = std::chrono::minutes{
    std::getenv("SIRIUS_STAGE_MINUTES") ? std::stoul(std::getenv("SIRIUS_STAGE_MINUTES")) : 60};
  con.BeginTransaction();
  {
    // Every fragment is built before the first runs, so each exchange has its reader. They run
    // in the order of their first stage, which the stage list gives senders before receivers.
    std::map<std::size_t, std::unique_ptr<streaming_fragment>> fragments;
    for (auto const& [first, chain] : chains) {
      auto spec = sirius::plan::lower_worker_plans(chain, bindings).spec;
      // With several fragments the query ends on this worker after the last, not after each.
      if (chains.size() > 1) { spec.edges->ends_query = false; }
      fragments[first] = std::make_unique<streaming_fragment>(*con.context, std::move(spec));
      fragments[first]->build();
    }
    auto const started = std::chrono::steady_clock::now();
    for (auto const& [first, fragment] : fragments) {
      auto run = std::async(std::launch::async, [&] { fragment->run(); });
      if (run.wait_for(limit) != std::future_status::ready) {
        service->abort(query, "the fragment did not return in time");
      }
      run.get();
    }
    if (chains.size() > 1) { sirius::exchange::end_query(*service, query); }
    auto const seconds =
      std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();
    std::printf("worker %u: %zu stage(s) in %zu fragment(s) ran in %.1f s\n",
                worker,
                plans.size(),
                fragments.size(),
                seconds);
    if (output_chain) {
      auto result = fragments.at(*output_chain)->take_result();
      INFO(result->GetError());
      REQUIRE_FALSE(result->HasError());
      std::ofstream out(dir / "result.tsv");
      for (auto& chunk : result->Collection().Chunks()) {
        for (duckdb::idx_t row = 0; row < chunk.size(); ++row) {
          for (duckdb::idx_t column = 0; column < chunk.ColumnCount(); ++column) {
            out << (column ? "\t" : "") << cell(chunk.GetValue(column, row));
          }
          out << '\n';
        }
      }
      out << "# seconds=" << seconds << '\n';
    }
  }
  con.Rollback();

  // No worker leaves the exchange while another still runs.
  for (worker_t to = 0; to < peers.size(); ++to) {
    if (to != worker) { service->close(finished_stream, to); }
  }
  {
    std::unique_lock lock{finished->mutex};
    REQUIRE(finished->changed.wait_for(lock, limit, [&] {
      return finished->error != nullptr || finished->ended.size() == peers.size() - 1;
    }));
    REQUIRE_FALSE(finished->error);
  }
  service->detach(finished_stream);
}
