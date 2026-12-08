// Copyright 2026, Sirius Contributors. SPDX-License-Identifier: Apache-2.0

// Runs the stages of one query that a StarRocks frontend planned, one worker per process and GPU
// over NIXL. stages_from_fragments.py turns the frontend's recorded fragments into stage files,
// and stages_from_description.py writes them from a plan stated by hand; each process builds the
// plans of its own compute node's stages with the plan API, lowers them to one fragment
// (lower_worker_plans) and runs it. The process that has the query's output writes the rows to
// result.tsv in the stage folder.
//
//   SIRIUS_STAGE_DIR=<folder with query.json> TEST='[recorded_stages_nixl]' <launcher> 4
//
// [stage_check] builds and lowers the stages of every worker of such a folder in one process,
// without an exchange, the data or a run:
//
//   SIRIUS_STAGE_DIR=<folder with query.json> sirius_unittest '[stage_check]'

#include "exchange/exchange_service.hpp"
#include "exchange/fragment_edges.hpp"
#include "exchange/transport.hpp"
#include "exec/streaming_fragment.hpp"
#include "log/sink.hpp"
#include "plan/lower_instance_plan.hpp"
#include "sirius_context.hpp"
#include "yyjson.hpp"

#include <catch.hpp>
#include <duckdb.hpp>
#include <duckdb/main/query_result.hpp>
#include <sirius/plan/plan.hpp>
#include <utils/sirius_test_env.hpp>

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
  if (kind == "null") { return ok(Expression::literal_null(type_of(text(e, "type")))); }
  if (kind == "case") {
    return ok(
      expression(member(e, "when"), input)
        .choose(expression(member(e, "then"), input), expression(member(e, "else"), input)));
  }
  if (kind == "like") { return ok(expression(member(e, "input"), input).like(text(e, "pattern"))); }
  if (kind == "is_not_null") { return ok(expression(member(e, "input"), input).is_not_null()); }
  if (kind == "is_null") { return ok(expression(member(e, "input"), input).is_null()); }
  if (kind == "not") { return ok(expression(member(e, "input"), input).not_()); }
  if (kind == "year") { return ok(expression(member(e, "input"), input).year()); }
  if (kind == "cast") {
    return ok(expression(member(e, "input"), input).cast(type_of(text(e, "type"))));
  }
  if (kind == "substring") {
    return ok(expression(member(e, "input"), input)
                .substring(static_cast<std::int32_t>(number(e, "start")),
                           static_cast<std::int32_t>(number(e, "length"))));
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
    if (op == "sub") { return ok(left.subtract(right)); }
    if (op == "mul") { return ok(left.multiply(right)); }
    if (op == "div") { return ok(left.divide(right)); }
  }
  fail("unknown expression '" + kind + "'");
}

/// The runtime filters of a scan or a join, whose @p column is "column" or "key"; none where
/// the node has no "runtime_filters". A filter's "scope" is "stage", as without one, or "query".
std::vector<sirius::RuntimeFilter> runtime_filters(yyjson_val* n, const char* column)
{
  std::vector<sirius::RuntimeFilter> filters;
  if (yyjson_obj_get(n, "runtime_filters") == nullptr) { return filters; }
  for (auto* filter : list(n, "runtime_filters")) {
    std::uint32_t flags = 0;
    if (yyjson_obj_get(filter, "scope") != nullptr) {
      auto const scope = text(filter, "scope");
      if (scope == "query") {
        flags = SIRIUS_RUNTIME_FILTER_QUERY;
      } else if (scope != "stage") {
        fail("unknown runtime filter scope '" + scope + "'");
      }
    }
    filters.push_back(
      {static_cast<std::uint32_t>(number(filter, "id")), number(filter, column), flags});
  }
  return filters;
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
    auto const scan = ok(PlanNode::scan_parquet_splits(
      text(n, "table"), splits, schema_of(n), runtime_filters(n, "column")));
    auto* predicate = yyjson_obj_get(n, "predicate");
    return predicate ? ok(scan.scan_predicate(expression(predicate, scan))) : scan;
  }
  if (op == "exchange_source") {
    auto* shared = yyjson_obj_get(n, "shared");
    return ok(PlanNode::exchange_source(static_cast<std::uint32_t>(number(n, "exchange")),
                                        schema_of(n),
                                        sets.at(text(n, "sender_set")),
                                        text(n, "sender_stage"),
                                        shared != nullptr && yyjson_get_bool(shared)));
  }
  if (op == "join") {
    auto const probe      = node(member(n, "probe"), sets);
    auto const build      = node(member(n, "build"), sets);
    auto const probe_keys = positions(n, "probe_keys");
    auto const build_keys = positions(n, "build_keys");
    if (text(n, "type") == "count") {
      return ok(probe.hash_join_count(build, probe_keys, build_keys, text(n, "count")));
    }
    static const std::map<std::string, JoinType> types{
      {"inner", JoinType::inner},
      {"left_semi", JoinType::left_semi},
      {"left_outer", JoinType::left_outer},
      {"right_semi", JoinType::right_semi},
      {"right_anti", JoinType::right_anti},
      {"null_aware_left_anti", JoinType::null_aware_left_anti},
      {"right_outer", JoinType::right_outer}};
    auto const type = types.find(text(n, "type"));
    if (type == types.end()) { fail("unknown join type '" + text(n, "type") + "'"); }
    std::optional<FilterMerge> merge;
    if (auto* merged = yyjson_obj_get(n, "filter_merge")) {
      merge = FilterMerge{static_cast<std::uint32_t>(number(merged, "exchange")),
                          number(merged, "build_rows")};
    }
    return ok(probe.hash_join(
      build, probe_keys, build_keys, type->second, runtime_filters(n, "key"), merge));
  }
  if (op == "nested_loop_join") {
    return ok(node(member(n, "probe"), sets).nested_loop_join(node(member(n, "build"), sets)));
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
      auto function = fn == "sum"     ? AggregateFunction::sum
                      : fn == "avg"   ? AggregateFunction::avg
                      : fn == "min"   ? AggregateFunction::min
                      : fn == "max"   ? AggregateFunction::max
                      : fn == "count" ? AggregateFunction::count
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
    auto const rows  = ok(input.aggregate(phase, keys, measures));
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
    return ok(op == "sort" ? input.sort(keys) : input.top_n(keys, number(n, "limit")));
  }
  fail("unknown node '" + op + "'");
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

/// The worker sets of query.json, and in @p bindings the process of each worker of each set.
worker_sets worker_sets_of(yyjson_val* query_json, sirius::plan::instance_bindings& bindings)
{
  worker_sets sets;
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
  return sets;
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
  sirius::plan::instance_bindings bindings;
  auto const sets = worker_sets_of(query_json, bindings);
  // In the order of the stage list, which has senders before receivers: lower_worker_plans()
  // needs that order where the stages are chains that do not feed one another on this worker.
  std::vector<sirius::Plan> plans;
  bool has_output = false;
  for (auto* stage : list(query_json, "stages")) {
    if (number(stage, "cn") != worker) { continue; }
    plans.push_back(stage_plan(dir / text(stage, "file"), sets));
    has_output = has_output || plans.back().root().kind() == sirius::PlanNodeKind::output;
  }
  REQUIRE_FALSE(plans.empty());
  std::vector<const sirius_plan*> mine;
  for (auto const& plan : plans) {
    mine.push_back(plan.c_plan());
  }

  auto con        = engine_connection();
  auto sirius_ctx = con.context->registered_state->Get<duckdb::SiriusContext>("sirius_state");
  // The engine's own exchange, as a distributed worker gets it: a batch that finds no room on the
  // GPU lands in host memory, or asks the downgrade executor for room. An exchange made here
  // without a host space can only land on the GPU, and two workers whose tasks hold the whole GPU
  // while they send then wait on each other. Blocks until every worker is reached.
  auto params            = sirius_ctx->get_config().get_operator_params();
  params.exchange_peers  = peers;
  params.exchange_worker = worker;
  auto service           = sirius_ctx->get_exchange_service(params);

  auto const finished_stream = sirius::exchange::make_stream_id(query, 1000);
  auto finished              = std::make_shared<finished_workers>();
  service->attach(finished_stream, finished);

  bindings.service = service;
  bindings.query   = query;
  auto const limit = std::chrono::minutes{
    std::getenv("SIRIUS_STAGE_MINUTES") ? std::stoul(std::getenv("SIRIUS_STAGE_MINUTES")) : 60};
  con.BeginTransaction();
  {
    streaming_fragment fragment(*con.context,
                                sirius::plan::lower_worker_plans(mine, bindings).spec);
    fragment.build();
    auto const started = std::chrono::steady_clock::now();
    auto run           = std::async(std::launch::async, [&] { fragment.run(); });
    if (run.wait_for(limit) != std::future_status::ready) {
      service->abort(query, "the fragment did not return in time");
    }
    run.get();
    // The fragment is all of the query on this worker, and this is its host.
    sirius::exchange::end_query(*service, query);
    auto const seconds =
      std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();
    std::printf("worker %u: %zu stage(s) ran in %.1f s\n", worker, plans.size(), seconds);
    if (has_output) {
      auto result = fragment.take_result();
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
  // The process leaves with quick_exit, which stops nothing. Stopping the exchange here joins its
  // thread, so the ends closed above have left before this worker does; otherwise a peer can
  // wait for an end that was still queued.
  sirius_ctx->shutdown_exchange();
  // Logs what this worker sent and received for the query, where its fragment has not. The
  // process leaves before the log's next timed flush.
  service->forget(query);
  (void)sirius::log::get_sink()->flush();
}

TEST_CASE("the stage files of a folder build and lower without a run", "[.][stage_check]")
{
  auto const* dir_text = std::getenv("SIRIUS_STAGE_DIR");
  REQUIRE(dir_text != nullptr);
  std::filesystem::path const dir{dir_text};
  document query_file(dir / "query.json");
  auto* query_json = query_file.root();
  sirius::plan::instance_bindings bindings;
  auto const sets = worker_sets_of(query_json, bindings);
  bindings.query  = number(query_json, "query");

  // As the runner builds them: each worker's stages in the order of the stage list.
  std::map<worker_t, std::vector<sirius::Plan>> plans;
  for (auto* stage : list(query_json, "stages")) {
    auto const file = text(stage, "file");
    try {
      plans[static_cast<worker_t>(number(stage, "cn"))].push_back(stage_plan(dir / file, sets));
    } catch (const std::exception& error) {
      FAIL(file << ": " << error.what());
    }
  }
  REQUIRE_FALSE(plans.empty());
  // The bindings have no exchange service, and the spec's operator source is not called: it
  // needs the engine, and a fragment to declare the exchange sources. So what the lowering
  // refuses only when it builds operators (lower_instance_plan.hpp) is not seen here.
  for (auto const& [worker, stages] : plans) {
    std::vector<const sirius_plan*> mine;
    for (auto const& plan : stages) {
      mine.push_back(plan.c_plan());
    }
    try {
      (void)sirius::plan::lower_worker_plans(mine, bindings);
    } catch (const std::exception& error) {
      FAIL("the stages of worker " << worker << ": " << error.what());
    }
  }
}
